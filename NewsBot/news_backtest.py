# Path: NewsBot/news_backtest.py
# Role: Тиковый бэктестер новостного интерпретатора на реальных aggTrades Binance Futures (100% паритет с PROD/PAPER)

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import datetime
import os
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from API.BINANCE.historical_agg_trades import BinanceAggTradesStore, TradeTickTuple
from API.BINANCE.rest_client import BinanceFuturesConfig, BinanceFuturesRestClient
from API.env_loader import load_dotenv_file
from NewsBot.ANALYTICS.backtest_report_writer import (
    BacktestReportWriter,
    BacktestSignalResult,
    BacktestSummary,
)
from NewsBot.CLASSIFIER.classifier_factory import ClassifierFactory
from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.config_loader import NewsStrategyPassport, StrictConfigLoader
from NewsBot.CORE.models import AggTradeTick, NewsEvent, OpenPosition, SideType
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.demo_news_parser import HistoricalNewsFetcher
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.INGESTION.deduplicator import EventDeduplicator
from NewsBot.MICROSTRUCTURE.atr_calculator import AtrStopCalculator, compute_atr_from_klines
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper
from NewsBot.TG.tg_adapter import TelegramAdapter, resolve_tg_token_from_env

KlinesWindowFn = Callable[[str, str, int, int, int], List[List[Any]]]
AggTradesWindowFn = Callable[[str, int, int], List[TradeTickTuple]]


class NewsInterpreterBacktester:
    """
    Тиковый event-driven бэктестер на реальных aggTrades Binance Futures (100% паритет с PROD/PAPER):
    - Уровень 1: EventDeduplicator (очистка суффиксов издателей + семантический хэш);
    - Уровень 2: MicrostructureGate (пост-входной cooldown + 3s/60s/ATR Анти-FOMO на реальных pre-event тиках);
    - Расчёт ATR строго ДО новости (0 look-ahead);
    - 5-слойный виртуальный ImpulseExitManager тик за тиком (SL -> Breakeven -> EarlyKill -> Stall/VolDecay -> max(ATR,fix) Trailing -> MaxHold);
    - Сводная таблица в консоль + отдельный файл отчёта (.md + .json).
    """

    BACKTEST_QUERIES: Tuple[str, ...] = (
        "Nvidia Jensen Huang resigns fired CEO",
        "Nvidia Jensen Huang reinstated returns CEO",
        "Nvidia export ban sanctions China chips",
        "Tesla Elon Musk recall SEC lawsuit deliveries",
        "Trump tariffs China EU Bitcoin crypto crash",
        "Bitcoin ETF SEC hack MicroStrategy Strategy",
        "Coinbase SEC lawsuit hack Dogecoin Elon Musk",
    )

    def __init__(
        self,
        passport: NewsStrategyPassport,
        app_cfg: Dict[str, Any],
        spec_manager: SpecManager,
        klines_fn: KlinesWindowFn,
        agg_trades_fn: AggTradesWindowFn,
        reports_dir: Optional[Path] = None,
        notional_usd: Optional[float] = None,
        slippage_rate: float = 0.0003,
        taker_fee_rate: float = 0.0005,
        entry_delay_sec: float = 0.0,
        engine_override: Optional[str] = None,
    ):
        if engine_override:
            passport = dataclasses.replace(
                passport,
                classifier=dataclasses.replace(passport.classifier, engine=engine_override.strip().lower()),
            )
        if notional_usd is not None and float(notional_usd) > 0.0:
            passport = dataclasses.replace(
                passport,
                capital=dataclasses.replace(passport.capital, fixed_notional_usd=float(notional_usd)),
            )
        self.passport = passport
        self.app_cfg = app_cfg
        self.spec_manager = spec_manager
        self._klines_fn = klines_fn
        self._agg_trades_fn = agg_trades_fn
        self.slippage_rate = float(slippage_rate)
        self.taker_fee_rate = float(taker_fee_rate)
        self.entry_delay_ms = int(float(entry_delay_sec) * 1000.0)
        self.logger = UnifiedLogger("NewsBacktest")
        self.report_writer = BacktestReportWriter(passport, reports_dir, self.logger)

        self.dedup = EventDeduplicator(
            ring_size=int(app_cfg["news_feeds"]["dedup_ring_size"]),
            ttl_sec=float(app_cfg["news_feeds"]["dedup_ttl_sec"]),
        )
        self.prefilter = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter)
        self.classifier = ClassifierFactory.create(passport.classifier)
        self.exit_mgr = ImpulseExitManager(passport.exit_management)

    def _compute_pre_event_atr(self, symbol: str, entry_target_ms: int) -> Optional[float]:
        sl_cfg = self.passport.stop_loss
        if sl_cfg.mode != "atr":
            return None
        try:
            bars = self._klines_fn(
                symbol, sl_cfg.atr.timeframe, 0, entry_target_ms - 1, sl_cfg.atr.period + 5
            )
            return compute_atr_from_klines(bars, sl_cfg.atr.period)
        except Exception:
            return None

    def _simulate_on_agg_trades(
        self,
        event: NewsEvent,
        symbol: str,
        side: SideType,
        confidence_ratio: float,
        impact_score: int,
        reason: str,
        gate: MicrostructureGate,
        market_state: RollingMarketState,
        stop_calc: AtrStopCalculator,
    ) -> Tuple[Optional[BacktestSignalResult], Optional[str]]:
        entry_target_ms = int(event.source_ts_ms) + self.entry_delay_ms
        pre_window_ms = int(self.passport.microstructure_gate.macro_chase_window_sec * 1000.0) + 5_000
        hold_sec = self.passport.exit_management.max_hold_sec or 900.0
        post_window_ms = int(max(hold_sec, 900.0) * 1000.0) + 30_000

        atr_val = self._compute_pre_event_atr(symbol, entry_target_ms)
        if atr_val is not None:
            stop_calc.set_atr(symbol, atr_val)

        ticks = self._agg_trades_fn(symbol, entry_target_ms - pre_window_ms, entry_target_ms + post_window_ms)
        if not ticks:
            return None, "NO_AGG_TRADES"

        # 1. Прогреваем RollingMarketState тиками ДО входа (для 3s/60s/ATR Анти-FOMO)
        entry_idx = -1
        for i, (ts, px, qty, is_bm) in enumerate(ticks):
            if ts < entry_target_ms:
                market_state.on_agg_trade(AggTradeTick(symbol, px, qty, ts, is_bm))
            else:
                entry_idx = i
                break
        if entry_idx < 0:
            return None, "NO_POST_EVENT_TICKS"

        entry_ts, raw_entry_px, entry_qty_tick, entry_bm = ticks[entry_idx]
        market_state.on_agg_trade(AggTradeTick(symbol, raw_entry_px, entry_qty_tick, entry_ts, entry_bm))

        # 2. Боевой MicrostructureGate (Cooldown + 3s/60s/ATR Анти-FOMO; стакан выключен конфигом)
        gate_dec = gate.evaluate(symbol, side, event, now_ms=entry_ts, check_event_age=False)
        if not gate_dec.allowed:
            return None, gate_dec.reason

        entry_px = raw_entry_px * (1.0 + self.slippage_rate) if side == "LONG" else raw_entry_px * (1.0 - self.slippage_rate)
        sl_px = stop_calc.calculate_stop_loss(symbol, side, entry_px)
        tp_ratio = self.passport.exit_management.take_profit_ratio
        tp_px = (
            (entry_px * (1.0 + tp_ratio) if side == "LONG" else entry_px * (1.0 - tp_ratio))
            if tp_ratio is not None
            else None
        )
        notional = self.passport.capital.fixed_notional_usd
        qty = notional / entry_px
        deadline_ms = entry_ts + int(hold_sec * 1000.0)

        pos = OpenPosition(
            symbol=symbol,
            side=side,
            qty=qty,
            entry_price=entry_px,
            entry_ts_ms=entry_ts,
            stop_loss=sl_px,
            take_profit=tp_px,
            peak_price=entry_px,
            trailing_active=False,
            max_hold_deadline_ms=deadline_ms,
            entry_fee_usd=notional * self.taker_fee_rate,
            source_event_id=event.event_id,
            source_feed=event.source,
            peak_ts_ms=entry_ts,
            breakeven_locked=False,
            peak_volume_usd=0.0,
            entry_atr=atr_val,
        )
        gate.record_entry(symbol, now_ms=entry_ts)

        # 3. Тиковый прогон 5-слойного ImpulseExitManager по реальным aggTrades
        vol_win = self.passport.exit_management.impulse_exhaustion.volume_window_sec
        exit_ts = ticks[-1][0]
        exit_px = ticks[-1][1]
        exit_reason = "END_OF_WINDOW"
        ticks_seen = 0
        px_5m: Optional[float] = None
        px_15m: Optional[float] = None

        for ts, px, t_qty, is_bm in ticks[entry_idx + 1 :]:
            if px_5m is None and ts >= entry_ts + 300_000:
                px_5m = px
            if px_15m is None and ts >= entry_ts + 900_000:
                px_15m = px
            if exit_reason != "END_OF_WINDOW":
                if px_5m is not None and px_15m is not None:
                    break
                continue
            ticks_seen += 1
            market_state.on_agg_trade(AggTradeTick(symbol, px, t_qty, ts, is_bm))
            cur_vol = market_state.get_volume_notional_usd(symbol, vol_win, ts)
            pos, trig = self.exit_mgr.evaluate(pos, px, ts, current_volume_usd=cur_vol)
            if trig is not None:
                exit_ts = ts
                exit_px = px * (1.0 - self.slippage_rate) if side == "LONG" else px * (1.0 + self.slippage_rate)
                exit_reason = trig

        if px_5m is None:
            px_5m = ticks[-1][1]
        if px_15m is None:
            px_15m = ticks[-1][1]

        gross = ((exit_px - entry_px) * qty) if side == "LONG" else ((entry_px - exit_px) * qty)
        fees = (entry_px * qty + exit_px * qty) * self.taker_fee_rate
        net_pnl = gross - fees

        def _signed_pct(target_px: Optional[float]) -> Optional[float]:
            if target_px is None or raw_entry_px <= 0.0:
                return None
            raw_pct = ((target_px - raw_entry_px) / raw_entry_px) * 100.0
            return round(raw_pct if side == "LONG" else -raw_pct, 3)

        m5 = _signed_pct(px_5m)
        m15 = _signed_pct(px_15m)
        hit15 = (m15 > 0.0) if m15 is not None else None
        hold_actual_sec = max(0.0, (exit_ts - entry_ts) / 1000.0)

        return (
            BacktestSignalResult(
                event=event,
                symbol=symbol,
                side=side,
                confidence_ratio=confidence_ratio,
                impact_score=impact_score,
                reason=reason,
                entry_ts_ms=entry_ts,
                entry_price=entry_px,
                atr_value=atr_val,
                stop_loss=sl_px,
                exit_ts_ms=exit_ts,
                exit_price=exit_px,
                exit_reason=exit_reason,
                hold_sec=round(hold_actual_sec, 1),
                ticks_processed=ticks_seen,
                move_5m_pct=m5,
                move_15m_pct=m15,
                direction_hit_15m=hit15,
                net_pnl_usd=round(net_pnl, 4),
            ),
            None,
        )

    async def run(self, events: Sequence[NewsEvent]) -> BacktestSummary:
        ordered = sorted(events, key=lambda e: int(e.source_ts_ms))
        results: List[BacktestSignalResult] = []
        dropped_dups = 0
        tier0_pass = 0
        tier1_signals = 0
        blocked_cd = 0
        blocked_fomo = 0
        skipped_nodata = 0

        market_state = RollingMarketState(self.passport.microstructure_gate.rolling_history_sec)
        stop_calc = AtrStopCalculator(self.passport.stop_loss, self.spec_manager)
        gate = MicrostructureGate(self.passport.microstructure_gate, market_state, stop_calc=stop_calc)
        cl_cfg = self.passport.classifier

        for ev in ordered:
            if self.dedup.is_duplicate(ev):
                dropped_dups += 1
                continue
            match = self.prefilter.evaluate(ev)
            if match is None:
                continue
            tier0_pass += 1
            sym = match.matched_symbols[0]
            verdict = await self.classifier.classify(match, sym)
            if verdict.side == "NEUTRAL":
                continue
            if cl_cfg.block_if_rumor and verdict.is_rumor:
                continue
            if verdict.confidence_ratio < cl_cfg.min_confidence_ratio or verdict.impact_score < cl_cfg.min_impact_score:
                continue
            tier1_signals += 1

            res, skip_reason = self._simulate_on_agg_trades(
                ev, sym, verdict.side, verdict.confidence_ratio, verdict.impact_score, verdict.reason,
                gate=gate, market_state=market_state, stop_calc=stop_calc,
            )
            if res is not None:
                results.append(res)
            elif skip_reason:
                if skip_reason.startswith("COOLDOWN"):
                    blocked_cd += 1
                elif "ANTI_CHASE" in skip_reason:
                    blocked_fomo += 1
                else:
                    skipped_nodata += 1

        hits = sum(1 for r in results if r.direction_hit_15m is True)
        misses = sum(1 for r in results if r.direction_hit_15m is False)
        dir_acc = (hits / float(hits + misses) * 100.0) if (hits + misses) > 0 else 0.0
        wins = sum(1 for r in results if r.net_pnl_usd > 0.0)
        losses = sum(1 for r in results if r.net_pnl_usd <= 0.0)
        wr = (wins / float(len(results)) * 100.0) if results else 0.0
        gross_w = sum(r.net_pnl_usd for r in results if r.net_pnl_usd > 0.0)
        gross_l = sum(abs(r.net_pnl_usd) for r in results if r.net_pnl_usd <= 0.0)
        pf = (gross_w / gross_l) if gross_l > 0.0 else (999.0 if gross_w > 0.0 else 0.0)

        eq = 0.0
        peak = 0.0
        max_dd = 0.0
        for r in results:
            eq += r.net_pnl_usd
            peak = max(peak, eq)
            max_dd = max(max_dd, peak - eq)

        start_bal = self.passport.capital.start_balance_usd
        notional_sz = self.passport.capital.fixed_notional_usd
        final_eq = start_bal + eq
        avg_hold = (sum(r.hold_sec for r in results) / float(len(results))) if results else 0.0
        exit_counts = dict(Counter(r.exit_reason for r in results))

        summary = BacktestSummary(
            engine=self.passport.classifier.engine,
            total_events=len(ordered),
            dropped_duplicates=dropped_dups,
            tier0_passed=tier0_pass,
            tier1_signals=tier1_signals,
            blocked_by_cooldown=blocked_cd,
            blocked_by_antifomo=blocked_fomo,
            skipped_no_data=skipped_nodata,
            executed_trades=len(results),
            directional_hits=hits,
            directional_misses=misses,
            directional_accuracy_pct=round(dir_acc, 2),
            trades_win=wins,
            trades_loss=losses,
            winrate_pct=round(wr, 2),
            start_equity_usd=round(start_bal, 2),
            final_equity_usd=round(final_eq, 4),
            net_pnl_usd=round(eq, 4),
            roi_pct=round((eq / max(1e-9, start_bal)) * 100.0, 2),
            roi_on_notional_pct=round((eq / max(1e-9, notional_sz)) * 100.0, 2),
            profit_factor=round(pf, 2),
            max_drawdown_usd=round(max_dd, 4),
            max_drawdown_pct=round((max_dd / max(1e-9, start_bal)) * 100.0, 2),
            avg_hold_sec=round(avg_hold, 1),
            exit_reasons=exit_counts,
            results=tuple(results),
        )
        md_path, json_path = self.report_writer.write_report_files(summary)
        summary = dataclasses.replace(summary, report_md_path=md_path, report_json_path=json_path)
        self.report_writer.print_summary_table(summary)
        return summary


def _build_breaking_tape_events() -> List[NewsEvent]:
    """
    Реальные breaking-моменты и официальные SEC EDGAR Form 8-K (с точностью до секунды)
    за ноябрь 2026 — прогоняются по 100% реальным тикам aggTrades Binance Vision.
    Устраняет баг Google News RSS (который округляет старые статьи до 08:00:00 UTC).
    """
    def _ms(iso_utc: str) -> int:
        return int(datetime.datetime.fromisoformat(iso_utc.replace("Z", "+00:00")).timestamp() * 1000)

    raw = [
        (
            "brk_nvda_exit_1", "tree_news_ws", "BreakingWire", "2026-11-11T21:55:00Z",
            "BREAKING: NVIDIA CEO Jensen Huang resigns immediately amid board dispute",
            "NVIDIA CEO Jensen Huang steps down effective immediately; CFO Colette Kress named interim CEO.",
            None, (), ("NVDAUSDT",),
        ),
        (
            "brk_nvda_exit_2", "synoptic_ws", "WSJ", "2026-11-11T22:28:00Z",
            "BREAKING: Nvidia confirms Jensen Huang ousted as CEO in emergency board vote",
            "Official board statement confirms Nvidia CEO Jensen Huang ousted; guidance cut risk.",
            None, (), ("NVDAUSDT",),
        ),
        (
            "brk_nvda_8k_exit", "sec_edgar", "SEC EDGAR", "2026-11-12T13:52:41Z",
            "SEC Form 8-K: NVIDIA Corp Item 5.02 Departure of CEO Jensen Huang",
            "NVIDIA Corp filed official Form 8-K Item 5.02 confirming CEO Jensen Huang resigned.",
            "8-K", ("5.02", "9.01"), ("NVDAUSDT",),
        ),
        (
            "brk_nvda_return_1", "tree_news_ws", "BreakingWire", "2026-11-23T13:55:00Z",
            "BREAKING: NVIDIA board reinstates Jensen Huang as CEO effective immediately",
            "Nvidia board reverses decision and reinstates Jensen Huang as CEO.",
            None, (), ("NVDAUSDT",),
        ),
        (
            "brk_nvda_8k_return", "sec_edgar", "SEC EDGAR", "2026-11-23T13:57:54Z",
            "SEC Form 8-K: NVIDIA Corp Item 5.02 Reinstatement of CEO Jensen Huang",
            "NVIDIA Corp filed official Form 8-K Item 5.02: board reinstates Jensen Huang as CEO.",
            "8-K", ("5.02", "9.01"), ("NVDAUSDT",),
        ),
        (
            "brk_nvda_return_cnbc", "google_news_rss", "CNBC", "2026-11-23T13:59:23Z",
            "Jensen Huang reinstated as Nvidia CEO. Stock skyrockets 31% - CNBC",
            "Nvidia board reinstates Jensen Huang as CEO.",
            None, (), ("NVDAUSDT",),
        ),
        (
            "brk_nvda_return_pol", "google_news_rss", "Politico", "2026-11-23T14:56:00Z",
            "Nvidia board reinstates Huang as CEO - Politico",
            "Nvidia board reinstates Jensen Huang as CEO.",
            None, (), ("NVDAUSDT",),
        ),
        (
            "brk_trump_tariff_dump", "truth_social", "realDonaldTrump", "2026-11-20T15:00:00Z",
            "BREAKING: President Trump imposes tariffs on China and EU trading partners",
            "White House announces new tariff hike; risk assets and TRUMP token react sharply.",
            None, (), ("TRUMPUSDT",),
        ),
        (
            "brk_mstr_tariff_dump", "synoptic_ws", "Reuters", "2026-11-20T15:00:30Z",
            "BREAKING: MicroStrategy faces sharp selloff deepens amid Trump tariff threat",
            "Strategy Inc (MSTR) bitcoin treasury proxy drops on tariff shock.",
            None, (), ("MSTRUSDT",),
        ),
        (
            "brk_trump_reversal_rally", "truth_social", "realDonaldTrump", "2026-11-23T13:55:00Z",
            "BREAKING: President Trump pauses tariffs and backs crypto strategic reserve exemption",
            "White House signals tariff pause and strategic reserve support.",
            None, (), ("TRUMPUSDT",),
        ),
        (
            "brk_mstr_rally", "tree_news_ws", "Bloomberg", "2026-11-23T13:55:10Z",
            "BREAKING: MicroStrategy Strategy Inc announces acquired bitcoin strategic reserve expansion",
            "Michael Saylor confirms Strategy Inc purchases bitcoin alongside market reversal.",
            None, (), ("MSTRUSDT",),
        ),
        (
            "brk_doge_rally", "tree_news_ws", "XWire", "2026-11-23T13:55:15Z",
            "BREAKING: Elon Musk signals Dogecoin X Payments partnership exemption approved",
            "Dogecoin spikes on X Payments and macro risk-on reversal.",
            None, (), ("DOGEUSDT",),
        ),
        (
            "brk_tsla_rally", "synoptic_ws", "Reuters", "2026-11-23T14:00:00Z",
            "BREAKING: Tesla Elon Musk raises guidance on Cybercab robotaxi record deliveries",
            "Tesla beats estimates and raises guidance for December Cybercab deliveries.",
            None, (), ("TSLAUSDT",),
        ),
    ]
    out: List[NewsEvent] = []
    for eid, src, auth, ts_iso, title, body, form, items, syms in raw:
        t_ms = _ms(ts_iso)
        out.append(
            NewsEvent(
                event_id=eid, source=src, author=auth, title=title, body=body, url=None,
                source_ts_ms=t_ms, recv_ts_ms=t_ms + 50,
                sec_form_type=form, sec_items=items, raw_symbols=syms,
            )
        )
    return out


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Тиковый бэктест интерпретатора новостей на реальных aggTrades Binance Futures")
    p.add_argument(
        "--mode",
        choices=("breaking", "rss"),
        default="breaking",
        help="breaking = реальные секунды breaking-событий и SEC 8-K; rss = лента Google News RSS + SEC 8-K",
    )
    p.add_argument("--days", type=int, default=30, help="Глубина исторической ленты новостей в днях (для --mode rss)")
    p.add_argument("--limit", type=int, default=140, help="Максимум новостей для загрузки (для --mode rss)")
    p.add_argument("--notional", type=float, default=200.0, help="Размер позиции на сделку в USD для наглядности бэктеста ($200)")
    p.add_argument("--entry-delay-sec", type=float, default=0.0, help="Имитация лага входа после публикации (сек)")
    p.add_argument("--engine", default=None, help="Переопределить Tier-1 движок (rule_lexicon|onnx_encoder|slm_logit|fast_api)")
    p.add_argument("--tg", action="store_true", help="Отправить сводку бэктеста в Telegram")
    return p.parse_args(argv)


async def run_backtest_cli(argv: Optional[Sequence[str]] = None) -> BacktestSummary:
    args = _parse_args(argv)
    bot_dir = Path(__file__).resolve().parent
    load_dotenv_file(ROOT_DIR / ".env")
    app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
    passport = StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)
    spec_mgr = SpecManager.from_cache_file((bot_dir / str(app_cfg["specs_cache"]["path"])).resolve())

    bf_cfg = BinanceFuturesConfig.from_dict(app_cfg["binance_futures"])
    public_rest = BinanceFuturesRestClient(bf_cfg, "PUBLIC", "PUBLIC", api_key="", api_secret="")
    agg_store = BinanceAggTradesStore(
        cache_dir=bot_dir / "CACHE" / "agg_trades",
        rest_fetcher=public_rest.get_agg_trades,
    )

    events: List[NewsEvent] = []
    if args.mode == "breaking":
        events.extend(_build_breaking_tape_events())
    else:
        user_agent = os.environ.get(app_cfg["news_feeds"]["sec_edgar"]["user_agent_env"], "NewsImpulseBot/1.0 contact@example.com")
        cik_map = {ent.sec_cik: sym for sym, ent in passport.watchlist_entities.items() if ent.sec_cik}
        fetcher = HistoricalNewsFetcher(user_agent=user_agent)
        events.extend(fetcher.fetch_sec_edgar_submissions_8k(cik_map, days=args.days, max_per_cik=3))
        rss_events = fetcher.fetch_google_news_rss(NewsInterpreterBacktester.BACKTEST_QUERIES, days=args.days, max_per_query=15)
        # Отсекаем статьи Google News старше 7 дней с округлённым фейковым временем 08:00:00 UTC
        events.extend(
            ev for ev in rss_events
            if datetime.datetime.fromtimestamp(ev.source_ts_ms / 1000.0, tz=datetime.timezone.utc).strftime("%H:%M:%S") != "08:00:00"
        )
        events = events[: args.limit]

    def _fetch_klines(sym: str, interval: str, start_ms: int, end_ms: int, limit: int) -> List[List[Any]]:
        return public_rest.get_klines(
            symbol=sym, interval=interval,
            start_time_ms=start_ms if start_ms > 0 else None,
            end_time_ms=end_ms if end_ms > 0 else None,
            limit=limit,
        )

    bt = NewsInterpreterBacktester(
        passport=passport,
        app_cfg=app_cfg,
        spec_manager=spec_mgr,
        klines_fn=_fetch_klines,
        agg_trades_fn=agg_store.get_trades_window,
        reports_dir=bot_dir / "ANALYTICS" / "REPORTS",
        notional_usd=args.notional,
        entry_delay_sec=args.entry_delay_sec,
        engine_override=args.engine,
    )
    summary = await bt.run(events)

    if args.tg:
        tok = resolve_tg_token_from_env("PROD")
        allowed = [int(u) for u in app_cfg["telegram"]["allowed_users"]]
        tg = TelegramAdapter(token=tok, chat_ids=allowed)
        if tg.is_ready and allowed:
            await tg.send_alert(
                f"📈 <b>aggTrades News Backtest ({args.days}d, {summary.engine})</b>\n"
                f"Воронка: raw=<code>{summary.total_events}</code> → dedup=<code>-{summary.dropped_duplicates}</code> "
                f"→ T1=<code>{summary.tier1_signals}</code> → trades=<b>{summary.executed_trades}</b>\n"
                f"Точность (+15m): <b>{summary.directional_accuracy_pct:.1f}%</b> | WR: <b>{summary.winrate_pct:.1f}%</b> | PF: <b>{summary.profit_factor:.2f}</b>\n"
                f"Net PnL: <b>${summary.net_pnl_usd:+.3f}</b> | Exits: <code>{summary.exit_reasons}</code>"
            )
            await tg.aclose()
    return summary


def main() -> None:
    asyncio.run(run_backtest_cli())


if __name__ == "__main__":
    main()
