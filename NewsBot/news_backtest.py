# Path: NewsBot/news_backtest.py
# Role: Бэктест новостного интерпретатора на реальных 1m свечах Binance Futures (точность направления + 2*ATR SL/Trailing PnL)

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import html
import os
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from API.BINANCE.rest_client import BinanceFuturesConfig, BinanceFuturesRestClient
from API.env_loader import load_dotenv_file
from NewsBot.CLASSIFIER.classifier_factory import ClassifierFactory
from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.config_loader import NewsStrategyPassport, StrictConfigLoader
from NewsBot.CORE.models import NewsEvent, OpenPosition, SideType
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.demo_news_parser import HistoricalNewsFetcher, _fmt_utc
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.INGESTION.deduplicator import EventDeduplicator
from NewsBot.MICROSTRUCTURE.atr_calculator import AtrStopCalculator, compute_atr_from_klines
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper
from NewsBot.TG.tg_adapter import TelegramAdapter, resolve_tg_token_from_env

KlinesWindowFn = Callable[[str, str, int, int, int], List[List[Any]]]


@dataclass(frozen=True, slots=True)
class BacktestSignalResult:
    """Результат проверки одного исторического сигнала на реальных 1m свечах Binance Futures."""

    event: NewsEvent
    symbol: str
    side: SideType
    confidence_ratio: float
    impact_score: int
    reason: str
    entry_ts_ms: int
    entry_price: float
    atr_value: Optional[float]
    stop_loss: Optional[float]
    exit_price: float
    exit_reason: str
    move_5m_pct: Optional[float]
    move_15m_pct: Optional[float]
    direction_hit_15m: Optional[bool]
    net_pnl_usd: float


@dataclass(frozen=True, slots=True)
class BacktestSummary:
    """Итоговая сводка качества интерпретатора новостей и PnL бэктеста."""

    total_events: int
    signals_generated: int
    signals_with_binance_data: int
    directional_hits: int
    directional_misses: int
    directional_accuracy_pct: float
    trades_win: int
    trades_loss: int
    winrate_pct: float
    net_pnl_usd: float
    profit_factor: float
    max_drawdown_usd: float
    results: Tuple[BacktestSignalResult, ...]


class NewsInterpreterBacktester:
    """
    Проверяет качество связки «Текст новости -> Сигнал -> 2*ATR SL / Trailing / MaxHold» на исторических 1m свечах Binance:
    - считает ATR строго ДО момента новости (0 look-ahead);
    - проверяет реальный ход цены +5m и +15m (точность интерпретатора: HIT / MISS);
    - симулирует вход на fixed notional ($20) с пессимистичным порядком проверки SL внутри 1m свечи (SL -> Trailing -> TP -> MaxHold).
    """

    def __init__(
        self,
        passport: NewsStrategyPassport,
        app_cfg: Dict[str, Any],
        spec_manager: SpecManager,
        klines_fn: KlinesWindowFn,
        slippage_rate: float = 0.0003,
        taker_fee_rate: float = 0.0005,
        entry_delay_sec: float = 0.0,
        engine_override: Optional[str] = None,
    ):
        if engine_override:
            new_clf = dataclasses.replace(passport.classifier, engine=engine_override.strip().lower())
            passport = dataclasses.replace(passport, classifier=new_clf)
        self.passport = passport
        self.app_cfg = app_cfg
        self.spec_manager = spec_manager
        self._klines_fn = klines_fn
        self.slippage_rate = float(slippage_rate)
        self.taker_fee_rate = float(taker_fee_rate)
        self.entry_delay_ms = int(float(entry_delay_sec) * 1000.0)
        self.logger = UnifiedLogger("NewsBacktest")

        self.dedup = EventDeduplicator(
            ring_size=int(app_cfg["news_feeds"]["dedup_ring_size"]),
            ttl_sec=float(app_cfg["news_feeds"]["dedup_ttl_sec"]),
        )
        self.prefilter = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter)
        self.classifier = ClassifierFactory.create(passport.classifier)
        self.exit_mgr = ImpulseExitManager(passport.exit_management)

    def _simulate_on_1m_candles(
        self,
        event: NewsEvent,
        symbol: str,
        side: SideType,
        confidence_ratio: float,
        impact_score: int,
        reason: str,
    ) -> Optional[BacktestSignalResult]:
        entry_target_ms = int(event.source_ts_ms) + self.entry_delay_ms
        hold_sec = self.passport.exit_management.max_hold_sec or 900.0
        horizon_ms = int(max(hold_sec, 900.0) * 1000.0) + 120_000

        # 1. Загружаем 1m свечи после новости
        try:
            bars_1m = self._klines_fn(symbol, "1m", entry_target_ms, entry_target_ms + horizon_ms, 60)
        except Exception as exc:
            self.logger.warning(f"[BT] Нет 1m свечей Binance для {symbol} @ {_fmt_utc(entry_target_ms)}: {exc}")
            return None
        if not bars_1m:
            return None

        raw_open = float(bars_1m[0][1])
        if raw_open <= 0.0:
            return None
        entry_px = raw_open * (1.0 + self.slippage_rate) if side == "LONG" else raw_open * (1.0 - self.slippage_rate)
        entry_ts = int(bars_1m[0][0])

        # 2. Загружаем ATR-свечи СТРОГО ДО entry_ts (без look-ahead)
        atr_val: Optional[float] = None
        stop_calc = AtrStopCalculator(self.passport.stop_loss, self.spec_manager)
        if self.passport.stop_loss.mode == "atr":
            try:
                atr_bars = self._klines_fn(
                    symbol,
                    self.passport.stop_loss.atr_timeframe,
                    0,
                    entry_ts - 1,
                    self.passport.stop_loss.atr_period + 5,
                )
                atr_val = compute_atr_from_klines(atr_bars, self.passport.stop_loss.atr_period)
                if atr_val is not None:
                    stop_calc.set_atr(symbol, atr_val)
            except Exception:
                atr_val = None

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
        )

        # 3. Прогон 1m баров в пессимистичном порядке (сначала неблагоприятный экстремум бара -> SL, затем благоприятный -> Trailing/TP)
        exit_px = float(bars_1m[-1][4])
        exit_reason = "END_OF_WINDOW"
        for bar in bars_1m:
            bar_close_ms = int(bar[6]) if len(bar) > 6 else int(bar[0]) + 60_000
            high = float(bar[2])
            low = float(bar[3])
            close = float(bar[4])

            adverse_px = low if side == "LONG" else high
            favorable_px = high if side == "LONG" else low

            # Сначала проверяем пессимистичный SL
            pos, r1 = self.exit_mgr.evaluate(pos, adverse_px, bar_close_ms)
            if r1 in ("STOP_LOSS", "TRAILING_STOP"):
                exit_px = (
                    (pos.stop_loss if (r1 == "STOP_LOSS" and pos.stop_loss is not None) else adverse_px)
                )
                exit_px = exit_px * (1.0 - self.slippage_rate) if side == "LONG" else exit_px * (1.0 + self.slippage_rate)
                exit_reason = r1
                break

            # Затем благоприятный пик (обновляет peak_price и проверяет TP)
            pos, r2 = self.exit_mgr.evaluate(pos, favorable_px, bar_close_ms)
            if r2 == "TAKE_PROFIT":
                exit_px = favorable_px
                exit_reason = r2
                break

            # И закрытие бара (трейлинг после пика или MaxHold)
            pos, r3 = self.exit_mgr.evaluate(pos, close, bar_close_ms)
            if r3 is not None:
                exit_px = close * (1.0 - self.slippage_rate) if side == "LONG" else close * (1.0 + self.slippage_rate)
                exit_reason = r3
                break

        gross = ((exit_px - entry_px) * qty) if side == "LONG" else ((entry_px - exit_px) * qty)
        fees = (entry_px * qty + exit_px * qty) * self.taker_fee_rate
        net_pnl = gross - fees

        # 4. Замер чистого движения цены +5m и +15m для оценки точности интерпретатора текста
        def _signed_move_at(idx: int) -> Optional[float]:
            if len(bars_1m) <= idx:
                return None
            px = float(bars_1m[idx][4])
            raw_pct = ((px - raw_open) / raw_open) * 100.0
            return round(raw_pct if side == "LONG" else -raw_pct, 3)

        m5 = _signed_move_at(min(4, len(bars_1m) - 1))
        m15 = _signed_move_at(min(14, len(bars_1m) - 1))
        hit15 = (m15 > 0.0) if m15 is not None else None

        return BacktestSignalResult(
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
            exit_price=exit_px,
            exit_reason=exit_reason,
            move_5m_pct=m5,
            move_15m_pct=m15,
            direction_hit_15m=hit15,
            net_pnl_usd=round(net_pnl, 4),
        )

    async def run(self, events: Sequence[NewsEvent]) -> BacktestSummary:
        results: List[BacktestSignalResult] = []
        signals_generated = 0
        cl_cfg = self.passport.classifier

        for ev in events:
            if self.dedup.is_duplicate(ev):
                continue
            match = self.prefilter.evaluate(ev)
            if match is None:
                continue
            sym = match.matched_symbols[0]
            verdict = await self.classifier.classify(match, sym)
            if verdict.side == "NEUTRAL":
                continue
            if cl_cfg.block_if_rumor and verdict.is_rumor:
                continue
            if verdict.confidence_ratio < cl_cfg.min_confidence_ratio or verdict.impact_score < cl_cfg.min_impact_score:
                continue
            signals_generated += 1
            res = self._simulate_on_1m_candles(
                ev, sym, verdict.side, verdict.confidence_ratio, verdict.impact_score, verdict.reason
            )
            if res is not None:
                results.append(res)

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

        summary = BacktestSummary(
            total_events=len(events),
            signals_generated=signals_generated,
            signals_with_binance_data=len(results),
            directional_hits=hits,
            directional_misses=misses,
            directional_accuracy_pct=round(dir_acc, 2),
            trades_win=wins,
            trades_loss=losses,
            winrate_pct=round(wr, 2),
            net_pnl_usd=round(eq, 4),
            profit_factor=round(pf, 2),
            max_drawdown_usd=round(max_dd, 4),
            results=tuple(results),
        )
        self.print_report(summary)
        return summary

    def print_report(self, s: BacktestSummary) -> None:
        self.logger.info("=" * 84)
        self.logger.info(
            f"NEWS BACKTEST REPORT | engine={self.passport.classifier.engine} | "
            f"size=${self.passport.capital.fixed_notional_usd:.2f} | "
            f"SL={self.passport.stop_loss.mode}({self.passport.stop_loss.atr_multiplier}xATR {self.passport.stop_loss.atr_timeframe})"
        )
        self.logger.info(
            f"Events={s.total_events} | Signals={s.signals_generated} | Matched Binance 1m={s.signals_with_binance_data}"
        )
        self.logger.info(
            f"Interpreter 15m Directional Accuracy: {s.directional_accuracy_pct:.1f}% "
            f"(HIT={s.directional_hits} / MISS={s.directional_misses})"
        )
        self.logger.info(
            f"Trade Sim PnL: ${s.net_pnl_usd:+.2f} | WR={s.winrate_pct:.1f}% ({s.trades_win}W/{s.trades_loss}L) | "
            f"PF={s.profit_factor:.2f} | MaxDD=${s.max_drawdown_usd:.2f}"
        )
        self.logger.info("-" * 84)
        for idx, r in enumerate(s.results, 1):
            mark = "HIT" if r.direction_hit_15m else "MISS"
            atr_s = f"{r.atr_value:.4g}" if r.atr_value is not None else "fallback"
            self.logger.info(
                f"[#{idx}] {_fmt_utc(r.entry_ts_ms)} | {r.symbol:<10} {r.side:<5} | {mark:<4} | "
                f"in={r.entry_price:.5g} SL={r.stop_loss} (ATR={atr_s}) -> out={r.exit_price:.5g} ({r.exit_reason}) | "
                f"m5={r.move_5m_pct}% m15={r.move_15m_pct}% | PnL=${r.net_pnl_usd:+.3f}"
            )
            self.logger.info(f"     NEWS [{r.event.source}]: {r.event.title[:110]}")
            self.logger.info(f"     WHY  : conf={r.confidence_ratio:.2f} imp={r.impact_score}/10 | {r.reason}")
        self.logger.info("=" * 84)


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Исторический бэктест интерпретатора новостей на 1m свечах Binance Futures")
    p.add_argument("--days", type=int, default=30, help="Глубина исторической ленты новостей в днях (30)")
    p.add_argument("--limit", type=int, default=40, help="Максимум новостей для загрузки")
    p.add_argument("--entry-delay-sec", type=float, default=0.0, help="Имитация лага входа после времени публикации (сек)")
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
    user_agent = os.environ.get(app_cfg["news_feeds"]["sec_edgar"]["user_agent_env"], "NewsImpulseBot/1.0 contact@example.com")
    cik_map = {ent.sec_cik: sym for sym, ent in passport.watchlist_entities.items() if ent.sec_cik}

    fetcher = HistoricalNewsFetcher(user_agent=user_agent)
    events: List[NewsEvent] = []
    events.extend(fetcher.fetch_sec_edgar_submissions_8k(cik_map, days=args.days, max_per_cik=3))
    events.extend(fetcher.fetch_google_news_rss(fetcher.DEFAULT_QUERIES, days=args.days, max_per_query=8))
    events = events[: args.limit]

    def _fetch_klines(sym: str, interval: str, start_ms: int, end_ms: int, limit: int) -> List[List[Any]]:
        return public_rest.get_klines(
            symbol=sym,
            interval=interval,
            start_time_ms=start_ms if start_ms > 0 else None,
            end_time_ms=end_ms if end_ms > 0 else None,
            limit=limit,
        )

    bt = NewsInterpreterBacktester(
        passport=passport,
        app_cfg=app_cfg,
        spec_manager=spec_mgr,
        klines_fn=_fetch_klines,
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
                f"📈 <b>News Backtest ({args.days}d, {passport.classifier.engine})</b>\n"
                f"Сигналов с Binance 1m: <b>{summary.signals_with_binance_data}/{summary.signals_generated}</b>\n"
                f"Точность направления (15m): <b>{summary.directional_accuracy_pct:.1f}%</b> "
                f"(<code>{summary.directional_hits} HIT / {summary.directional_misses} MISS</code>)\n"
                f"PnL (${passport.capital.fixed_notional_usd:.0f}/сделка, 2*ATR SL): <b>${summary.net_pnl_usd:+.2f}</b> | "
                f"WR: <b>{summary.winrate_pct:.1f}%</b> | PF: <b>{summary.profit_factor:.2f}</b>"
            )
            await tg.aclose()
    return summary


def main() -> None:
    asyncio.run(run_backtest_cli())


if __name__ == "__main__":
    main()
