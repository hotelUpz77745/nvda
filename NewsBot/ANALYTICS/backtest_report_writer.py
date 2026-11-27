# Path: NewsBot/ANALYTICS/backtest_report_writer.py
# Role: Модели результатов тикового aggTrades бэктеста, вывод сводной таблицы в консоль и генерация файлов отчёта (.md + .json)

from __future__ import annotations

import dataclasses
import datetime
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Optional, Tuple

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.config_loader import NewsStrategyPassport
from NewsBot.CORE.models import NewsEvent, SideType
from NewsBot.demo_news_parser import _fmt_utc


@dataclass(frozen=True, slots=True)
class BacktestSignalResult:
    """Результат тикового прогона одного исторического сигнала на реальных aggTrades Binance Futures."""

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
    exit_ts_ms: int
    exit_price: float
    exit_reason: str
    hold_sec: float
    ticks_processed: int
    move_5m_pct: Optional[float]
    move_15m_pct: Optional[float]
    direction_hit_15m: Optional[bool]
    net_pnl_usd: float


@dataclass(frozen=True, slots=True)
class BacktestSummary:
    """Сводные метрики воронки, точности интерпретатора и торгового PnL тикового бэктеста."""

    engine: str
    total_events: int
    dropped_duplicates: int
    tier0_passed: int
    tier1_signals: int
    blocked_by_cooldown: int
    blocked_by_corr_burst: int
    blocked_by_antifomo: int
    skipped_no_data: int
    executed_trades: int
    directional_hits: int
    directional_misses: int
    directional_accuracy_pct: float
    trades_win: int
    trades_loss: int
    winrate_pct: float
    start_equity_usd: float
    final_equity_usd: float
    net_pnl_usd: float
    roi_pct: float
    roi_on_notional_pct: float
    profit_factor: float
    max_drawdown_usd: float
    max_drawdown_pct: float
    avg_hold_sec: float
    exit_reasons: Dict[str, int]
    results: Tuple[BacktestSignalResult, ...]
    report_md_path: Optional[Path] = None
    report_json_path: Optional[Path] = None


class BacktestReportWriter:
    """Печатает наглядную сводную таблицу в консоль и сохраняет детальный отчёт в .md и .json."""

    def __init__(self, passport: NewsStrategyPassport, reports_dir: Optional[Path], logger: UnifiedLogger):
        self.passport = passport
        self.reports_dir = Path(reports_dir) if reports_dir is not None else None
        self.logger = logger

    def write_report_files(self, s: BacktestSummary) -> Tuple[Optional[Path], Optional[Path]]:
        if self.reports_dir is None:
            return None, None
        self.reports_dir.mkdir(parents=True, exist_ok=True)
        ts_tag = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d_%H%M%S")
        md_path = self.reports_dir / f"backtest_report_{ts_tag}.md"
        json_path = self.reports_dir / f"backtest_report_{ts_tag}.json"

        sl = self.passport.stop_loss
        tr = self.passport.exit_management.trailing
        be = self.passport.exit_management.breakeven
        ek = self.passport.exit_management.early_no_follow_through
        ex = self.passport.exit_management.impulse_exhaustion
        lines = [
            f"# News Impulse aggTrades Backtest Report ({ts_tag} UTC)",
            "",
            "## 1. Конфигурация прогона",
            f"- **Engine Tier-1:** `{s.engine}` | **Order:** `{self.passport.entry_execution.order_type}` (Auto-IOC `>=${self.passport.entry_execution.auto_ioc_above_notional_usd}`) | **Sizing:** `{self.passport.capital.sizing_mode}` (`${self.passport.capital.fixed_notional_usd:.2f}` / risk `${self.passport.capital.risk_parity_risk_per_trade_usd:.2f}`)",
            f"- **Virtual SL:** `{sl.mode}` (`{sl.atr.multiplier}xATR {sl.atr.timeframe} p={sl.atr.period}`) | **Orderbook Guards:** `{self.passport.microstructure_gate.orderbook_guards_enabled}`",
            f"- **Breakeven:** `max({be.trigger_atr_multiplier}xATR, +{be.trigger_profit_ratio*100:.2f}%) -> +{be.offset_profit_ratio*100:.2f}%` | **EarlyKill:** `{ek.check_after_sec:.0f}s (< +{ek.min_favorable_move_ratio*100:.2f}%)`",
            f"- **Exhaustion:** stall `{ex.peak_stall_sec:.0f}s`, vol_decay `<={ex.volume_decay_ratio}x` (`{ex.volume_window_sec:.0f}s`)",
            f"- **Trailing:** act=`max({tr.activation_atr_multiplier}xATR, {tr.activation_fixed_ratio*100:.1f}%)`, cb=`max({tr.callback_atr_multiplier}xATR, {tr.callback_fixed_ratio*100:.1f}%)`",
            f"- **Cooldown:** `{self.passport.microstructure_gate.symbol_cooldown_sec:.0f}s` | **CorrBurst:** `{self.passport.microstructure_gate.max_same_direction_burst_entries}/{self.passport.microstructure_gate.same_direction_burst_window_sec:.0f}s` | **Anti-FOMO:** `60s={self.passport.microstructure_gate.max_chase_atr_multiplier}xATR`, `15m={self.passport.microstructure_gate.max_15m_chase_atr_multiplier}xATR`",
            "",
            "## 2. Воронка и ключевые метрики",
            "| Метрика | Значение |",
            "|---|---|",
            f"| Всего новостей | {s.total_events} |",
            f"| Отсеяно антидублём (Level 1) | {s.dropped_duplicates} |",
            f"| Прошли Tier-0 / Tier-1 сигналы | {s.tier0_passed} / {s.tier1_signals} |",
            f"| Блок Cooldown / CorrBurst / Anti-FOMO / Нет тиков | {s.blocked_by_cooldown} / {s.blocked_by_corr_burst} / {s.blocked_by_antifomo} / {s.skipped_no_data} |",
            f"| Исполнено тиковых сделок | **{s.executed_trades}** |",
            f"| Точность направления интерпретатора (+15m) | **{s.directional_accuracy_pct:.1f}%** ({s.directional_hits} HIT / {s.directional_misses} MISS) |",
            f"| Winrate / Profit Factor | **{s.winrate_pct:.1f}%** ({s.trades_win}W/{s.trades_loss}L) / **{s.profit_factor:.2f}** |",
            f"| Start Equity → Final Equity | **${s.start_equity_usd:,.2f} → ${s.final_equity_usd:,.2f}** |",
            f"| Net PnL / ROI (капитал) / ROI (к сайзу) | **${s.net_pnl_usd:+.4f}** / **{s.roi_pct:+.2f}%** / **{s.roi_on_notional_pct:+.2f}%** |",
            f"| Max Drawdown | **${s.max_drawdown_usd:.4f}** ({s.max_drawdown_pct:.2f}%) |",
            f"| Среднее удержание / Причины выхода | {s.avg_hold_sec:.1f}с / `{s.exit_reasons}` |",
            "",
            "## 3. Таблица сделок (real aggTrades)",
            "| # | UTC Время | Тикер | Side | Вход | Вирт. SL (ATR) | Выход | Причина | Hold(s) | Тиков | +5m% | +15m% | Dir | Net PnL | Заголовок |",
            "|---|---|---|---|---:|---:|---:|---|---:|---:|---:|---:|---|---:|---|",
        ]
        for i, r in enumerate(s.results, 1):
            dir_s = "HIT" if r.direction_hit_15m else "MISS"
            atr_s = f"{r.atr_value:.3g}" if r.atr_value is not None else "fb"
            title_safe = r.event.title.replace("|", "/")[:75]
            lines.append(
                f"| {i} | {_fmt_utc(r.entry_ts_ms)} | {r.symbol} | {r.side} | {r.entry_price:.5g} | "
                f"{r.stop_loss} ({atr_s}) | {r.exit_price:.5g} | {r.exit_reason} | {r.hold_sec:.0f} | "
                f"{r.ticks_processed} | {r.move_5m_pct} | {r.move_15m_pct} | {dir_s} | ${r.net_pnl_usd:+.3f} | {title_safe} |"
            )
        md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

        json_payload = {
            "summary": {
                k: v
                for k, v in dataclasses.asdict(s).items()
                if k not in ("results", "report_md_path", "report_json_path")
            },
            "trades": [
                {
                    "entry_utc": _fmt_utc(r.entry_ts_ms),
                    "symbol": r.symbol,
                    "side": r.side,
                    "entry_price": r.entry_price,
                    "stop_loss": r.stop_loss,
                    "atr_value": r.atr_value,
                    "exit_price": r.exit_price,
                    "exit_reason": r.exit_reason,
                    "hold_sec": r.hold_sec,
                    "ticks_processed": r.ticks_processed,
                    "move_5m_pct": r.move_5m_pct,
                    "move_15m_pct": r.move_15m_pct,
                    "direction_hit_15m": r.direction_hit_15m,
                    "net_pnl_usd": r.net_pnl_usd,
                    "source": r.event.source,
                    "title": r.event.title,
                    "reason": r.reason,
                }
                for r in s.results
            ],
        }
        json_path.write_text(json.dumps(json_payload, indent=2, ensure_ascii=False), encoding="utf-8")
        return md_path, json_path

    def print_summary_table(self, s: BacktestSummary) -> None:
        bar = "=" * 116
        self.logger.info(bar)
        self.logger.info(
            f"AGGTRADES NEWS BACKTEST | engine={s.engine} | size=${self.passport.capital.fixed_notional_usd:.2f} | "
            f"entry={self.passport.entry_execution.order_type} | SL={self.passport.stop_loss.mode}({self.passport.stop_loss.atr.multiplier}xATR)"
        )
        self.logger.info(
            f"FUNNEL : raw={s.total_events} -> dedup_drop={s.dropped_duplicates} -> T0={s.tier0_passed} -> "
            f"T1={s.tier1_signals} -> cd={s.blocked_by_cooldown} / burst={s.blocked_by_corr_burst} / "
            f"fomo={s.blocked_by_antifomo} / nodata={s.skipped_no_data} -> EXECUTED={s.executed_trades}"
        )
        self.logger.info(
            f"EQUITY : Start=${s.start_equity_usd:,.2f} -> Final=${s.final_equity_usd:,.2f} | "
            f"NetPnL=${s.net_pnl_usd:+.3f} | ROI(cap)={s.roi_pct:+.2f}% | ROI(size)={s.roi_on_notional_pct:+.2f}% | "
            f"MaxDD=${s.max_drawdown_usd:.3f} ({s.max_drawdown_pct:.2f}%)"
        )
        self.logger.info(
            f"METRICS: DirAcc(+15m)={s.directional_accuracy_pct:.1f}% ({s.directional_hits}/{s.directional_hits+s.directional_misses}) | "
            f"WR={s.winrate_pct:.1f}% ({s.trades_win}W/{s.trades_loss}L) | PF={s.profit_factor:.2f} | AvgHold={s.avg_hold_sec:.1f}s"
        )
        self.logger.info(f"EXITS  : {s.exit_reasons}")
        self.logger.info("-" * 116)
        self.logger.info(
            f"{'#':<3} {'UTC TIME':<20} {'SYM':<10} {'SIDE':<5} {'IN':>9} {'SL':>9} {'OUT':>9} "
            f"{'EXIT_REASON':<18} {'HOLD':>5} {'TICKS':>6} {'+15m%':>7} {'PNL$':>8}"
        )
        self.logger.info("-" * 116)
        for i, r in enumerate(s.results, 1):
            sl_s = f"{r.stop_loss:.5g}" if r.stop_loss is not None else "-"
            m15_s = f"{r.move_15m_pct:+.2f}" if r.move_15m_pct is not None else "n/a"
            self.logger.info(
                f"{i:<3} {_fmt_utc(r.entry_ts_ms):<20} {r.symbol:<10} {r.side:<5} {r.entry_price:>9.5g} {sl_s:>9} "
                f"{r.exit_price:>9.5g} {r.exit_reason:<18} {r.hold_sec:>4.0f}s {r.ticks_processed:>6} {m15_s:>7} {r.net_pnl_usd:>+8.3f}"
            )
            self.logger.info(f"    NEWS [{r.event.source}]: {r.event.title[:104]}")
        self.logger.info(bar)
        if s.report_md_path is not None:
            self.logger.info(f"REPORT SAVED: {s.report_md_path}")
            self.logger.info(f"JSON   SAVED: {s.report_json_path}")
