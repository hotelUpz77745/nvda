# Path: NewsBot/ANALYTICS/live_analytics.py
# Role: Полиморфный менеджер статистики PnL, ROI%, MaxDD, CSV-леджера и TXT-сводки (адаптация из CLAVA)

from __future__ import annotations

import csv
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from NewsBot.ANALYTICS.equity_trajectory import EquitySnapshotStore
from NewsBot.CORE.models import ClosedTrade, OpenPosition
from NewsBot.EXECUTION.runtime_state_store import atomic_write_json


class LiveAnalyticsManager:
    """
    Универсальный менеджер торговой статистики (PROD и PAPER):
    - ведёт analytics_<slot>.json, trades_ledger_<slot>.csv и summary_<slot>.txt;
    - считает Net PnL, ROI%, MaxDD (% и $), MinEq, Winrate%, Profit Factor, время удержания и разбивку по фидам;
    - сохраняет состояние между перезапусками.
    """

    def __init__(
        self,
        strategy_id: str,
        mode: str,
        start_balance_usd: float,
        storage_dir: Path,
        symbols: Optional[List[str]] = None,
    ):
        self.strategy_id = str(strategy_id)
        self.mode = str(mode).upper().strip()
        self.start_balance_usd = float(start_balance_usd)
        self.storage_dir = Path(storage_dir)
        self.stats_dir = self.storage_dir / "STATS"
        self.ledgers_dir = self.storage_dir / "LEDGERS"
        self.images_dir = self.storage_dir / "images"
        self.stats_dir.mkdir(parents=True, exist_ok=True)
        self.ledgers_dir.mkdir(parents=True, exist_ok=True)
        self.images_dir.mkdir(parents=True, exist_ok=True)

        self.json_path = self.stats_dir / f"analytics_{self.strategy_id}.json"
        self.ledger_path = self.ledgers_dir / f"trades_ledger_{self.strategy_id}.csv"
        self.report_path = self.stats_dir / f"summary_{self.strategy_id}.txt"
        self.snapshot_store = EquitySnapshotStore(self.stats_dir / "equity_snapshots_cache.json")
        self._last_extrema_flush_mono: float = 0.0
        self.state: Dict[str, Any] = self._load_or_init(symbols or [])
        self._sync_peak_with_snapshots()

    def _sync_peak_with_snapshots(self) -> None:
        st = self.state
        snap_max = self.snapshot_store.get_max_recorded_equity(self.strategy_id)
        if snap_max is not None and snap_max > float(st["peak_equity_usd"]):
            st["peak_equity_usd"] = round(snap_max, 4)
        ledger_pts = self.read_ledger_equity_points()
        if ledger_pts:
            ledger_max = max(eq for _, eq in ledger_pts)
            if ledger_max > float(st.get("peak_realized_equity_usd", st["start_balance_usd"])):
                st["peak_realized_equity_usd"] = round(ledger_max, 4)
            if ledger_max > float(st["peak_equity_usd"]):
                st["peak_equity_usd"] = round(ledger_max, 4)

    def _load_or_init(self, symbols: List[str]) -> Dict[str, Any]:
        now_ms = int(time.time() * 1000)
        if self.json_path.exists():
            try:
                loaded = json.loads(self.json_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict) and "start_balance_usd" in loaded:
                    start_b = float(loaded["start_balance_usd"])
                    cur_eq = float(loaded.get("current_equity_usd", start_b))
                    realized_eq = round(start_b + float(loaded.get("realized_pnl_usd", 0.0)), 4)
                    loaded.setdefault("peak_equity_usd", round(max(start_b, cur_eq, realized_eq), 4))
                    loaded.setdefault("peak_equity_ts_ms", loaded.get("updated_ts_ms", loaded.get("started_ts_ms", now_ms)))
                    loaded.setdefault("peak_realized_equity_usd", round(max(start_b, realized_eq), 4))
                    loaded.setdefault("min_equity_usd", round(min(start_b, cur_eq), 4))
                    loaded.setdefault("min_equity_ts_ms", loaded.get("updated_ts_ms", loaded.get("started_ts_ms", now_ms)))
                    loaded["peak_equity_usd"] = round(
                        max(float(loaded["peak_equity_usd"]), float(loaded["peak_realized_equity_usd"]), start_b), 4
                    )
                    for sym in symbols:
                        loaded["per_coin"].setdefault(sym.upper(), self._empty_coin())
                    return loaded
            except Exception:
                pass
        return {
            "strategy_id": self.strategy_id,
            "mode": self.mode,
            "started_ts_ms": now_ms,
            "updated_ts_ms": now_ms,
            "start_balance_usd": self.start_balance_usd,
            "current_equity_usd": self.start_balance_usd,
            "realized_pnl_usd": 0.0,
            "unrealized_pnl_usd": 0.0,
            "total_fees_usd": 0.0,
            "net_pnl_usd": 0.0,
            "roi_pct": 0.0,
            "peak_equity_usd": self.start_balance_usd,
            "peak_equity_ts_ms": now_ms,
            "peak_realized_equity_usd": self.start_balance_usd,
            "min_equity_usd": self.start_balance_usd,
            "min_equity_ts_ms": now_ms,
            "max_drawdown_pct": 0.0,
            "max_drawdown_usd": 0.0,
            "trades_total": 0,
            "winning_trades": 0,
            "losing_trades": 0,
            "winrate_pct": 0.0,
            "gross_wins_usd": 0.0,
            "gross_losses_usd": 0.0,
            "profit_factor": 0.0,
            "avg_trade_pnl_usd": 0.0,
            "avg_trade_roi_pct": 0.0,
            "_sum_trade_roi_pct": 0.0,
            "hold_min_sec": None,
            "hold_avg_sec": 0.0,
            "hold_max_sec": 0.0,
            "_sum_hold_sec": 0.0,
            "best_trade_usd": 0.0,
            "worst_trade_usd": 0.0,
            "open_longs": 0,
            "open_shorts": 0,
            "exit_reasons": {},
            "per_feed": {},
            "per_coin": {s.upper(): self._empty_coin() for s in symbols},
        }

    @staticmethod
    def _empty_coin() -> Dict[str, Any]:
        return {
            "trades": 0,
            "wins": 0,
            "winrate_pct": 0.0,
            "net_pnl_usd": 0.0,
            "unrealized_pnl_usd": 0.0,
            "fees_usd": 0.0,
            "active_side": None,
            "active_sl": None,
        }

    def record_closed_trade(self, trade: ClosedTrade, current_equity_usd: float) -> None:
        st = self.state
        sym_u = trade.symbol.upper().strip()
        st["trades_total"] += 1
        if trade.net_pnl_usd > 0.0:
            st["winning_trades"] += 1
            st["gross_wins_usd"] = round(float(st["gross_wins_usd"]) + trade.net_pnl_usd, 4)
        else:
            st["losing_trades"] += 1
            st["gross_losses_usd"] = round(float(st["gross_losses_usd"]) + abs(trade.net_pnl_usd), 4)

        st["realized_pnl_usd"] = round(float(st["realized_pnl_usd"]) + trade.net_pnl_usd, 4)
        st["total_fees_usd"] = round(float(st["total_fees_usd"]) + trade.fees_usd, 4)
        st["winrate_pct"] = round((st["winning_trades"] / st["trades_total"]) * 100.0, 2)
        st["profit_factor"] = (
            round(float(st["gross_wins_usd"]) / float(st["gross_losses_usd"]), 2)
            if float(st["gross_losses_usd"]) > 0.0
            else (999.0 if float(st["gross_wins_usd"]) > 0.0 else 0.0)
        )

        hold_sec = max(0.0, (trade.exit_ts_ms - trade.entry_ts_ms) / 1000.0)
        st["_sum_hold_sec"] = float(st["_sum_hold_sec"]) + hold_sec
        st["hold_avg_sec"] = round(st["_sum_hold_sec"] / st["trades_total"], 1)
        st["hold_min_sec"] = (
            round(hold_sec, 1) if st["hold_min_sec"] is None else round(min(float(st["hold_min_sec"]), hold_sec), 1)
        )
        st["hold_max_sec"] = round(max(float(st["hold_max_sec"]), hold_sec), 1)

        notional = max(1e-9, trade.qty * trade.entry_price)
        trade_roi_pct = (trade.net_pnl_usd / notional) * 100.0
        st["_sum_trade_roi_pct"] = float(st["_sum_trade_roi_pct"]) + trade_roi_pct
        st["avg_trade_pnl_usd"] = round(float(st["realized_pnl_usd"]) / st["trades_total"], 2)
        st["avg_trade_roi_pct"] = round(st["_sum_trade_roi_pct"] / st["trades_total"], 2)
        st["best_trade_usd"] = round(max(float(st["best_trade_usd"]), trade.net_pnl_usd), 2)
        st["worst_trade_usd"] = round(min(float(st["worst_trade_usd"]), trade.net_pnl_usd), 2)

        ex_map = st["exit_reasons"]
        ex_map[trade.exit_reason] = int(ex_map.get(trade.exit_reason, 0)) + 1

        feed_name = str(trade.source_feed or "unknown")
        feed_map = st["per_feed"].setdefault(feed_name, {"trades": 0, "net_pnl_usd": 0.0})
        feed_map["trades"] += 1
        feed_map["net_pnl_usd"] = round(float(feed_map["net_pnl_usd"]) + trade.net_pnl_usd, 4)

        coin = st["per_coin"].setdefault(sym_u, self._empty_coin())
        coin["trades"] += 1
        if trade.net_pnl_usd > 0.0:
            coin["wins"] += 1
        coin["winrate_pct"] = round((coin["wins"] / coin["trades"]) * 100.0, 2)
        coin["net_pnl_usd"] = round(float(coin["net_pnl_usd"]) + trade.net_pnl_usd, 4)
        coin["fees_usd"] = round(float(coin["fees_usd"]) + trade.fees_usd, 4)
        coin["active_side"] = None
        coin["active_sl"] = None
        coin["unrealized_pnl_usd"] = 0.0

        move_pct = (
            ((trade.exit_price - trade.entry_price) / trade.entry_price) * 100.0
            if trade.side == "LONG"
            else ((trade.entry_price - trade.exit_price) / trade.entry_price) * 100.0
        )
        realized_eq = round(self.start_balance_usd + float(st["realized_pnl_usd"]), 4)
        if realized_eq > float(st.get("peak_realized_equity_usd", self.start_balance_usd)):
            st["peak_realized_equity_usd"] = realized_eq
        self._update_equity_extrema(current_equity_usd, now_ms=trade.exit_ts_ms)
        self.snapshot_store.record_snapshot(
            self.strategy_id, current_equity_usd, now_ms=trade.exit_ts_ms, force=True
        )
        self._append_ledger_row(trade, move_pct, hold_sec, current_equity_usd)
        self.flush()

    def update_open_positions(
        self,
        open_positions: Dict[str, OpenPosition],
        last_prices: Dict[str, float],
        current_equity_usd: float,
    ) -> None:
        st = self.state
        longs = 0
        shorts = 0
        total_unr = 0.0
        for coin in st["per_coin"].values():
            coin["active_side"] = None
            coin["active_sl"] = None
            coin["unrealized_pnl_usd"] = 0.0

        for sym, pos in open_positions.items():
            sym_u = sym.upper()
            if pos.side == "LONG":
                longs += 1
            else:
                shorts += 1
            px = float(last_prices.get(sym_u, pos.entry_price))
            unr = ((px - pos.entry_price) * pos.qty) if pos.side == "LONG" else ((pos.entry_price - px) * pos.qty)
            total_unr += unr
            coin = st["per_coin"].setdefault(sym_u, self._empty_coin())
            coin["active_side"] = pos.side
            coin["active_sl"] = pos.stop_loss
            coin["unrealized_pnl_usd"] = round(unr, 4)

        st["open_longs"] = longs
        st["open_shorts"] = shorts
        st["unrealized_pnl_usd"] = round(total_unr, 4)
        self._update_equity_extrema(current_equity_usd)

    def update_live_equity(self, current_equity_usd: float, now_ms: Optional[int] = None) -> bool:
        """Мгновенное (0 I/O) обновление плавающего ATH (PeakEq) / MinEq / MaxDD на каждом тике game_loop."""
        st = self.state
        prev_peak = float(st["peak_equity_usd"])
        prev_min = float(st["min_equity_usd"])
        self._update_equity_extrema(current_equity_usd, now_ms=now_ms)
        return float(st["peak_equity_usd"]) > prev_peak or float(st["min_equity_usd"]) < prev_min

    def on_live_tick(
        self,
        current_equity_usd: float,
        now_ms: Optional[int] = None,
        has_open_positions: bool = False,
    ) -> None:
        """
        Вызывается из game_loop_step на каждом тике (0 I/O в штатном режиме):
        - при наличии открытых позиций мгновенно ловит плавающий ATH / MinEq и сбрасывает на диск не чаще раза в 5с;
        - раз в 5 минут сохраняет слепок в EquitySnapshotStore для графика кривой эквити.
        """
        ts_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
        if has_open_positions:
            extrema_changed = self.update_live_equity(current_equity_usd, now_ms=ts_ms)
            if extrema_changed:
                now_mono = time.monotonic()
                if (now_mono - self._last_extrema_flush_mono) >= 5.0:
                    self.flush()
                    self._last_extrema_flush_mono = now_mono
        self.snapshot_store.record_snapshot(self.strategy_id, current_equity_usd, now_ms=ts_ms, force=False)

    def _update_equity_extrema(self, current_equity_usd: float, now_ms: Optional[int] = None) -> None:
        st = self.state
        ts_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
        eq = max(0.0, float(current_equity_usd))
        st["current_equity_usd"] = round(eq, 4)
        st["net_pnl_usd"] = round(eq - self.start_balance_usd, 4)
        st["roi_pct"] = round(((eq - self.start_balance_usd) / max(1e-9, self.start_balance_usd)) * 100.0, 2)
        if eq > float(st["peak_equity_usd"]):
            st["peak_equity_usd"] = round(eq, 4)
            st["peak_equity_ts_ms"] = ts_ms
        if eq < float(st["min_equity_usd"]):
            st["min_equity_usd"] = round(eq, 4)
            st["min_equity_ts_ms"] = ts_ms
        peak = float(st["peak_equity_usd"])
        if peak > 0.0:
            dd_usd = max(0.0, peak - eq)
            dd_pct = (dd_usd / peak) * 100.0
            if dd_pct > float(st["max_drawdown_pct"]):
                st["max_drawdown_pct"] = round(dd_pct, 2)
            if dd_usd > float(st["max_drawdown_usd"]):
                st["max_drawdown_usd"] = round(dd_usd, 4)
        st["updated_ts_ms"] = ts_ms

    def read_ledger_equity_points(self) -> List[Tuple[int, float]]:
        """Читает исторические точки (exit_ts_ms, equity_after_usd) из CSV-леджера для построения графика."""
        if not self.ledger_path.exists():
            return []
        points: List[Tuple[int, float]] = []
        try:
            with self.ledger_path.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.reader(fh)
                header = next(reader, None)
                if not header:
                    return []
                hdr_low = [h.strip().lower() for h in header]
                if "exit_utc" not in hdr_low or "equity_after_usd" not in hdr_low:
                    return []
                exit_idx = hdr_low.index("exit_utc")
                eq_idx = hdr_low.index("equity_after_usd")
                for row in reader:
                    if len(row) <= max(exit_idx, eq_idx):
                        continue
                    try:
                        dt = datetime.strptime(row[exit_idx].strip(), "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
                        eq_val = float(row[eq_idx].strip())
                        points.append((int(dt.timestamp() * 1000), round(eq_val, 4)))
                    except (ValueError, TypeError):
                        continue
        except Exception:
            return []
        points.sort(key=lambda x: x[0])
        return points

    _LEDGER_HEADER = [
        "entry_utc", "exit_utc", "symbol", "side", "qty", "entry_price", "exit_price",
        "move_pct", "mfe_pct", "mae_pct", "hold_sec", "gross_pnl_usd", "fees_usd", "net_pnl_usd",
        "exit_reason", "source_feed", "source_event_id", "hot_path_ms", "equity_after_usd", "headline",
    ]

    def _migrate_legacy_ledger_if_needed(self) -> None:
        if not self.ledger_path.exists():
            return
        with self.ledger_path.open("r", encoding="utf-8", newline="") as fh:
            rows = list(csv.reader(fh))
        if not rows or rows[0] == self._LEDGER_HEADER:
            return
        migrated: Optional[List[List[str]]] = None
        if len(rows[0]) == 18 and rows[0][0] == "entry_utc":
            migrated = [self._LEDGER_HEADER]
            for r in rows[1:]:
                if len(r) == 18:
                    migrated.append([*r[:8], "", "", *r[8:]])
        elif len(rows[0]) == 15 and rows[0][0] == "exit_utc":
            migrated = [self._LEDGER_HEADER]
            for r in rows[1:]:
                if len(r) == 15:
                    migrated.append(["", *r[:7], "", "", *r[7:14], "", r[14], ""])
        if migrated is not None:
            with self.ledger_path.open("w", encoding="utf-8", newline="") as fh:
                csv.writer(fh).writerows(migrated)

    def _append_ledger_row(self, trade: ClosedTrade, move_pct: float, hold_sec: float, eq_after: float) -> None:
        self._migrate_legacy_ledger_if_needed()
        write_header = not self.ledger_path.exists()
        with self.ledger_path.open("a", encoding="utf-8", newline="") as fh:
            w = csv.writer(fh)
            if write_header:
                w.writerow(self._LEDGER_HEADER)
            entry_iso = datetime.fromtimestamp(trade.entry_ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            exit_iso = datetime.fromtimestamp(trade.exit_ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            hot_s = f"{trade.hot_path_latency_ms:.1f}" if trade.hot_path_latency_ms is not None else ""
            mfe_s = f"{trade.mfe_pct:+.2f}" if trade.mfe_pct is not None else ""
            mae_s = f"{trade.mae_pct:+.2f}" if trade.mae_pct is not None else ""
            head_s = " ".join((trade.source_title or "").split())[:240]
            w.writerow(
                [
                    entry_iso, exit_iso, trade.symbol, trade.side, f"{trade.qty:.6g}",
                    f"{trade.entry_price:.6g}", f"{trade.exit_price:.6g}",
                    f"{move_pct:+.2f}", mfe_s, mae_s, f"{hold_sec:.1f}",
                    f"{trade.gross_pnl_usd:+.4f}", f"{trade.fees_usd:.4f}", f"{trade.net_pnl_usd:+.4f}",
                    trade.exit_reason, trade.source_feed or "", trade.source_event_id or "",
                    hot_s, f"{eq_after:.2f}", head_s,
                ]
            )

    def flush(self) -> None:
        atomic_write_json(self.json_path, self.state)
        st = self.state
        peak_real = float(st.get("peak_realized_equity_usd", st["start_balance_usd"]))
        peak_roi = ((float(st["peak_equity_usd"]) - float(st["start_balance_usd"])) / max(1e-9, float(st["start_balance_usd"]))) * 100.0
        lines = [
            f"=== NewsImpulse Analytics [{st['mode']}] {st['strategy_id']} ===",
            f"Start: ${st['start_balance_usd']:,.2f} | Equity: ${st['current_equity_usd']:,.2f} | Net PnL: ${st['net_pnl_usd']:+,.2f} ({st['roi_pct']:+.2f}%)",
            f"Realized: ${st['realized_pnl_usd']:+,.2f} | Float: ${st['unrealized_pnl_usd']:+,.2f}",
            f"ATH | PeakEq: ${st['peak_equity_usd']:,.2f} ({peak_roi:+.2f}%) | ClosedPeakEq: ${peak_real:,.2f} | MinEq: ${st['min_equity_usd']:,.2f}",
            f"MaxDD: {st['max_drawdown_pct']:.2f}% (${st['max_drawdown_usd']:,.2f})",
            f"Trades: {st['trades_total']} | WR: {st['winrate_pct']:.1f}% | PF: {st['profit_factor']:.2f} | Fees: -${abs(st['total_fees_usd']):,.2f}",
            f"Hold (sec): min={st['hold_min_sec']} avg={st['hold_avg_sec']} max={st['hold_max_sec']}",
            f"Exit reasons: {st['exit_reasons']}",
            f"Per feed: {st['per_feed']}",
        ]
        self.report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
