# Path: NewsPaper/CORE/paper_broker.py
# Role: Бумажный брокер NewsPaper (исполнение по живому @bookTicker + slippage + IOC cap + параллельный HEDGE-переворот)

from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.models import (
    BookTickerTick,
    ClosedTrade,
    ExitReasonType,
    OpenPosition,
    OrderPlan,
    SideType,
)
from NewsBot.EXECUTION.base_broker import ExecutionBroker
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore


class PaperExecutionBroker(ExecutionBroker):
    """
    Реалистичный бумажный брокер для новостного скальпинга:
    - LONG входит по best_ask * (1 + slippage_rate), SHORT по best_bid * (1 - slippage_rate);
    - для LIMIT_IOC проверяет price_cap: если расчётный fill хуже limit_price -> ордер реалистично отклоняется;
    - поддерживает параллельный HEDGE-переворот (asyncio.gather close || open) наравне с боевым брокером.
    """

    def __init__(
        self,
        start_balance_usd: float,
        taker_fee_rate: float,
        slippage_rate: float,
        slot_id: str,
        exit_manager: ImpulseExitManager,
        runtime_store: NewsRuntimeStateStore,
        volume_provider: Optional[Callable[[str, float, int], float]] = None,
        analytics: Optional[Any] = None,
        on_trade_event: Optional[Callable[[str], None]] = None,
    ):
        self.logger = UnifiedLogger(f"NewsPaperBroker[{slot_id}]")
        self.start_balance_usd: float = float(start_balance_usd)
        self.taker_fee_rate: float = float(taker_fee_rate)
        self.slippage_rate: float = float(slippage_rate)
        self.slot_id: str = str(slot_id)
        self.exit_manager = exit_manager
        self.runtime_store = runtime_store
        self.volume_provider = volume_provider
        self.analytics = analytics
        self.on_trade_event = on_trade_event

        self.balance_usd: float = float(start_balance_usd)
        self.positions: Dict[str, OpenPosition] = {}
        self.last_prices: Dict[str, float] = {}
        self.last_books: Dict[str, BookTickerTick] = {}
        self._tracked_symbols: List[str] = []

    def on_book_ticker(self, tick: BookTickerTick) -> None:
        sym = tick.symbol.upper().strip()
        self.last_books[sym] = tick
        if tick.mid_price > 0.0:
            self.last_prices[sym] = tick.mid_price

    def on_price_tick(self, symbol: str, price: float, event_time_ms: Optional[int] = None) -> None:
        if price > 0.0:
            self.last_prices[symbol.upper().strip()] = float(price)

    def restore_and_sync(self, symbols: Sequence[str]) -> int:
        wanted = [s.upper().strip() for s in symbols]
        self._tracked_symbols = list(wanted)
        meta = self.runtime_store.load_slot_meta(self.slot_id, self.start_balance_usd)
        self.balance_usd = float(meta["realized_balance_usd"])
        self.positions = self.runtime_store.load_slot_positions(self.slot_id, wanted)
        self.runtime_store.sync_slot(
            slot_id=self.slot_id,
            symbols=wanted,
            positions=self.positions,
            start_balance_usd=self.start_balance_usd,
            realized_balance_usd=self.balance_usd,
        )
        self.logger.info(f"[PAPER] Runtime restored: balance=${self.balance_usd:.2f}, open={len(self.positions)}")
        return len(self.positions)

    def _persist_symbol(self, symbol: str) -> None:
        self.runtime_store.save_symbol_position(self.slot_id, symbol, self.positions.get(symbol))
        self.runtime_store.save_slot_meta(self.slot_id, self.start_balance_usd, self.balance_usd)

    def _exit_quote(self, sym: str, side: SideType, fallback: float) -> float:
        book = self.last_books.get(sym)
        if book is not None:
            return book.bid_price if side == "LONG" else book.ask_price
        return self.last_prices.get(sym, fallback)

    def _compute_entry_fill(self, plan: OrderPlan) -> Optional[float]:
        sym_u = plan.symbol.upper()
        book = self.last_books.get(sym_u)
        if book is not None:
            raw_px = book.ask_price if plan.side == "LONG" else book.bid_price
        else:
            raw_px = self.last_prices.get(sym_u, plan.entry_ref_price)
        fill_px = raw_px * (1.0 + self.slippage_rate) if plan.side == "LONG" else raw_px * (1.0 - self.slippage_rate)
        if plan.order_type == "LIMIT_IOC" and plan.limit_price is not None:
            if (plan.side == "LONG" and fill_px > plan.limit_price) or (
                plan.side == "SHORT" and fill_px < plan.limit_price
            ):
                self.logger.warning(
                    f"[PAPER IOC REJECT] {sym_u} {plan.side} fill={fill_px:.6f} exceeds cap={plan.limit_price:.6f}"
                )
                return None
        return fill_px

    def check_virtual_triggers(
        self,
        now_ms: Optional[int] = None,
        skip_symbols: Optional[Set[str]] = None,
    ) -> List[ClosedTrade]:
        ts_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
        vol_win = self.exit_manager.cfg.impulse_exhaustion.volume_window_sec
        closed: List[ClosedTrade] = []
        for sym, pos in list(self.positions.items()):
            if skip_symbols and sym in skip_symbols:
                continue
            raw_px = self._exit_quote(sym, pos.side, pos.entry_price)
            if raw_px <= 0.0:
                continue
            cur_vol = self.volume_provider(sym, vol_win, ts_ms) if self.volume_provider is not None else None
            updated_pos, reason = self.exit_manager.evaluate(pos, raw_px, ts_ms, current_volume_usd=cur_vol)
            if updated_pos is not pos:
                self.positions[sym] = updated_pos
                self._persist_symbol(sym)
            if reason is not None:
                exec_px = (
                    raw_px * (1.0 - self.slippage_rate)
                    if updated_pos.side == "LONG"
                    else raw_px * (1.0 + self.slippage_rate)
                )
                closed.append(self._close_internal(sym, updated_pos, exec_px, ts_ms, reason))
        return closed

    def has_open_position(self, symbol: str) -> bool:
        return symbol.upper() in self.positions

    def get_open_position(self, symbol: str) -> Optional[OpenPosition]:
        return self.positions.get(symbol.upper())

    def get_open_position_side(self, symbol: str) -> Optional[SideType]:
        pos = self.positions.get(symbol.upper())
        return pos.side if pos is not None else None

    def open_positions_count(self) -> int:
        return len(self.positions)

    def get_all_open_positions(self) -> Dict[str, OpenPosition]:
        return dict(self.positions)

    def get_equity_usd(self) -> float:
        unr = 0.0
        for sym, pos in self.positions.items():
            px = self._exit_quote(sym, pos.side, pos.entry_price)
            unr += ((px - pos.entry_price) * pos.qty) if pos.side == "LONG" else ((pos.entry_price - px) * pos.qty)
        return max(0.0, self.balance_usd + unr)

    def submit_close_market(self, symbol: str, reason: ExitReasonType = "MANUAL_CLOSE") -> bool:
        sym_u = symbol.upper()
        pos = self.positions.get(sym_u)
        if pos is None:
            return False
        raw_px = self._exit_quote(sym_u, pos.side, pos.entry_price)
        exec_px = raw_px * (1.0 - self.slippage_rate) if pos.side == "LONG" else raw_px * (1.0 + self.slippage_rate)
        self._close_internal(sym_u, pos, exec_px, int(time.time() * 1000), reason)
        return True

    async def submit_close_market_async(self, symbol: str, reason: ExitReasonType = "MANUAL_CLOSE") -> bool:
        return self.submit_close_market(symbol, reason=reason)

    def _open_leg_commit(self, plan: OrderPlan, fill_px: float) -> OpenPosition:
        sym_u = plan.symbol.upper()
        notional = plan.qty * fill_px
        fee = notional * self.taker_fee_rate
        self.balance_usd -= fee
        deadline_ms = (
            plan.signal_ts_ms + int(plan.max_hold_sec * 1000.0) if plan.max_hold_sec is not None else None
        )
        pos = OpenPosition(
            symbol=sym_u,
            side=plan.side,
            qty=plan.qty,
            entry_price=fill_px,
            entry_ts_ms=plan.signal_ts_ms,
            stop_loss=plan.stop_loss,
            take_profit=plan.take_profit,
            peak_price=fill_px,
            trailing_active=False,
            max_hold_deadline_ms=deadline_ms,
            entry_fee_usd=fee,
            source_event_id=plan.source_event_id,
            source_feed=plan.source_feed,
            peak_ts_ms=plan.signal_ts_ms,
            breakeven_locked=False,
            peak_volume_usd=0.0,
            entry_atr=plan.entry_atr,
            source_title=plan.source_title,
            worst_price=fill_px,
        )
        self.positions[sym_u] = pos
        self._persist_symbol(sym_u)
        if self.analytics is not None:
            self.analytics.update_open_positions(self.positions, self.last_prices, self.get_equity_usd())
            self.analytics.flush()
        if self.on_trade_event is not None:
            head_line = f"\n📰 <code>{plan.source_title[:120]}</code>" if plan.source_title else ""
            self.on_trade_event(
                f"📥 <b>[PAPER] OPEN {sym_u} {plan.side}</b> ({plan.order_type})\n"
                f"Feed: <code>{plan.source_feed}</code> | Hot: <code>{plan.hot_path_latency_ms:.1f}ms</code>\n"
                f"Qty: <code>{plan.qty}</code> @ <code>{fill_px:.6g}</code> (SL: <code>{plan.stop_loss}</code>){head_line}"
            )
        t_log = f' title="{plan.source_title[:120]}"' if plan.source_title else ""
        self.logger.info(
            f"[PAPER OPEN] {sym_u} {plan.side} feed={plan.source_feed} qty={plan.qty} "
            f"fill={fill_px:.6f} sl={plan.stop_loss} hot={plan.hot_path_latency_ms:.1f}ms{t_log}"
        )
        return pos

    async def submit_entry_order(self, plan: OrderPlan) -> bool:
        sym_u = plan.symbol.upper()
        if sym_u in self.positions or self.get_equity_usd() <= 0.0:
            return False
        fill_px = self._compute_entry_fill(plan)
        if fill_px is None:
            return False
        self._open_leg_commit(plan, fill_px)
        return True

    async def submit_parallel_hedge_flip(
        self,
        close_symbol: str,
        close_side: SideType,
        open_plan: OrderPlan,
        close_reason: ExitReasonType = "OPPOSITE_NEWS",
    ) -> Tuple[bool, bool]:
        """Параллельный бумажный HEDGE-переворот (зеркало боевого asyncio.gather close || open)."""
        sym_u = close_symbol.upper()
        old_pos = self.positions.get(sym_u)
        if old_pos is None or old_pos.side != close_side:
            opened = await self.submit_entry_order(open_plan)
            return False, opened

        async def _eval_close() -> float:
            raw_px = self._exit_quote(sym_u, old_pos.side, old_pos.entry_price)
            return raw_px * (1.0 - self.slippage_rate) if old_pos.side == "LONG" else raw_px * (1.0 + self.slippage_rate)

        async def _eval_open() -> Optional[float]:
            if self.get_equity_usd() <= 0.0:
                return None
            return self._compute_entry_fill(open_plan)

        close_px, open_fill_px = await asyncio.gather(_eval_close(), _eval_open())
        ts_ms = int(time.time() * 1000)

        self._close_internal(sym_u, old_pos, close_px, ts_ms, close_reason, remove_from_map=(open_fill_px is None))
        if open_fill_px is None:
            return True, False

        self._open_leg_commit(open_plan, open_fill_px)
        self.logger.info(
            f"[PAPER HEDGE FLIP] {sym_u} {old_pos.side} -> {open_plan.side} "
            f"close_px={close_px:.6f} open_px={open_fill_px:.6f}"
        )
        return True, True

    def _close_internal(
        self,
        symbol: str,
        pos: OpenPosition,
        exit_px: float,
        exit_ts_ms: int,
        reason: ExitReasonType,
        remove_from_map: bool = True,
    ) -> ClosedTrade:
        if remove_from_map and self.positions.get(symbol) is pos:
            del self.positions[symbol]
        gross = ((exit_px - pos.entry_price) * pos.qty) if pos.side == "LONG" else ((pos.entry_price - exit_px) * pos.qty)
        exit_fee = (exit_px * pos.qty) * self.taker_fee_rate
        self.balance_usd += gross - exit_fee
        total_fees = pos.entry_fee_usd + exit_fee
        net_pnl = gross - total_fees
        if remove_from_map:
            self._persist_symbol(symbol)

        peak_px = max(pos.peak_price, exit_px) if pos.side == "LONG" else min(pos.peak_price, exit_px)
        worst_base = pos.worst_price if pos.worst_price is not None else pos.entry_price
        worst_px = min(worst_base, exit_px) if pos.side == "LONG" else max(worst_base, exit_px)
        ep = max(1e-12, pos.entry_price)
        mfe_pct = (((peak_px - ep) / ep) * 100.0) if pos.side == "LONG" else (((ep - peak_px) / ep) * 100.0)
        mae_pct = (((worst_px - ep) / ep) * 100.0) if pos.side == "LONG" else (((ep - worst_px) / ep) * 100.0)
        hold_sec = max(0.0, (exit_ts_ms - pos.entry_ts_ms) / 1000.0)

        trade = ClosedTrade(
            symbol=symbol,
            side=pos.side,
            qty=pos.qty,
            entry_price=pos.entry_price,
            exit_price=exit_px,
            entry_ts_ms=pos.entry_ts_ms,
            exit_ts_ms=exit_ts_ms,
            stop_loss=pos.stop_loss,
            take_profit=pos.take_profit,
            gross_pnl_usd=gross,
            fees_usd=total_fees,
            net_pnl_usd=net_pnl,
            exit_reason=reason,
            source_event_id=pos.source_event_id,
            source_feed=pos.source_feed,
            source_title=pos.source_title,
            mfe_pct=round(mfe_pct, 3),
            mae_pct=round(mae_pct, 3),
        )
        if self.analytics is not None:
            self.analytics.record_closed_trade(trade, self.get_equity_usd())
        if self.on_trade_event is not None:
            self.on_trade_event(
                f"📤 <b>[PAPER] CLOSE {symbol} {pos.side}</b> ({reason})\n"
                f"Вход: <code>{pos.entry_price:.6g}</code> → Выход: <code>{exit_px:.6g}</code> "
                f"(MFE <code>{mfe_pct:+.2f}%</code> / MAE <code>{mae_pct:+.2f}%</code>)\n"
                f"Net PnL: <b>${net_pnl:+.2f}</b> | Equity: <code>${self.get_equity_usd():,.2f}</code>"
            )
        self.logger.info(
            f"[PAPER CLOSE] {symbol} {pos.side} exit={exit_px:.6f} reason={reason} "
            f"net=${net_pnl:+.2f} mfe={mfe_pct:+.2f}% mae={mae_pct:+.2f}% hold={hold_sec:.1f}s"
        )
        return trade
