# Path: NewsBot/EXECUTION/binance_broker.py
# Role: Боевой HEDGE-брокер Binance Futures (WS API + прогретый Async REST, параллельный HEDGE-переворот)

from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

from API.BINANCE.rest_client import BinanceFuturesConfig, BinanceFuturesRestClient
from API.BINANCE.ws_order_client import BinanceFuturesWsOrderClient
from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.models import (
    BookTickerTick,
    ClosedTrade,
    ExitReasonType,
    OpenPosition,
    OrderPlan,
    SideType,
)
from NewsBot.CORE.spec_manager import SpecManager, format_decimal_str
from NewsBot.EXECUTION.base_broker import ExecutionBroker
from NewsBot.EXECUTION.broker_sync import BinanceBrokerSyncHelper
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore


class BinanceFuturesProdBroker(ExecutionBroker):
    """
    Боевой HEDGE-брокер NewsBot:
    - вход и выход через Binance Futures WS API (order.place) с мгновенным failover на прогретый async REST;
    - параллельный HEDGE-переворот (asyncio.gather close_old_side || open_new_side в одну миллисекунду);
    - сопровождение позиции через ImpulseExitManager и делегирование сверки в BinanceBrokerSyncHelper.
    """

    def __init__(
        self,
        cfg: BinanceFuturesConfig,
        spec_manager: SpecManager,
        rest_client: BinanceFuturesRestClient,
        exit_manager: ImpulseExitManager,
        start_balance_usd: float,
        slot_id: str = "default",
        ws_order_client: Optional[BinanceFuturesWsOrderClient] = None,
        stop_calc: Optional[Any] = None,
        volume_provider: Optional[Callable[[str, float, int], float]] = None,
        runtime_store: Optional[NewsRuntimeStateStore] = None,
        analytics: Optional[Any] = None,
        on_trade_event: Optional[Callable[[str], None]] = None,
        on_position_sync: Optional[Callable[[str, Optional[OpenPosition], str], None]] = None,
    ):
        self.logger = UnifiedLogger(f"BinanceProdBroker[{slot_id}]")
        self.cfg = cfg
        self.spec_manager = spec_manager
        self.rest = rest_client
        self.ws_orders = ws_order_client
        self.exit_manager = exit_manager
        self.stop_calc = stop_calc
        self.volume_provider = volume_provider
        self.slot_id = str(slot_id)
        self.runtime_store = runtime_store
        self.analytics = analytics
        self.on_trade_event = on_trade_event
        self.on_position_sync = on_position_sync

        self.start_balance_usd: float = float(start_balance_usd)
        self.realized_balance_usd: float = float(start_balance_usd)
        self.positions: Dict[str, OpenPosition] = {}
        self.last_prices: Dict[str, float] = {}
        self.last_books: Dict[str, BookTickerTick] = {}
        self._tracked_symbols: List[str] = []
        self._sync_helper = BinanceBrokerSyncHelper(self)

    def on_book_ticker(self, tick: BookTickerTick) -> None:
        sym = tick.symbol.upper().strip()
        self.last_books[sym] = tick
        if tick.mid_price > 0.0:
            self.last_prices[sym] = tick.mid_price

    def on_price_tick(self, symbol: str, price: float, event_time_ms: Optional[int] = None) -> None:
        if price > 0.0:
            self.last_prices[symbol.upper().strip()] = float(price)

    def _current_exit_price(self, sym: str, side: SideType, fallback: float) -> float:
        book = self.last_books.get(sym)
        if book is not None:
            return book.bid_price if side == "LONG" else book.ask_price
        return self.last_prices.get(sym, fallback)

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
            px = self._current_exit_price(sym, pos.side, pos.entry_price)
            if px <= 0.0:
                continue
            cur_vol = self.volume_provider(sym, vol_win, ts_ms) if self.volume_provider is not None else None
            updated_pos, reason = self.exit_manager.evaluate(pos, px, ts_ms, current_volume_usd=cur_vol)
            if updated_pos is not pos:
                self.positions[sym] = updated_pos
                self._persist_symbol(sym)
            if reason is not None:
                trade = self._close_market_internal(sym, reason=reason, now_ms=ts_ms)
                if trade is not None:
                    closed.append(trade)
        return closed

    def restore_and_sync(self, symbols: Sequence[str]) -> int:
        return self._sync_helper.restore_and_sync(symbols)

    def on_account_position_update(
        self,
        symbol: str,
        side: SideType,
        pos_amt: float,
        entry_price: float,
        notify_telegram: bool = True,
    ) -> str:
        return self._sync_helper.on_account_position_update(symbol, side, pos_amt, entry_price, notify_telegram)

    def reconcile_live_positions(
        self, symbols: Sequence[str], notify_telegram: bool = True
    ) -> Dict[str, List[str]]:
        return self._sync_helper.reconcile_live_positions(symbols, notify_telegram)

    def _persist_symbol(self, symbol: str) -> None:
        if self.runtime_store is not None:
            self.runtime_store.save_symbol_position(self.slot_id, symbol, self.positions.get(symbol))
            self.runtime_store.save_slot_meta(self.slot_id, self.start_balance_usd, self.realized_balance_usd)

    def _persist_all(self, symbols: Sequence[str]) -> None:
        if self.runtime_store is not None:
            self.runtime_store.sync_slot(
                slot_id=self.slot_id,
                symbols=symbols,
                positions=self.positions,
                start_balance_usd=self.start_balance_usd,
                realized_balance_usd=self.realized_balance_usd,
            )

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

    def _calc_unrealized(self) -> float:
        unr = 0.0
        for sym, pos in self.positions.items():
            px = self._current_exit_price(sym, pos.side, pos.entry_price)
            unr += ((px - pos.entry_price) * pos.qty) if pos.side == "LONG" else ((pos.entry_price - px) * pos.qty)
        return unr

    def get_equity_usd(self) -> float:
        return max(0.0, self.realized_balance_usd + self._calc_unrealized())

    def _record_closed_leg(
        self,
        pos: OpenPosition,
        exit_px: float,
        ts_ms: int,
        reason: ExitReasonType,
        remove_from_map: bool = True,
    ) -> ClosedTrade:
        sym = pos.symbol.upper()
        if remove_from_map and self.positions.get(sym) is pos:
            del self.positions[sym]
        gross = ((exit_px - pos.entry_price) * pos.qty) if pos.side == "LONG" else ((pos.entry_price - exit_px) * pos.qty)
        exit_fee = (exit_px * pos.qty) * self.cfg.taker_fee_rate
        self.realized_balance_usd += gross - exit_fee
        net = gross - pos.entry_fee_usd - exit_fee
        if remove_from_map:
            self._persist_symbol(sym)

        peak_px = max(pos.peak_price, exit_px) if pos.side == "LONG" else min(pos.peak_price, exit_px)
        worst_base = pos.worst_price if pos.worst_price is not None else pos.entry_price
        worst_px = min(worst_base, exit_px) if pos.side == "LONG" else max(worst_base, exit_px)
        ep = max(1e-12, pos.entry_price)
        mfe_pct = (((peak_px - ep) / ep) * 100.0) if pos.side == "LONG" else (((ep - peak_px) / ep) * 100.0)
        mae_pct = (((worst_px - ep) / ep) * 100.0) if pos.side == "LONG" else (((ep - worst_px) / ep) * 100.0)

        trade = ClosedTrade(
            symbol=sym,
            side=pos.side,
            qty=pos.qty,
            entry_price=pos.entry_price,
            exit_price=exit_px,
            entry_ts_ms=pos.entry_ts_ms,
            exit_ts_ms=ts_ms,
            stop_loss=pos.stop_loss,
            take_profit=pos.take_profit,
            gross_pnl_usd=gross,
            fees_usd=pos.entry_fee_usd + exit_fee,
            net_pnl_usd=net,
            exit_reason=reason,
            source_event_id=pos.source_event_id,
            source_feed=pos.source_feed,
            source_title=pos.source_title,
            mfe_pct=round(mfe_pct, 3),
            mae_pct=round(mae_pct, 3),
        )
        if self.analytics is not None:
            self.analytics.record_closed_trade(trade, current_equity_usd=self.get_equity_usd())
        if self.on_trade_event is not None:
            self.on_trade_event(
                f"📤 <b>CLOSE {sym} {pos.side}</b> ({reason})\n"
                f"Вход: <code>{pos.entry_price:.6g}</code> → Выход: <code>{exit_px:.6g}</code> "
                f"(MFE <code>{mfe_pct:+.2f}%</code> / MAE <code>{mae_pct:+.2f}%</code>)\n"
                f"Net PnL: <b>${net:+.2f}</b> | Equity: <code>${self.get_equity_usd():,.2f}</code>"
            )
        return trade

    def _record_opened_leg(self, plan: OrderPlan, fill_qty: float, fill_px: float) -> OpenPosition:
        sym = plan.symbol.upper()
        entry_fee = (fill_qty * fill_px) * self.cfg.taker_fee_rate
        self.realized_balance_usd -= entry_fee
        deadline_ms = (
            plan.signal_ts_ms + int(plan.max_hold_sec * 1000.0) if plan.max_hold_sec is not None else None
        )
        pos = OpenPosition(
            symbol=sym,
            side=plan.side,
            qty=fill_qty,
            entry_price=fill_px,
            entry_ts_ms=plan.signal_ts_ms,
            stop_loss=plan.stop_loss,
            take_profit=plan.take_profit,
            peak_price=fill_px,
            trailing_active=False,
            max_hold_deadline_ms=deadline_ms,
            entry_fee_usd=entry_fee,
            source_event_id=plan.source_event_id,
            source_feed=plan.source_feed,
            peak_ts_ms=plan.signal_ts_ms,
            breakeven_locked=False,
            peak_volume_usd=0.0,
            entry_atr=plan.entry_atr,
            source_title=plan.source_title,
            worst_price=fill_px,
        )
        self.positions[sym] = pos
        self._persist_symbol(sym)
        if self.analytics is not None:
            self.analytics.update_open_positions(self.positions, self.last_prices, self.get_equity_usd())
            self.analytics.flush()
        if self.on_trade_event is not None:
            head_line = f"\n📰 <code>{plan.source_title[:120]}</code>" if plan.source_title else ""
            self.on_trade_event(
                f"📥 <b>OPEN {sym} {plan.side}</b> ({plan.order_type})\n"
                f"Feed: <code>{plan.source_feed}</code> | Hot: <code>{plan.hot_path_latency_ms:.1f}ms</code>\n"
                f"Qty: <code>{fill_qty}</code> @ <code>{fill_px:.6g}</code> (SL: <code>{plan.stop_loss}</code>){head_line}"
            )
        return pos

    async def _send_live_order_async(
        self,
        symbol: str,
        order_side: str,
        position_side: SideType,
        order_type: str,
        qty_str: str,
        limit_price_str: Optional[str] = None,
    ) -> Dict[str, Any]:
        if self.cfg.use_ws_order_api and self.ws_orders is not None and self.ws_orders.is_connected:
            try:
                return await self.ws_orders.place_hedge_order(
                    symbol=symbol,
                    side=order_side,
                    position_side=position_side,
                    order_type=order_type,  # type: ignore[arg-type]
                    qty_str=qty_str,
                    limit_price_str=limit_price_str,
                )
            except Exception as exc:
                self.logger.warning(f"[WS_FAPI -> REST FALLBACK] {symbol} {position_side}: {exc}")

        if hasattr(self.rest, "place_hedge_order_async"):
            return await self.rest.place_hedge_order_async(
                symbol=symbol,
                side=order_side,
                position_side=position_side,
                order_type=order_type,  # type: ignore[arg-type]
                qty_str=qty_str,
                limit_price_str=limit_price_str,
            )
        return await asyncio.to_thread(
            self.rest.place_hedge_order,
            symbol,
            order_side,
            position_side,
            order_type,  # type: ignore[arg-type]
            qty_str,
            limit_price_str,
        )

    def submit_close_market(self, symbol: str, reason: ExitReasonType = "MANUAL_CLOSE") -> bool:
        return self._close_market_internal(symbol, reason=reason, now_ms=None) is not None

    def _close_market_internal(
        self,
        symbol: str,
        reason: ExitReasonType,
        now_ms: Optional[int],
    ) -> Optional[ClosedTrade]:
        sym = symbol.upper()
        pos = self.positions.get(sym)
        if pos is None:
            return None
        close_side = "SELL" if pos.side == "LONG" else "BUY"
        ts_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
        ref_px = self._current_exit_price(sym, pos.side, pos.entry_price)

        try:
            resp = self.rest.place_hedge_market_order(sym, close_side, pos.side, pos.qty)
        except Exception as exc:
            err_txt = str(exc)
            if "-2022" in err_txt or "ReduceOnly Order is rejected" in err_txt:
                return self._sync_helper.finalize_external_manual_close(sym, pos, now_ms=ts_ms, notify_telegram=True)
            raise
        exit_px = float(resp.get("avgPrice") or ref_px) or ref_px
        self.logger.info(
            f"[LIVE HEDGE CLOSE] {sym} {close_side} posSide={pos.side} qty={pos.qty} avg={exit_px} reason={reason}"
        )
        return self._record_closed_leg(pos, exit_px, ts_ms, reason, remove_from_map=True)

    async def submit_close_market_async(self, symbol: str, reason: ExitReasonType = "MANUAL_CLOSE") -> bool:
        sym = symbol.upper()
        pos = self.positions.get(sym)
        if pos is None:
            return False
        close_side = "SELL" if pos.side == "LONG" else "BUY"
        ts_ms = int(time.time() * 1000)
        ref_px = self._current_exit_price(sym, pos.side, pos.entry_price)
        try:
            resp = await self._send_live_order_async(
                sym, close_side, pos.side, "MARKET", format_decimal_str(abs(pos.qty)), None
            )
        except Exception as exc:
            err_txt = str(exc)
            if "-2022" in err_txt or "ReduceOnly Order is rejected" in err_txt:
                self._sync_helper.finalize_external_manual_close(sym, pos, now_ms=ts_ms, notify_telegram=True)
                return True
            raise
        exit_px = float(resp.get("avgPrice") or ref_px) or ref_px
        self.logger.info(
            f"[LIVE HEDGE CLOSE] {sym} {close_side} posSide={pos.side} qty={pos.qty} avg={exit_px} reason={reason}"
        )
        self._record_closed_leg(pos, exit_px, ts_ms, reason, remove_from_map=True)
        return True

    async def submit_entry_order(self, plan: OrderPlan) -> bool:
        sym = plan.symbol.upper()
        if sym in self.positions:
            return False
        order_side = "BUY" if plan.side == "LONG" else "SELL"
        resp = await self._send_live_order_async(
            sym, order_side, plan.side, plan.order_type, plan.qty_str, plan.limit_price_str
        )
        fill_qty = float(resp.get("executedQty") or 0.0)
        if fill_qty <= 0.0:
            self.logger.warning(f"[LIVE IOC EXPIRED] {sym} {plan.side} executedQty=0 (status={resp.get('status')})")
            return False
        fill_px = float(resp.get("avgPrice") or plan.entry_ref_price) or plan.entry_ref_price
        self.logger.info(
            f"[LIVE OPEN] {sym} {order_side} {plan.order_type} posSide={plan.side} "
            f"qty={fill_qty} avg={fill_px} sl={plan.stop_loss} hot_ms={plan.hot_path_latency_ms:.2f}"
        )
        self._record_opened_leg(plan, fill_qty, fill_px)
        return True

    async def submit_parallel_hedge_flip(
        self,
        close_symbol: str,
        close_side: SideType,
        open_plan: OrderPlan,
        close_reason: ExitReasonType = "OPPOSITE_NEWS",
    ) -> Tuple[bool, bool]:
        """Параллельный HEDGE-переворот: отправляет close старой стороны и open новой стороны в одном asyncio.gather."""
        sym = close_symbol.upper()
        old_pos = self.positions.get(sym)
        if old_pos is None or old_pos.side != close_side:
            opened = await self.submit_entry_order(open_plan)
            return False, opened

        close_order_side = "SELL" if old_pos.side == "LONG" else "BUY"
        open_order_side = "BUY" if open_plan.side == "LONG" else "SELL"
        ts_ms = int(time.time() * 1000)
        ref_close_px = self._current_exit_price(sym, old_pos.side, old_pos.entry_price)

        close_coro = self._send_live_order_async(
            sym, close_order_side, old_pos.side, "MARKET", format_decimal_str(abs(old_pos.qty)), None
        )
        open_coro = self._send_live_order_async(
            sym, open_order_side, open_plan.side, open_plan.order_type, open_plan.qty_str, open_plan.limit_price_str
        )
        close_res, open_res = await asyncio.gather(close_coro, open_coro, return_exceptions=True)

        close_ok = False
        close_px = ref_close_px
        if isinstance(close_res, Exception):
            err_txt = str(close_res)
            if "-2022" in err_txt or "ReduceOnly Order is rejected" in err_txt:
                close_ok = True
            else:
                self.logger.error(f"[HEDGE_FLIP] Close leg failed for {sym} {old_pos.side}: {close_res}")
        elif isinstance(close_res, dict):
            close_ok = True
            close_px = float(close_res.get("avgPrice") or ref_close_px) or ref_close_px

        open_ok = False
        fill_qty = 0.0
        fill_px = open_plan.entry_ref_price
        if isinstance(open_res, Exception):
            self.logger.error(f"[HEDGE_FLIP] Open leg failed for {sym} {open_plan.side}: {open_res}")
        elif isinstance(open_res, dict):
            fill_qty = float(open_res.get("executedQty") or 0.0)
            if fill_qty > 0.0:
                open_ok = True
                fill_px = float(open_res.get("avgPrice") or open_plan.entry_ref_price) or open_plan.entry_ref_price
            else:
                self.logger.warning(f"[HEDGE_FLIP] Open IOC expired {sym} {open_plan.side}: status={open_res.get('status')}")

        # Редкий частичный сбой (новая открылась, старая не закрылась) -> немедленный ретрай закрытия старой ноги
        if open_ok and not close_ok:
            self.logger.critical(f"[HEDGE_FLIP_PARTIAL] {sym}: open {open_plan.side} OK, close {old_pos.side} FAILED -> retrying close!")
            try:
                retry_resp = await self._send_live_order_async(
                    sym, close_order_side, old_pos.side, "MARKET", format_decimal_str(abs(old_pos.qty)), None
                )
                close_ok = True
                close_px = float(retry_resp.get("avgPrice") or ref_close_px) or ref_close_px
            except Exception as retry_exc:
                self.logger.critical(f"[HEDGE_FLIP_PARTIAL] {sym} retry close failed: {retry_exc}")

        if close_ok:
            self._record_closed_leg(old_pos, close_px, ts_ms, close_reason, remove_from_map=(not open_ok))
        if open_ok:
            self._record_opened_leg(open_plan, fill_qty, fill_px)
            self.logger.info(
                f"[LIVE HEDGE FLIP] {sym} {old_pos.side} -> {open_plan.side} "
                f"close_ok={close_ok} open_ok={open_ok} qty={fill_qty} avg={fill_px}"
            )
        return close_ok, open_ok
