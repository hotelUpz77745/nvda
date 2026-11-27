# Path: NewsBot/EXECUTION/binance_broker.py
# Role: Боевой HEDGE-брокер Binance Futures (WS API primary + Warmed REST fallback, ImpulseExitManager)

from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Dict, List, Optional, Sequence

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
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.EXECUTION.base_broker import ExecutionBroker
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore


class BinanceFuturesProdBroker(ExecutionBroker):
    """
    Боевой HEDGE-брокер NewsBot:
    - вход по новости через Binance Futures WS API (order.place LIMIT IOC / MARKET)
      с автоматическим failover на прогретый REST при разрыве WS;
    - сопровождение позиции (SL, TP, Activation Trailing Stop, MaxHold) через ImpulseExitManager;
    - атомарное пер-символьное сохранение рантайма и сверка с биржей при старте.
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

        self.start_balance_usd: float = float(start_balance_usd)
        self.realized_balance_usd: float = float(start_balance_usd)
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

    def _current_exit_price(self, sym: str, side: SideType, fallback: float) -> float:
        book = self.last_books.get(sym)
        if book is not None:
            return book.bid_price if side == "LONG" else book.ask_price
        return self.last_prices.get(sym, fallback)

    def check_virtual_triggers(self, now_ms: Optional[int] = None) -> List[ClosedTrade]:
        ts_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
        vol_win = self.exit_manager.cfg.impulse_exhaustion.volume_window_sec
        closed: List[ClosedTrade] = []
        for sym, pos in list(self.positions.items()):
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

    def _fetch_exchange_positions_map(self, wanted: Sequence[str]) -> Dict[str, tuple[SideType, float, float]]:
        acc = self.rest.fetch_account_info()
        live_map: Dict[str, tuple[SideType, float, float]] = {}
        wanted_set = {s.upper().strip() for s in wanted}
        for row in acc.get("positions", []):
            sym = str(row.get("symbol", "")).upper()
            if sym not in wanted_set:
                continue
            amt = float(row.get("positionAmt", 0.0))
            if abs(amt) <= 0.0:
                continue
            pside_raw = str(row.get("positionSide", "")).upper()
            side: SideType = (
                "LONG"
                if (pside_raw == "LONG" or (pside_raw not in ("LONG", "SHORT") and amt > 0))
                else "SHORT"
            )
            live_map[sym] = (side, abs(amt), float(row.get("entryPrice", 0.0)))
        return live_map

    def _build_adopted_position(
        self, sym: str, live_side: SideType, live_qty: float, live_entry: float, now_ms: int
    ) -> OpenPosition:
        sl_px: Optional[float] = (
            self.stop_calc.calculate_stop_loss(sym, live_side, live_entry)
            if (self.stop_calc is not None and live_entry > 0.0)
            else None
        )
        entry_atr: Optional[float] = self.stop_calc.get_atr(sym) if self.stop_calc is not None else None
        max_hold = self.exit_manager.cfg.max_hold_sec
        deadline_ms = (now_ms + int(max_hold * 1000.0)) if max_hold is not None else None
        return OpenPosition(
            symbol=sym,
            side=live_side,
            qty=live_qty,
            entry_price=live_entry,
            entry_ts_ms=now_ms,
            stop_loss=sl_px,
            take_profit=None,
            peak_price=live_entry,
            trailing_active=False,
            max_hold_deadline_ms=deadline_ms,
            entry_fee_usd=0.0,
            peak_ts_ms=now_ms,
            breakeven_locked=False,
            peak_volume_usd=0.0,
            entry_atr=entry_atr,
        )

    def _finalize_external_manual_close(
        self, sym: str, pos: OpenPosition, now_ms: int, notify_telegram: bool = True
    ) -> ClosedTrade:
        """Синхронно очищает память, сбрасывает CFG/runtime/<slot>/<sym>.json до дефолта и фиксирует ручное закрытие."""
        exit_px = self._current_exit_price(sym, pos.side, pos.entry_price)
        self.positions.pop(sym, None)
        gross = ((exit_px - pos.entry_price) * pos.qty) if pos.side == "LONG" else ((pos.entry_price - exit_px) * pos.qty)
        exit_fee = (exit_px * pos.qty) * self.cfg.taker_fee_rate
        self.realized_balance_usd += gross - exit_fee
        net = gross - pos.entry_fee_usd - exit_fee
        # Явная очистка файла позиции до дефолтной структуры (in_position=false, все поля=null)
        self._persist_symbol(sym)

        trade = ClosedTrade(
            symbol=sym,
            side=pos.side,
            qty=pos.qty,
            entry_price=pos.entry_price,
            exit_price=exit_px,
            entry_ts_ms=pos.entry_ts_ms,
            exit_ts_ms=now_ms,
            stop_loss=pos.stop_loss,
            take_profit=pos.take_profit,
            gross_pnl_usd=gross,
            fees_usd=pos.entry_fee_usd + exit_fee,
            net_pnl_usd=net,
            exit_reason="MANUAL_EXTERNAL_CLOSE",
            source_event_id=pos.source_event_id,
            source_feed=pos.source_feed,
        )
        if self.analytics is not None:
            self.analytics.record_closed_trade(trade, current_equity_usd=self.get_equity_usd())
            self.analytics.update_open_positions(self.positions, self.last_prices, self.get_equity_usd())
            self.analytics.flush()
        self.logger.warning(
            f"[MANUAL_EXTERNAL_CLOSE] {sym} {pos.side} закрыта вручную на бирже -> стейт CFG/runtime очищен до дефолта "
            f"(est_px={exit_px:.6g}, est_net=${net:+.2f})"
        )
        if notify_telegram and self.on_trade_event is not None:
            self.on_trade_event(
                f"🖐 <b>MANUAL EXTERNAL CLOSE: {sym} {pos.side}</b>\n"
                f"Позиция закрыта вручную на бирже Binance.\n"
                f"Рантайм <code>CFG/runtime/{self.slot_id}/{sym.lower()}.json</code> очищен до дефолта.\n"
                f"Оценочный PnL: <b>${net:+.2f}</b> | Equity: <code>${self.get_equity_usd():,.2f}</code>"
            )
        return trade

    def restore_and_sync(self, symbols: Sequence[str]) -> int:
        wanted = [s.upper().strip() for s in symbols]
        self._tracked_symbols = list(wanted)

        if self.runtime_store is not None:
            meta = self.runtime_store.load_slot_meta(self.slot_id, self.start_balance_usd)
            self.realized_balance_usd = float(meta["realized_balance_usd"])
            self.positions = self.runtime_store.load_slot_positions(self.slot_id, wanted)

        live_map = self._fetch_exchange_positions_map(wanted)
        now_ms = int(time.time() * 1000)
        synced: Dict[str, OpenPosition] = {}

        # Сначала детектим позиции, которые были открыты до рестарта, но уже закрыты вручную на бирже
        for sym, cached in list(self.positions.items()):
            live = live_map.get(sym)
            if live is None or live[0] != cached.side:
                self._finalize_external_manual_close(sym, cached, now_ms=now_ms, notify_telegram=True)

        for sym in wanted:
            live = live_map.get(sym)
            if live is None:
                continue
            live_side, live_qty, live_entry = live
            cached = self.positions.get(sym)
            if cached is not None and cached.side == live_side:
                entry_px = live_entry if live_entry > 0.0 else cached.entry_price
                entry_atr = (
                    cached.entry_atr
                    if cached.entry_atr is not None
                    else (self.stop_calc.get_atr(sym) if self.stop_calc is not None else None)
                )
                synced[sym] = OpenPosition(
                    symbol=sym,
                    side=live_side,
                    qty=live_qty,
                    entry_price=entry_px,
                    entry_ts_ms=cached.entry_ts_ms,
                    stop_loss=cached.stop_loss,
                    take_profit=cached.take_profit,
                    peak_price=cached.peak_price,
                    trailing_active=cached.trailing_active,
                    max_hold_deadline_ms=cached.max_hold_deadline_ms,
                    entry_fee_usd=cached.entry_fee_usd,
                    source_event_id=cached.source_event_id,
                    source_feed=cached.source_feed,
                    peak_ts_ms=cached.peak_ts_ms,
                    breakeven_locked=cached.breakeven_locked,
                    peak_volume_usd=cached.peak_volume_usd,
                    entry_atr=entry_atr,
                )
            else:
                synced[sym] = self._build_adopted_position(sym, live_side, live_qty, live_entry, now_ms)

        self.positions = synced
        self._persist_all(wanted)
        if self.analytics is not None:
            self.analytics.update_open_positions(self.positions, self.last_prices, self.get_equity_usd())
            self.analytics.flush()
        self.logger.info(f"[RESTORE] Runtime restored & synced with exchange: {len(self.positions)} open positions")
        return len(self.positions)

    def on_account_position_update(
        self,
        symbol: str,
        side: SideType,
        pos_amt: float,
        entry_price: float,
        notify_telegram: bool = True,
    ) -> str:
        """
        Мгновенный обработчик событий Binance User Data Stream (ACCOUNT_UPDATE, из HRON_3):
        - abs(pos_amt) == 0 -> мгновенный детект ручного закрытия и сброс CFG/runtime/<slot>/<sym>.json в дефолт;
        - abs(pos_amt) > 0 и нет в памяти -> подхват ручной позиции под виртуальный 2*ATR SL и трейлинг;
        - abs(pos_amt) > 0 и изменился qty -> синхронизация qty/entry_price в памяти и на диске.
        """
        sym = symbol.upper().strip()
        qty_abs = abs(float(pos_amt))
        now_ms = int(time.time() * 1000)
        existing = self.positions.get(sym)

        if qty_abs <= 1e-12:
            if existing is not None and existing.side == side:
                self._finalize_external_manual_close(sym, existing, now_ms=now_ms, notify_telegram=notify_telegram)
                return "CLOSED_EXTERNALLY"
            return "NOOP"

        if existing is None:
            self.positions[sym] = self._build_adopted_position(sym, side, qty_abs, float(entry_price), now_ms)
            self._persist_symbol(sym)
            if self.analytics is not None:
                self.analytics.update_open_positions(self.positions, self.last_prices, self.get_equity_usd())
                self.analytics.flush()
            self.logger.info(f"[USER_STREAM] Подхвачена позиция с биржи: {sym} {side} qty={qty_abs} ep={entry_price}")
            return "ADOPTED"

        if existing.side != side:
            self._finalize_external_manual_close(sym, existing, now_ms=now_ms, notify_telegram=notify_telegram)
            self.positions[sym] = self._build_adopted_position(sym, side, qty_abs, float(entry_price), now_ms)
            self._persist_symbol(sym)
            return "FLIPPED"

        if abs(existing.qty - qty_abs) > 1e-8 or (entry_price > 0.0 and abs(existing.entry_price - entry_price) > 1e-8):
            self.positions[sym] = OpenPosition(
                symbol=existing.symbol,
                side=existing.side,
                qty=qty_abs,
                entry_price=float(entry_price) if entry_price > 0.0 else existing.entry_price,
                entry_ts_ms=existing.entry_ts_ms,
                stop_loss=existing.stop_loss,
                take_profit=existing.take_profit,
                peak_price=existing.peak_price,
                trailing_active=existing.trailing_active,
                max_hold_deadline_ms=existing.max_hold_deadline_ms,
                entry_fee_usd=existing.entry_fee_usd,
                source_event_id=existing.source_event_id,
                source_feed=existing.source_feed,
                peak_ts_ms=existing.peak_ts_ms,
                breakeven_locked=existing.breakeven_locked,
                peak_volume_usd=existing.peak_volume_usd,
                entry_atr=existing.entry_atr,
            )
            self._persist_symbol(sym)
            if self.analytics is not None:
                self.analytics.update_open_positions(self.positions, self.last_prices, self.get_equity_usd())
                self.analytics.flush()
            self.logger.info(f"[USER_STREAM] Синхронизирован объём {sym} {side}: {existing.qty} -> {qty_abs}")
            return "QTY_SYNCED"
        return "NOOP"

    def reconcile_live_positions(
        self, symbols: Sequence[str], notify_telegram: bool = True
    ) -> Dict[str, List[str]]:
        """
        Страховочная REST-сверка позиций с Binance (вызывается на старте, при реконнекте стрима и как редкий fallback).
        """
        summary: Dict[str, List[str]] = {"closed_externally": [], "qty_synced": [], "adopted": []}
        wanted = [s.upper().strip() for s in symbols]
        live_map = self._fetch_exchange_positions_map(wanted)
        now_ms = int(time.time() * 1000)

        # 1. Проверяем пропавшие (закрытые руками на бирже) или перевёрнутые позиции
        for sym, pos in list(self.positions.items()):
            live = live_map.get(sym)
            if live is None or live[0] != pos.side:
                self._finalize_external_manual_close(sym, pos, now_ms=now_ms, notify_telegram=notify_telegram)
                summary["closed_externally"].append(sym)

        # 2. Проверяем изменение qty и новые ручные позиции
        for sym, (live_side, live_qty, live_entry) in live_map.items():
            pos = self.positions.get(sym)
            if pos is None:
                self.positions[sym] = self._build_adopted_position(sym, live_side, live_qty, live_entry, now_ms)
                self._persist_symbol(sym)
                summary["adopted"].append(sym)
                self.logger.info(f"[RECONCILE] Подхвачена внешняя позиция на бирже: {sym} {live_side} qty={live_qty}")
            elif abs(pos.qty - live_qty) > 1e-8:
                self.positions[sym] = OpenPosition(
                    symbol=pos.symbol,
                    side=pos.side,
                    qty=live_qty,
                    entry_price=live_entry if live_entry > 0.0 else pos.entry_price,
                    entry_ts_ms=pos.entry_ts_ms,
                    stop_loss=pos.stop_loss,
                    take_profit=pos.take_profit,
                    peak_price=pos.peak_price,
                    trailing_active=pos.trailing_active,
                    max_hold_deadline_ms=pos.max_hold_deadline_ms,
                    entry_fee_usd=pos.entry_fee_usd,
                    source_event_id=pos.source_event_id,
                    source_feed=pos.source_feed,
                    peak_ts_ms=pos.peak_ts_ms,
                    breakeven_locked=pos.breakeven_locked,
                    peak_volume_usd=pos.peak_volume_usd,
                    entry_atr=pos.entry_atr,
                )
                self._persist_symbol(sym)
                summary["qty_synced"].append(sym)
                self.logger.info(f"[RECONCILE] Синхронизирован объём {sym}: {pos.qty} -> {live_qty}")

        if (summary["adopted"] or summary["qty_synced"]) and self.analytics is not None:
            self.analytics.update_open_positions(self.positions, self.last_prices, self.get_equity_usd())
            self.analytics.flush()
        return summary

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
            # Код -2022 (ReduceOnly Order is rejected): позиция уже закрыта вручную на бирже -> чистый сброс в дефолт!
            if "-2022" in err_txt or "ReduceOnly Order is rejected" in err_txt:
                return self._finalize_external_manual_close(sym, pos, now_ms=ts_ms, notify_telegram=True)
            raise
        exit_px = float(resp.get("avgPrice") or ref_px)
        if exit_px <= 0.0:
            exit_px = ref_px
        self.logger.info(
            f"[LIVE HEDGE CLOSE] {sym} {close_side} posSide={pos.side} qty={pos.qty} avg={exit_px} reason={reason}"
        )

        del self.positions[sym]
        gross = ((exit_px - pos.entry_price) * pos.qty) if pos.side == "LONG" else ((pos.entry_price - exit_px) * pos.qty)
        exit_fee = (exit_px * pos.qty) * self.cfg.taker_fee_rate
        self.realized_balance_usd += gross - exit_fee
        net = gross - pos.entry_fee_usd - exit_fee
        self._persist_symbol(sym)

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
        )
        if self.analytics is not None:
            self.analytics.record_closed_trade(trade, current_equity_usd=self.get_equity_usd())
        if self.on_trade_event is not None:
            self.on_trade_event(
                f"📤 <b>CLOSE {sym} {pos.side}</b> ({reason})\n"
                f"Вход: <code>{pos.entry_price:.6g}</code> → Выход: <code>{exit_px:.6g}</code>\n"
                f"Net PnL: <b>${net:+.2f}</b> | Equity: <code>${self.get_equity_usd():,.2f}</code>"
            )
        return trade

    async def _send_live_entry(self, plan: OrderPlan, order_side: str) -> Dict[str, Any]:
        if self.cfg.use_ws_order_api and self.ws_orders is not None and self.ws_orders.is_connected:
            try:
                return await self.ws_orders.place_hedge_order(
                    symbol=plan.symbol,
                    side=order_side,
                    position_side=plan.side,
                    order_type=plan.order_type,
                    qty_str=plan.qty_str,
                    limit_price_str=plan.limit_price_str,
                )
            except Exception as exc:
                self.logger.warning(f"[WS_FAPI -> REST FALLBACK] {plan.symbol}: {exc}")

        return await asyncio.to_thread(
            self.rest.place_hedge_order,
            plan.symbol,
            order_side,
            plan.side,
            plan.order_type,
            plan.qty_str,
            plan.limit_price_str,
        )

    async def submit_entry_order(self, plan: OrderPlan) -> bool:
        sym = plan.symbol.upper()
        if sym in self.positions:
            return False
        order_side = "BUY" if plan.side == "LONG" else "SELL"

        resp = await self._send_live_entry(plan, order_side)
        fill_qty = float(resp.get("executedQty") or 0.0)
        if fill_qty <= 0.0:
            self.logger.warning(f"[LIVE IOC EXPIRED] {sym} {plan.side} executedQty=0 (status={resp.get('status')})")
            return False
        fill_px = float(resp.get("avgPrice") or plan.entry_ref_price) or plan.entry_ref_price
        self.logger.info(
            f"[LIVE OPEN] {sym} {order_side} {plan.order_type} posSide={plan.side} "
            f"qty={fill_qty} avg={fill_px} sl={plan.stop_loss} hot_ms={plan.hot_path_latency_ms:.2f}"
        )

        entry_fee = (fill_qty * fill_px) * self.cfg.taker_fee_rate
        self.realized_balance_usd -= entry_fee
        deadline_ms = (
            plan.signal_ts_ms + int(plan.max_hold_sec * 1000.0) if plan.max_hold_sec is not None else None
        )
        self.positions[sym] = OpenPosition(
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
        )
        self._persist_symbol(sym)
        if self.analytics is not None:
            self.analytics.update_open_positions(self.positions, self.last_prices, self.get_equity_usd())
            self.analytics.flush()
        if self.on_trade_event is not None:
            self.on_trade_event(
                f"📥 <b>OPEN {sym} {plan.side}</b> ({plan.order_type})\n"
                f"Feed: <code>{plan.source_feed}</code> | Hot: <code>{plan.hot_path_latency_ms:.1f}ms</code>\n"
                f"Qty: <code>{fill_qty}</code> @ <code>{fill_px:.6g}</code> (SL: <code>{plan.stop_loss}</code>)"
            )
        return True
