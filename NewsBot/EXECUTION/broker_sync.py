# Path: NewsBot/EXECUTION/broker_sync.py
# Role: SRP-хелпер сверки и ресторации позиций боевого брокера Binance Futures (REST + User Data Stream)

from __future__ import annotations

import time
from typing import Any, Dict, List, Optional, Sequence

from NewsBot.CORE.models import ClosedTrade, OpenPosition, SideType


class BinanceBrokerSyncHelper:
    """
    Изолированный помощник синхронизации BinanceFuturesProdBroker с биржей:
    - первичная ресторация из CFG/runtime + сверка с /fapi/v2/account;
    - мгновенный обработчик User Data Stream (ACCOUNT_UPDATE);
    - страховочная REST-реконсиляция и чистый сброс ручного закрытия.
    """

    def __init__(self, broker: Any):
        self.broker = broker

    def fetch_exchange_positions_map(self, wanted: Sequence[str]) -> Dict[str, tuple[SideType, float, float]]:
        acc = self.broker.rest.fetch_account_info()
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

    def build_adopted_position(
        self, sym: str, live_side: SideType, live_qty: float, live_entry: float, now_ms: int
    ) -> OpenPosition:
        b = self.broker
        sl_px: Optional[float] = (
            b.stop_calc.calculate_stop_loss(sym, live_side, live_entry)
            if (b.stop_calc is not None and live_entry > 0.0)
            else None
        )
        entry_atr: Optional[float] = b.stop_calc.get_atr(sym) if b.stop_calc is not None else None
        max_hold = b.exit_manager.cfg.max_hold_sec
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
            source_title=None,
            worst_price=live_entry,
        )

    def finalize_external_manual_close(
        self, sym: str, pos: OpenPosition, now_ms: int, notify_telegram: bool = True
    ) -> ClosedTrade:
        """Синхронно очищает память, сбрасывает CFG/runtime/<slot>/<sym>.json до дефолта и фиксирует ручное закрытие."""
        b = self.broker
        exit_px = b._current_exit_price(sym, pos.side, pos.entry_price)
        b.positions.pop(sym, None)
        gross = ((exit_px - pos.entry_price) * pos.qty) if pos.side == "LONG" else ((pos.entry_price - exit_px) * pos.qty)
        exit_fee = (exit_px * pos.qty) * b.cfg.taker_fee_rate
        b.realized_balance_usd += gross - exit_fee
        net = gross - pos.entry_fee_usd - exit_fee
        b._persist_symbol(sym)
        if b.on_position_sync is not None:
            b.on_position_sync(sym, None, "MANUAL_EXTERNAL_CLOSE")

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
            source_title=pos.source_title,
        )
        if b.analytics is not None:
            b.analytics.record_closed_trade(trade, current_equity_usd=b.get_equity_usd())
            b.analytics.update_open_positions(b.positions, b.last_prices, b.get_equity_usd())
            b.analytics.flush()
        b.logger.warning(
            f"[MANUAL_EXTERNAL_CLOSE] {sym} {pos.side} закрыта вручную на бирже -> стейт CFG/runtime очищен до дефолта "
            f"(est_px={exit_px:.6g}, est_net=${net:+.2f})"
        )
        if notify_telegram and b.on_trade_event is not None:
            b.on_trade_event(
                f"🖐 <b>MANUAL EXTERNAL CLOSE: {sym} {pos.side}</b>\n"
                f"Позиция закрыта вручную на бирже Binance.\n"
                f"Рантайм <code>CFG/runtime/{b.slot_id}/{sym.lower()}.json</code> очищен до дефолта.\n"
                f"Оценочный PnL: <b>${net:+.2f}</b> | Equity: <code>${b.get_equity_usd():,.2f}</code>"
            )
        return trade

    def restore_and_sync(self, symbols: Sequence[str]) -> int:
        b = self.broker
        wanted = [s.upper().strip() for s in symbols]
        b._tracked_symbols = list(wanted)

        if b.runtime_store is not None:
            meta = b.runtime_store.load_slot_meta(b.slot_id, b.start_balance_usd)
            b.realized_balance_usd = float(meta["realized_balance_usd"])
            b.positions = b.runtime_store.load_slot_positions(b.slot_id, wanted)

        live_map = self.fetch_exchange_positions_map(wanted)
        now_ms = int(time.time() * 1000)
        synced: Dict[str, OpenPosition] = {}

        for sym, cached in list(b.positions.items()):
            live = live_map.get(sym)
            if live is None or live[0] != cached.side:
                self.finalize_external_manual_close(sym, cached, now_ms=now_ms, notify_telegram=True)

        for sym in wanted:
            live = live_map.get(sym)
            if live is None:
                continue
            live_side, live_qty, live_entry = live
            cached = b.positions.get(sym)
            if cached is not None and cached.side == live_side:
                entry_px = live_entry if live_entry > 0.0 else cached.entry_price
                entry_atr = (
                    cached.entry_atr
                    if cached.entry_atr is not None
                    else (b.stop_calc.get_atr(sym) if b.stop_calc is not None else None)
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
                    source_title=cached.source_title,
                    worst_price=cached.worst_price,
                )
            else:
                synced[sym] = self.build_adopted_position(sym, live_side, live_qty, live_entry, now_ms)

        b.positions = synced
        b._persist_all(wanted)
        if b.analytics is not None:
            b.analytics.update_open_positions(b.positions, b.last_prices, b.get_equity_usd())
            b.analytics.flush()
        b.logger.info(f"[RESTORE] Runtime restored & synced with exchange: {len(b.positions)} open positions")
        return len(b.positions)

    def on_account_position_update(
        self,
        symbol: str,
        side: SideType,
        pos_amt: float,
        entry_price: float,
        notify_telegram: bool = True,
    ) -> str:
        b = self.broker
        sym = symbol.upper().strip()
        qty_abs = abs(float(pos_amt))
        now_ms = int(time.time() * 1000)
        existing = b.positions.get(sym)

        if qty_abs <= 1e-12:
            if existing is not None and existing.side == side:
                self.finalize_external_manual_close(sym, existing, now_ms=now_ms, notify_telegram=notify_telegram)
                return "CLOSED_EXTERNALLY"
            return "NOOP"

        if existing is None:
            adopted = self.build_adopted_position(sym, side, qty_abs, float(entry_price), now_ms)
            b.positions[sym] = adopted
            b._persist_symbol(sym)
            if b.on_position_sync is not None:
                b.on_position_sync(sym, adopted, "USER_STREAM_ADOPTED")
            if b.analytics is not None:
                b.analytics.update_open_positions(b.positions, b.last_prices, b.get_equity_usd())
                b.analytics.flush()
            b.logger.info(f"[USER_STREAM] Подхвачена позиция с биржи: {sym} {side} qty={qty_abs} ep={entry_price}")
            return "ADOPTED"

        if existing.side != side:
            self.finalize_external_manual_close(sym, existing, now_ms=now_ms, notify_telegram=notify_telegram)
            adopted = self.build_adopted_position(sym, side, qty_abs, float(entry_price), now_ms)
            b.positions[sym] = adopted
            b._persist_symbol(sym)
            if b.on_position_sync is not None:
                b.on_position_sync(sym, adopted, "USER_STREAM_FLIPPED")
            return "FLIPPED"

        if abs(existing.qty - qty_abs) > 1e-8 or (entry_price > 0.0 and abs(existing.entry_price - entry_price) > 1e-8):
            b.positions[sym] = OpenPosition(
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
                source_title=existing.source_title,
                worst_price=existing.worst_price,
            )
            b._persist_symbol(sym)
            if b.analytics is not None:
                b.analytics.update_open_positions(b.positions, b.last_prices, b.get_equity_usd())
                b.analytics.flush()
            b.logger.info(f"[USER_STREAM] Синхронизирован объём {sym} {side}: {existing.qty} -> {qty_abs}")
            return "QTY_SYNCED"
        return "NOOP"

    def reconcile_live_positions(
        self, symbols: Sequence[str], notify_telegram: bool = True
    ) -> Dict[str, List[str]]:
        b = self.broker
        summary: Dict[str, List[str]] = {"closed_externally": [], "qty_synced": [], "adopted": []}
        wanted = [s.upper().strip() for s in symbols]
        live_map = self.fetch_exchange_positions_map(wanted)
        now_ms = int(time.time() * 1000)

        for sym, pos in list(b.positions.items()):
            live = live_map.get(sym)
            if live is None or live[0] != pos.side:
                self.finalize_external_manual_close(sym, pos, now_ms=now_ms, notify_telegram=notify_telegram)
                summary["closed_externally"].append(sym)

        for sym, (live_side, live_qty, live_entry) in live_map.items():
            pos = b.positions.get(sym)
            if pos is None:
                adopted = self.build_adopted_position(sym, live_side, live_qty, live_entry, now_ms)
                b.positions[sym] = adopted
                b._persist_symbol(sym)
                if b.on_position_sync is not None:
                    b.on_position_sync(sym, adopted, "RECONCILE_ADOPTED")
                summary["adopted"].append(sym)
                b.logger.info(f"[RECONCILE] Подхвачена внешняя позиция на бирже: {sym} {live_side} qty={live_qty}")
            elif abs(pos.qty - live_qty) > 1e-8:
                b.positions[sym] = OpenPosition(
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
                    source_title=pos.source_title,
                    worst_price=pos.worst_price,
                )
                b._persist_symbol(sym)
                summary["qty_synced"].append(sym)
                b.logger.info(f"[RECONCILE] Синхронизирован объём {sym}: {pos.qty} -> {live_qty}")

        if (summary["adopted"] or summary["qty_synced"]) and b.analytics is not None:
            b.analytics.update_open_positions(b.positions, b.last_prices, b.get_equity_usd())
            b.analytics.flush()
        return summary
