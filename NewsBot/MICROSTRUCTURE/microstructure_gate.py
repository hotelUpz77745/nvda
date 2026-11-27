# Path: NewsBot/MICROSTRUCTURE/microstructure_gate.py
# Role: Анти-FOMO (процентный + ATR-нормированный), свежесть, пост-входной кулдаун и опциональные проверки стакана

from __future__ import annotations

import time
from typing import Callable, Dict, Optional

from NewsBot.CORE.config_loader import MicrostructureGateConfig
from NewsBot.CORE.models import GateDecision, NewsEvent, SideType
from NewsBot.MICROSTRUCTURE.atr_calculator import AtrStopCalculator
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState


class MicrostructureGate:
    """
    Обязательный предохранитель перед входом по новости (< 0.2 мс):
    1. Event Freshness: блокирует старые новости (> max_event_age_ms);
    2. Пост-входной Cooldown: блокирует повторный вход по тикеру в течение symbol_cooldown_sec;
    3. Quote Freshness: проверяет наличие свежей цены (@bookTicker или @aggTrade);
    4. Опциональные проверки стакана (orderbook_guards_enabled=true): спред и глубина лучшего уровня;
    5. Анти-FOMO (Anti-Chase): короткое окно (3с), макро-окно (60с) и ATR-нормированный порог (2.0 * ATR).
    """

    def __init__(
        self,
        cfg: MicrostructureGateConfig,
        market_state: RollingMarketState,
        stop_calc: Optional[AtrStopCalculator] = None,
        now_ms_fn: Callable[[], int] = lambda: int(time.time() * 1000),
    ):
        self.cfg = cfg
        self.market_state = market_state
        self.stop_calc = stop_calc
        self._now_ms_fn = now_ms_fn
        self._last_entry_ms: Dict[str, int] = {}

    def record_entry(self, symbol: str, now_ms: Optional[int] = None) -> None:
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        self._last_entry_ms[symbol.upper().strip()] = ts

    def evaluate(
        self,
        symbol: str,
        side: SideType,
        event: NewsEvent,
        now_ms: Optional[int] = None,
        check_event_age: bool = True,
    ) -> GateDecision:
        sym = symbol.upper().strip()
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        event_age_ms = max(0, ts - int(event.source_ts_ms))

        # 1. Свежесть новости
        if check_event_age and event_age_ms > self.cfg.max_event_age_ms:
            return GateDecision(
                False, f"STALE_EVENT({event_age_ms}ms>{self.cfg.max_event_age_ms}ms)",
                ts, None, None, None, event_age_ms, None,
            )

        # 2. Пост-входной кулдаун по символу
        last_ms = self._last_entry_ms.get(sym)
        cooldown_ms = int(self.cfg.symbol_cooldown_sec * 1000.0)
        if last_ms is not None and (ts - last_ms) < cooldown_ms:
            rem_sec = (cooldown_ms - (ts - last_ms)) / 1000.0
            return GateDecision(
                False, f"COOLDOWN_ACTIVE({rem_sec:.1f}s_left)",
                ts, None, None, None, event_age_ms, None,
            )

        # 3. Свежесть рыночной цены (@bookTicker либо @aggTrade)
        latest = self.market_state.get_latest_price_and_ts(sym)
        if latest is None:
            return GateDecision(False, "NO_MARKET_PRICE", ts, None, None, None, event_age_ms, None)
        cur_px, quote_ts_ms = latest
        quote_age_ms = max(0, ts - int(quote_ts_ms))
        if quote_age_ms > self.cfg.max_quote_age_ms:
            return GateDecision(
                False, f"STALE_QUOTE({quote_age_ms}ms>{self.cfg.max_quote_age_ms}ms)",
                ts, None, None, None, event_age_ms, None,
            )

        book = self.market_state.get_book(sym)
        spread = book.spread_ratio if book is not None else None
        top_notional = (
            ((book.ask_price * book.ask_qty) if side == "LONG" else (book.bid_price * book.bid_qty))
            if book is not None
            else None
        )
        short_delta = self.market_state.get_price_delta_ratio(sym, self.cfg.chase_window_sec, ts)
        macro_delta = self.market_state.get_price_delta_ratio(sym, self.cfg.macro_chase_window_sec, ts)

        # 4. Опциональные проверки стакана (по умолчанию выключены для паритета с aggTrades)
        if self.cfg.orderbook_guards_enabled:
            if book is None or spread is None or top_notional is None:
                return GateDecision(False, "NO_BOOK_TICKER", ts, None, short_delta, macro_delta, event_age_ms, None)
            if spread > self.cfg.max_spread_ratio:
                return GateDecision(
                    False, f"WIDE_SPREAD({spread:.5f}>{self.cfg.max_spread_ratio:.5f})",
                    ts, spread, short_delta, macro_delta, event_age_ms, top_notional,
                )
            if self.cfg.min_top_book_notional_usd is not None and top_notional < self.cfg.min_top_book_notional_usd:
                return GateDecision(
                    False, f"THIN_TOP_BOOK(${top_notional:.1f}<${self.cfg.min_top_book_notional_usd:.1f})",
                    ts, spread, short_delta, macro_delta, event_age_ms, top_notional,
                )

        # 5. Анти-FOMO (короткое и макро окна в долях)
        signed_short = (short_delta if side == "LONG" else -short_delta) if short_delta is not None else 0.0
        if signed_short > self.cfg.max_chase_move_ratio:
            return GateDecision(
                False, f"ANTI_CHASE_SHORT_WIN({signed_short:.4f}>{self.cfg.max_chase_move_ratio:.4f})",
                ts, spread, short_delta, macro_delta, event_age_ms, top_notional,
            )

        signed_macro = (macro_delta if side == "LONG" else -macro_delta) if macro_delta is not None else 0.0
        if signed_macro > self.cfg.max_macro_chase_move_ratio:
            return GateDecision(
                False, f"ANTI_CHASE_MACRO_WIN({signed_macro:.4f}>{self.cfg.max_macro_chase_move_ratio:.4f})",
                ts, spread, short_delta, macro_delta, event_age_ms, top_notional,
            )

        # 6. ATR-нормированный Анти-FOMO (если ATR загружен в снапшоте)
        if self.cfg.max_chase_atr_multiplier is not None and self.stop_calc is not None and macro_delta is not None:
            atr_val = self.stop_calc.get_atr(sym)
            if atr_val is not None and atr_val > 0.0 and cur_px > 0.0:
                move_abs = signed_macro * cur_px
                atr_limit = self.cfg.max_chase_atr_multiplier * atr_val
                if move_abs > atr_limit:
                    return GateDecision(
                        False, f"ANTI_CHASE_ATR({move_abs:.4g}>{self.cfg.max_chase_atr_multiplier}xATR={atr_limit:.4g})",
                        ts, spread, short_delta, macro_delta, event_age_ms, top_notional,
                    )

        return GateDecision(True, "PASS", ts, spread, short_delta, macro_delta, event_age_ms, top_notional)
