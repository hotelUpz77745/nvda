# Path: NewsBot/MICROSTRUCTURE/microstructure_gate.py
# Role: Анти-FOMO и ликвидный предохранитель перед отправкой ордера (< 0.2 мс)

from __future__ import annotations

import time
from typing import Callable, Dict, Optional

from NewsBot.CORE.config_loader import MicrostructureGateConfig
from NewsBot.CORE.models import GateDecision, NewsEvent, SideType
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState


class MicrostructureGate:
    """
    Обязательный предохранитель перед входом по новости:
    1. Event Freshness: блокирует старые новости (> max_event_age_ms);
    2. Quote Freshness: блокирует устаревший стакан (> max_quote_age_ms);
    3. Cooldown: блокирует повторный вход по тикеру в течение symbol_cooldown_sec;
    4. Spread & Top-Book Liquidity: защита от пустого стакана;
    5. Anti-Chase Price Delta: блокирует догоняющий вход, если цена уже улетела в сторону сигнала
       больше max_chase_move_ratio за chase_window_sec или max_macro_chase_move_ratio за macro_chase_window_sec.
    """

    def __init__(
        self,
        cfg: MicrostructureGateConfig,
        market_state: RollingMarketState,
        now_ms_fn: Callable[[], int] = lambda: int(time.time() * 1000),
    ):
        self.cfg = cfg
        self.market_state = market_state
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
    ) -> GateDecision:
        sym = symbol.upper().strip()
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        event_age_ms = max(0, ts - int(event.source_ts_ms))

        # 1. Свежесть новости
        if event_age_ms > self.cfg.max_event_age_ms:
            return GateDecision(
                allowed=False,
                reason=f"STALE_EVENT({event_age_ms}ms>{self.cfg.max_event_age_ms}ms)",
                gate_ts_ms=ts,
                spread_ratio=None,
                short_delta_ratio=None,
                macro_delta_ratio=None,
                event_age_ms=event_age_ms,
                top_book_notional_usd=None,
            )

        # 2. Кулдаун по символу
        last_ms = self._last_entry_ms.get(sym)
        cooldown_ms = int(self.cfg.symbol_cooldown_sec * 1000.0)
        if last_ms is not None and (ts - last_ms) < cooldown_ms:
            rem_sec = (cooldown_ms - (ts - last_ms)) / 1000.0
            return GateDecision(
                allowed=False,
                reason=f"COOLDOWN_ACTIVE({rem_sec:.1f}s_left)",
                gate_ts_ms=ts,
                spread_ratio=None,
                short_delta_ratio=None,
                macro_delta_ratio=None,
                event_age_ms=event_age_ms,
                top_book_notional_usd=None,
            )

        # 3. Наличие и свежесть живого @bookTicker
        book = self.market_state.get_book(sym)
        if book is None:
            return GateDecision(
                allowed=False,
                reason="NO_BOOK_TICKER",
                gate_ts_ms=ts,
                spread_ratio=None,
                short_delta_ratio=None,
                macro_delta_ratio=None,
                event_age_ms=event_age_ms,
                top_book_notional_usd=None,
            )

        quote_age_ms = max(0, ts - int(book.event_time_ms))
        if quote_age_ms > self.cfg.max_quote_age_ms:
            return GateDecision(
                allowed=False,
                reason=f"STALE_QUOTE({quote_age_ms}ms>{self.cfg.max_quote_age_ms}ms)",
                gate_ts_ms=ts,
                spread_ratio=book.spread_ratio,
                short_delta_ratio=None,
                macro_delta_ratio=None,
                event_age_ms=event_age_ms,
                top_book_notional_usd=None,
            )

        # 4. Спред и ликвидность на лучшем уровне стакана в сторону исполнения
        spread = book.spread_ratio
        top_notional = (book.ask_price * book.ask_qty) if side == "LONG" else (book.bid_price * book.bid_qty)
        short_delta = self.market_state.get_price_delta_ratio(sym, self.cfg.chase_window_sec, ts)
        macro_delta = self.market_state.get_price_delta_ratio(sym, self.cfg.macro_chase_window_sec, ts)

        if spread > self.cfg.max_spread_ratio:
            return GateDecision(
                allowed=False,
                reason=f"WIDE_SPREAD({spread:.5f}>{self.cfg.max_spread_ratio:.5f})",
                gate_ts_ms=ts,
                spread_ratio=spread,
                short_delta_ratio=short_delta,
                macro_delta_ratio=macro_delta,
                event_age_ms=event_age_ms,
                top_book_notional_usd=top_notional,
            )

        if self.cfg.min_top_book_notional_usd is not None and top_notional < self.cfg.min_top_book_notional_usd:
            return GateDecision(
                allowed=False,
                reason=f"THIN_TOP_BOOK(${top_notional:.1f}<${self.cfg.min_top_book_notional_usd:.1f})",
                gate_ts_ms=ts,
                spread_ratio=spread,
                short_delta_ratio=short_delta,
                macro_delta_ratio=macro_delta,
                event_age_ms=event_age_ms,
                top_book_notional_usd=top_notional,
            )

        # 5. Анти-чейз (проверяем сдвиг в направлении входа: для LONG рост, для SHORT падение)
        signed_short = (short_delta if side == "LONG" else -short_delta) if short_delta is not None else 0.0
        if signed_short > self.cfg.max_chase_move_ratio:
            return GateDecision(
                allowed=False,
                reason=f"ANTI_CHASE_SHORT_WIN({signed_short:.4f}>{self.cfg.max_chase_move_ratio:.4f})",
                gate_ts_ms=ts,
                spread_ratio=spread,
                short_delta_ratio=short_delta,
                macro_delta_ratio=macro_delta,
                event_age_ms=event_age_ms,
                top_book_notional_usd=top_notional,
            )

        signed_macro = (macro_delta if side == "LONG" else -macro_delta) if macro_delta is not None else 0.0
        if signed_macro > self.cfg.max_macro_chase_move_ratio:
            return GateDecision(
                allowed=False,
                reason=f"ANTI_CHASE_MACRO_WIN({signed_macro:.4f}>{self.cfg.max_macro_chase_move_ratio:.4f})",
                gate_ts_ms=ts,
                spread_ratio=spread,
                short_delta_ratio=short_delta,
                macro_delta_ratio=macro_delta,
                event_age_ms=event_age_ms,
                top_book_notional_usd=top_notional,
            )

        return GateDecision(
            allowed=True,
            reason="PASS",
            gate_ts_ms=ts,
            spread_ratio=spread,
            short_delta_ratio=short_delta,
            macro_delta_ratio=macro_delta,
            event_age_ms=event_age_ms,
            top_book_notional_usd=top_notional,
        )
