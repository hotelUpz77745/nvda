# Path: NewsBot/MICROSTRUCTURE/market_state.py
# Role: In-memory кольцевое состояние стакана и дельт цен/объёмов для Hot Path (< 0.1 мс)

from __future__ import annotations

from collections import deque
from typing import Deque, Dict, Optional, Tuple

from NewsBot.CORE.models import AggTradeTick, BookTickerTick


class RollingMarketState:
    """
    Хранит в оперативной памяти по каждому символу вочлиста:
    - последний тик @bookTicker (bid, ask, bid_qty, ask_qty, spread_ratio);
    - кольцевую историю mid-цены за rolling_history_sec (для замера ценового сдвига за 3с / 60с);
    - кольцевую историю нотионального объёма @aggTrade (для замера всплеска объёма).
    """

    def __init__(self, rolling_history_sec: float):
        if float(rolling_history_sec) <= 0.0:
            raise ValueError("rolling_history_sec must be positive")
        self.rolling_history_ms: int = int(float(rolling_history_sec) * 1000.0)
        self._latest_books: Dict[str, BookTickerTick] = {}
        self._price_history: Dict[str, Deque[Tuple[int, float]]] = {}
        self._trade_history: Dict[str, Deque[Tuple[int, float]]] = {}

    def on_book_ticker(self, tick: BookTickerTick) -> None:
        sym = tick.symbol.upper().strip()
        self._latest_books[sym] = tick
        hist = self._price_history.setdefault(sym, deque())
        hist.append((tick.event_time_ms, tick.mid_price))
        cutoff = tick.event_time_ms - self.rolling_history_ms
        while len(hist) > 1 and hist[0][0] < cutoff:
            hist.popleft()

    def on_agg_trade(self, tick: AggTradeTick) -> None:
        sym = tick.symbol.upper().strip()
        th = self._trade_history.setdefault(sym, deque())
        th.append((tick.event_time_ms, tick.notional_usd))
        cutoff = tick.event_time_ms - self.rolling_history_ms
        while th and th[0][0] < cutoff:
            th.popleft()

    def get_book(self, symbol: str) -> Optional[BookTickerTick]:
        return self._latest_books.get(symbol.upper().strip())

    def get_last_prices_map(self) -> Dict[str, float]:
        return {sym: b.mid_price for sym, b in self._latest_books.items()}

    def get_price_delta_ratio(self, symbol: str, window_sec: float, now_ms: int) -> Optional[float]:
        """
        Возвращает относительное изменение цены (now - ref) / ref за последние window_sec секунд.
        Если в окне меньше 2 точек (история ещё не набралась), возвращает 0.0 при наличии котировки,
        либо None, если котировок нет вообще.
        """
        sym = symbol.upper().strip()
        book = self._latest_books.get(sym)
        if book is None or book.mid_price <= 0.0:
            return None
        hist = self._price_history.get(sym)
        if not hist:
            return None
        target_ms = int(now_ms) - int(float(window_sec) * 1000.0)
        ref_price = hist[0][1]
        for ts_ms, px in hist:
            if ts_ms >= target_ms:
                ref_price = px
                break
        if ref_price <= 0.0:
            return None
        return (book.mid_price - ref_price) / ref_price

    def get_volume_notional_usd(self, symbol: str, window_sec: float, now_ms: int) -> float:
        """Суммарный оборот @aggTrade в USD за последние window_sec секунд."""
        sym = symbol.upper().strip()
        th = self._trade_history.get(sym)
        if not th:
            return 0.0
        cutoff = int(now_ms) - int(float(window_sec) * 1000.0)
        total = 0.0
        for ts_ms, notional in reversed(th):
            if ts_ms < cutoff:
                break
            total += notional
        return total
