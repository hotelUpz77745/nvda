# Path: NewsBot/MICROSTRUCTURE/market_state.py
# Role: In-memory O(1) кольцевое состояние стакана и дельт цен/объёмов для Hot Path (< 0.05 мс)

from __future__ import annotations

from collections import deque
from typing import Deque, Dict, List, Optional, Tuple

from NewsBot.CORE.models import AggTradeTick, BookTickerTick


class RollingMarketState:
    """
    Хранит в оперативной памяти по каждому символу вочлиста:
    - последний тик @bookTicker (bid, ask, bid_qty, ask_qty, spread_ratio);
    - кольцевую историю mid-цены с шагом >=100мс (для O(1) замера ценового сдвига за 3с / 60с);
    - посекундные бакеты нотионального объёма @aggTrade (для O(1) замера объёма даже при 500+ тиков/сек).
    """

    def __init__(self, rolling_history_sec: float):
        if float(rolling_history_sec) <= 0.0:
            raise ValueError("rolling_history_sec must be positive")
        self.rolling_history_ms: int = int(float(rolling_history_sec) * 1000.0)
        self.rolling_history_sec_int: int = max(1, int(float(rolling_history_sec)) + 2)
        self._latest_books: Dict[str, BookTickerTick] = {}
        self._latest_trade_px: Dict[str, Tuple[float, int]] = {}
        self._price_history: Dict[str, Deque[Tuple[int, float]]] = {}
        # Посекундные бакеты [epoch_sec, notional_usd] -> максимум 122 элемента на 120с вместо 30 000 тиков!
        self._vol_buckets: Dict[str, Deque[List[float]]] = {}

    def _record_price(self, sym: str, ts_ms: int, price: float) -> None:
        hist = self._price_history.setdefault(sym, deque())
        # Коалесинг тиков внутри 100мс (последняя цена всегда в _latest_books / _latest_trade_px)
        if hist and (ts_ms - hist[-1][0]) < 100:
            hist[-1] = (ts_ms, price)
        else:
            hist.append((ts_ms, price))
        cutoff = ts_ms - self.rolling_history_ms
        while len(hist) > 1 and hist[0][0] < cutoff:
            hist.popleft()

    def on_book_ticker(self, tick: BookTickerTick) -> None:
        sym = tick.symbol.upper().strip()
        self._latest_books[sym] = tick
        self._record_price(sym, tick.event_time_ms, tick.mid_price)

    def on_agg_trade(self, tick: AggTradeTick) -> None:
        sym = tick.symbol.upper().strip()
        self._latest_trade_px[sym] = (tick.price, tick.event_time_ms)
        if sym not in self._latest_books:
            self._record_price(sym, tick.event_time_ms, tick.price)

        sec = tick.event_time_ms // 1000
        buckets = self._vol_buckets.setdefault(sym, deque())
        if buckets and int(buckets[-1][0]) == sec:
            buckets[-1][1] += tick.notional_usd
        else:
            buckets.append([float(sec), tick.notional_usd])
            cutoff_sec = sec - self.rolling_history_sec_int
            while buckets and int(buckets[0][0]) < cutoff_sec:
                buckets.popleft()

    def get_book(self, symbol: str) -> Optional[BookTickerTick]:
        return self._latest_books.get(symbol.upper().strip())

    def get_latest_price_and_ts(self, symbol: str) -> Optional[Tuple[float, int]]:
        sym = symbol.upper().strip()
        book = self._latest_books.get(sym)
        if book is not None and book.mid_price > 0.0:
            return (book.mid_price, book.event_time_ms)
        return self._latest_trade_px.get(sym)

    def get_last_prices_map(self) -> Dict[str, float]:
        out = {sym: px for sym, (px, _ts) in self._latest_trade_px.items()}
        for sym, b in self._latest_books.items():
            out[sym] = b.mid_price
        return out

    def get_price_delta_ratio(self, symbol: str, window_sec: float, now_ms: int) -> Optional[float]:
        """Возвращает относительное изменение цены (now - ref) / ref за последние window_sec секунд."""
        sym = symbol.upper().strip()
        latest = self.get_latest_price_and_ts(sym)
        if latest is None or latest[0] <= 0.0:
            return None
        cur_px = latest[0]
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
        return (cur_px - ref_price) / ref_price

    def get_volume_notional_usd(self, symbol: str, window_sec: float, now_ms: int) -> float:
        """O(1) суммарный оборот @aggTrade в USD за последние window_sec секунд (посекундные бакеты)."""
        sym = symbol.upper().strip()
        buckets = self._vol_buckets.get(sym)
        if not buckets:
            return 0.0
        cutoff_sec = (int(now_ms) - int(float(window_sec) * 1000.0)) // 1000
        total = 0.0
        for b in reversed(buckets):
            if int(b[0]) < cutoff_sec:
                break
            total += b[1]
        return total
