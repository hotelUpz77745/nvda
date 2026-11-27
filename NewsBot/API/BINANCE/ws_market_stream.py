# Path: NewsBot/API/BINANCE/ws_market_stream.py
# Role: WebSocket-стример Binance USD-M Futures (@bookTicker + @aggTrade, IPv4, chunking, backoff)

from __future__ import annotations

import asyncio
import contextlib
import random
import socket
import time
from typing import Awaitable, Callable, Dict, Iterable, List, Optional, Tuple

import aiohttp

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.fast_json import loads_json
from NewsBot.CORE.models import AggTradeTick, BookTickerTick

BookTickCallbackFn = Callable[[BookTickerTick], Awaitable[None]]
AggTradeCallbackFn = Callable[[AggTradeTick], Awaitable[None]]


class BinanceMarketStream:
    """
    Высокоскоростной комбинированный WS-стример Binance USD-M Futures:
    - подписывается на <sym>@bookTicker (лучший bid/ask и объём) и <sym>@aggTrade (поток сделок);
    - чанкинг по chunk_size символов, принудительный IPv4, авто-ping и экспоненциальный backoff.
    """

    WS_BASE: str = "wss://fstream.binance.com"

    def __init__(
        self,
        symbols: Iterable[str],
        *,
        chunk_size: int = 40,
        ping_sec: float = 15.0,
        reconnect_min_sec: float = 1.0,
        reconnect_max_sec: float = 25.0,
    ):
        self.logger = UnifiedLogger("BinanceMarketStream")
        self.symbols: List[str] = sorted({s.upper().strip() for s in symbols if isinstance(s, str) and s.strip()})
        self.chunk_size: int = max(1, int(chunk_size))
        self.ping_sec: float = float(ping_sec)
        self.reconnect_min_sec: float = float(reconnect_min_sec)
        self.reconnect_max_sec: float = float(reconnect_max_sec)

        self._stop = asyncio.Event()
        self.ready = asyncio.Event()
        self._tasks: List[asyncio.Task[None]] = []
        self._session: Optional[aiohttp.ClientSession] = None

    def stop(self) -> None:
        self._stop.set()

    async def aclose(self) -> None:
        self._stop.set()
        for t in list(self._tasks):
            t.cancel()
        for t in list(self._tasks):
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t
        self._tasks.clear()
        if self._session is not None and not self._session.closed:
            with contextlib.suppress(Exception):
                await self._session.close()
        self._session = None

    @staticmethod
    def make_url(symbols: List[str]) -> str:
        streams: List[str] = []
        for s in symbols:
            low = s.lower()
            streams.append(f"{low}@bookTicker")
            streams.append(f"{low}@aggTrade")
        return f"{BinanceMarketStream.WS_BASE}/stream?streams={'/'.join(streams)}"

    @staticmethod
    def parse_message(
        payload: Dict[str, object],
        now_ms: Optional[int] = None,
    ) -> Tuple[Optional[BookTickerTick], Optional[AggTradeTick]]:
        stream = str(payload.get("stream") or "").lower()
        data = payload.get("data")
        if not isinstance(data, dict):
            return None, None
        ts_fallback = int(now_ms) if now_ms is not None else int(time.time() * 1000)
        sym = str(data.get("s") or "").upper().strip()
        if not sym:
            return None, None

        if stream.endswith("@bookticker") or ("b" in data and "a" in data and "B" in data and "A" in data):
            try:
                bid_p = float(data["b"])
                bid_q = float(data["B"])
                ask_p = float(data["a"])
                ask_q = float(data["A"])
                ev_ms = int(data.get("E") or data.get("T") or ts_fallback)
            except (KeyError, TypeError, ValueError):
                return None, None
            if bid_p <= 0.0 or ask_p <= 0.0:
                return None, None
            return BookTickerTick(sym, bid_p, bid_q, ask_p, ask_q, ev_ms), None

        if stream.endswith("@aggtrade") or data.get("e") == "aggTrade":
            try:
                px = float(data["p"])
                qty = float(data["q"])
                ev_ms = int(data.get("E") or data.get("T") or ts_fallback)
                is_bm = bool(data.get("m", False))
            except (KeyError, TypeError, ValueError):
                return None, None
            if px <= 0.0 or qty <= 0.0:
                return None, None
            return None, AggTradeTick(sym, px, qty, ev_ms, is_bm)

        return None, None

    async def _run_chunk(
        self,
        chunk: List[str],
        on_book: BookTickCallbackFn,
        on_trade: Optional[AggTradeCallbackFn],
    ) -> None:
        url = self.make_url(chunk)
        backoff = self.reconnect_min_sec

        while not self._stop.is_set():
            try:
                assert self._session is not None
                async with self._session.ws_connect(
                    url,
                    autoping=True,
                    heartbeat=self.ping_sec,
                    receive_timeout=self.ping_sec * 3.0,
                    max_msg_size=0,
                ) as ws:
                    backoff = self.reconnect_min_sec
                    self.ready.set()
                    self.logger.info(f"[MARKET_WS] Connected chunk ({len(chunk)} symbols)")
                    async for msg in ws:
                        if self._stop.is_set():
                            break
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            payload = loads_json(msg.data)
                            if not isinstance(payload, dict):
                                continue
                            book_tick, trade_tick = self.parse_message(payload)
                            if book_tick is not None:
                                await on_book(book_tick)
                            elif trade_tick is not None and on_trade is not None:
                                await on_trade(trade_tick)
                        elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED):
                            break
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.logger.warning(f"[MARKET_WS] Reconnecting chunk ({len(chunk)} syms) in {backoff:.1f}s: {exc}")
                jitter = backoff * (0.7 + random.random() * 0.6)
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.sleep(min(self.reconnect_max_sec, jitter))
                backoff = min(self.reconnect_max_sec, backoff * 1.7)

    async def run(
        self,
        on_book: BookTickCallbackFn,
        on_trade: Optional[AggTradeCallbackFn] = None,
    ) -> None:
        if not self.symbols:
            self.logger.warning("[MARKET_WS] No symbols provided")
            return
        connector = aiohttp.TCPConnector(family=socket.AF_INET, ttl_dns_cache=300)
        self._session = aiohttp.ClientSession(connector=connector)
        chunks = [self.symbols[i : i + self.chunk_size] for i in range(0, len(self.symbols), self.chunk_size)]
        self._tasks = [asyncio.create_task(self._run_chunk(ch, on_book, on_trade)) for ch in chunks if ch]
        try:
            await self._stop.wait()
        finally:
            await self.aclose()
