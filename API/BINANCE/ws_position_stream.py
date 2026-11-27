# Path: API/BINANCE/ws_position_stream.py
# Role: Binance Futures User Data Stream парсер позиций (ACCOUNT_UPDATE) с ListenKey keepalive — портирован из HRON_3

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import os
import socket
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Optional, Set, Tuple

import aiohttp

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.models import SideType

PositionUpdateCallbackFn = Callable[[str, SideType, float, float], Any]
ConnectedSyncFn = Callable[[], Any]


class BinanceListenKeyManager:
    """Менеджер ListenKey для Binance USD-M Futures User Data Stream (keepalive каждые 25 мин, из HRON_3)."""

    KEEPALIVE_INTERVAL_SEC: float = 25.0 * 60.0

    def __init__(self, api_key: str, session: aiohttp.ClientSession, base_url: str = "https://fapi.binance.com"):
        self.api_key = api_key.strip()
        self.session = session
        self.base_url = base_url.rstrip("/")
        self.listen_key: Optional[str] = None
        self._task: Optional[asyncio.Task[None]] = None
        self.logger = UnifiedLogger("BinanceListenKey")

    async def create(self) -> str:
        url = f"{self.base_url}/fapi/v1/listenKey"
        headers = {"X-MBX-APIKEY": self.api_key}
        async with self.session.post(url, headers=headers) as resp:
            data = await resp.json()
            if "listenKey" not in data:
                msg = data.get("msg", str(data))
                raise ValueError(f"Binance listenKey rejected: {msg}")
            self.listen_key = str(data["listenKey"])
        async with self.session.put(url, headers=headers):
            pass
        self.logger.info(f"[USER_STREAM] listenKey created & activated: {self.listen_key[:6]}...")
        return self.listen_key

    async def _keepalive_loop(self) -> None:
        url = f"{self.base_url}/fapi/v1/listenKey"
        headers = {"X-MBX-APIKEY": self.api_key}
        while True:
            await asyncio.sleep(self.KEEPALIVE_INTERVAL_SEC)
            try:
                async with self.session.put(url, headers=headers) as resp:
                    if resp.status != 200:
                        self.logger.warning(f"[USER_STREAM] listenKey keepalive HTTP {resp.status}")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.warning(f"[USER_STREAM] listenKey keepalive failed: {exc}")

    def start_keepalive(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._keepalive_loop(), name="binance_listen_key_keepalive")

    async def stop(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._task
        self._task = None


class BinanceAccountPositionParser:
    """
    Чистый парсер событий ACCOUNT_UPDATE из Binance Futures User Data Stream (портирован из HRON_3).
    Поддерживает HEDGE Mode (LONG/SHORT) и One-Way Mode (BOTH -> сброс обеих сторон при pa == 0).
    """

    def __init__(self, target_symbols: Optional[Iterable[str]] = None):
        self.target_symbols: Set[str] = {s.upper().strip() for s in (target_symbols or []) if s and s.strip()}

    @staticmethod
    def _safe_float(val: Any, default: float = 0.0) -> float:
        try:
            return float(val) if val is not None else default
        except (ValueError, TypeError):
            return default

    def parse_event(self, event_data: Dict[str, Any]) -> List[Tuple[str, SideType, float, float]]:
        """Возвращает список (symbol, side, signed_or_abs_qty, entry_price) из ACCOUNT_UPDATE."""
        if not isinstance(event_data, dict) or event_data.get("e") != "ACCOUNT_UPDATE":
            return []
        account_block = event_data.get("a")
        if not isinstance(account_block, dict):
            return []
        positions = account_block.get("P")
        if not isinstance(positions, list):
            return []

        updates: List[Tuple[str, SideType, float, float]] = []
        for p in positions:
            if not isinstance(p, dict):
                continue
            sym = str(p.get("s") or "").upper().strip()
            if not sym:
                continue
            if self.target_symbols and sym not in self.target_symbols:
                continue
            ps = str(p.get("ps") or "").upper().strip()
            pa = self._safe_float(p.get("pa"), 0.0)
            ep = self._safe_float(p.get("ep"), 0.0)

            if ps == "BOTH":
                if pa > 0.0:
                    updates.append((sym, "LONG", abs(pa), ep))
                elif pa < 0.0:
                    updates.append((sym, "SHORT", abs(pa), ep))
                else:
                    # В BOTH-режиме при закрытии (pa == 0) уведомляем обе стороны для гарантированной очистки
                    updates.append((sym, "LONG", 0.0, 0.0))
                    updates.append((sym, "SHORT", 0.0, 0.0))
            elif ps in ("LONG", "SHORT"):
                updates.append((sym, ps, abs(pa), ep))  # type: ignore[arg-type]
        return updates


class BinanceFuturesPositionStream:
    """
    Постоянный WebSocket User Data Stream Binance USD-M Futures (из HRON_3):
    - мгновенно (< 50мс) доставляет ручное закрытие, частичное сокращение и внешнее открытие позиций;
    - при каждом подключении/переподключении вызывает on_connected_sync (разовый REST sync от пропусков);
    - REST PositionReconciliationService остаётся редким страховочным fallback.
    """

    WS_BASE: str = "wss://fstream.binance.com/ws"

    def __init__(
        self,
        api_key_name: str,
        target_symbols: Iterable[str],
        on_position_update: PositionUpdateCallbackFn,
        on_connected_sync: Optional[ConnectedSyncFn] = None,
        base_rest_url: str = "https://fapi.binance.com",
        api_key: Optional[str] = None,
    ):
        self.api_key: str = api_key if api_key is not None else os.environ.get(api_key_name.strip(), "").strip()
        self.base_rest_url = base_rest_url.rstrip("/")
        self.parser = BinanceAccountPositionParser(target_symbols)
        self.on_position_update = on_position_update
        self.on_connected_sync = on_connected_sync
        self.logger = UnifiedLogger("PositionStream")

        self._stop = asyncio.Event()
        self._task: Optional[asyncio.Task[None]] = None
        self._connected: bool = False

    @property
    def is_connected(self) -> bool:
        return self._connected

    async def dispatch_payload(self, event_data: Dict[str, Any]) -> int:
        """Разбирает сырой JSON-пакет User Data Stream и вызывает on_position_update для каждой позиции."""
        updates = self.parser.parse_event(event_data)
        for sym, side, qty, entry_px in updates:
            res = self.on_position_update(sym, side, qty, entry_px)
            if inspect.isawaitable(res):
                await res
        return len(updates)

    async def start(self) -> None:
        if not self.api_key:
            self.logger.error("[USER_STREAM] Cannot start PositionStream: API key is empty")
            return
        if self._task is not None and not self._task.done():
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._connection_loop(), name="binance_user_position_stream")

    async def stop(self) -> None:
        self._stop.set()
        self._connected = False
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._task
        self._task = None

    async def _connection_loop(self) -> None:
        backoff = 1.0
        while not self._stop.is_set():
            connector = aiohttp.TCPConnector(family=socket.AF_INET, ttl_dns_cache=300)
            session = aiohttp.ClientSession(connector=connector)
            listen_mgr = BinanceListenKeyManager(self.api_key, session, base_url=self.base_rest_url)
            try:
                listen_key = await listen_mgr.create()
                listen_mgr.start_keepalive()
                ws_url = f"{self.WS_BASE}/{listen_key}"
                async with session.ws_connect(ws_url, autoping=True, heartbeat=15.0, receive_timeout=45.0) as ws:
                    self._connected = True
                    backoff = 1.0
                    self.logger.info("[USER_STREAM] Connected to Binance Futures User Data Stream (ACCOUNT_UPDATE)")
                    if self.on_connected_sync is not None:
                        try:
                            res = self.on_connected_sync()
                            if inspect.isawaitable(res):
                                await res
                        except Exception as exc:
                            self.logger.warning(f"[USER_STREAM] Connect REST sync error: {exc}")

                    async for msg in ws:
                        if self._stop.is_set():
                            break
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            try:
                                payload = json.loads(msg.data)
                            except Exception:
                                continue
                            if payload.get("e") == "listenKeyExpired":
                                self.logger.warning("[USER_STREAM] listenKeyExpired -> reconnecting")
                                break
                            await self.dispatch_payload(payload)
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.logger.warning(f"[USER_STREAM] Disconnected ({exc}); reconnecting in {backoff:.1f}s")
            finally:
                self._connected = False
                await listen_mgr.stop()
                if not session.closed:
                    with contextlib.suppress(Exception):
                        await session.close()
            if not self._stop.is_set():
                await asyncio.sleep(backoff)
                backoff = min(20.0, backoff * 1.7)
