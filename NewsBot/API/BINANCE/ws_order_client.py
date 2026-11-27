# Path: NewsBot/API/BINANCE/ws_order_client.py
# Role: Сверхбыстрый Binance Futures WebSocket API клиент (order.place, TCP_NODELAY, HMAC/Ed25519)

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import hmac
import os
import socket
import time
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Optional

import aiohttp

from NewsBot.API.BINANCE.rest_client import BinanceFuturesConfig
from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.fast_json import dumps_json_str, loads_json
from NewsBot.CORE.models import OrderKind, SideType
from NewsBot.INGESTION.base_feed import is_placeholder_secret

try:
    from cryptography.hazmat.primitives.serialization import load_pem_private_key as _load_pem_key  # type: ignore[import-not-found]
except ImportError:
    _load_pem_key = None

WsSendFn = Callable[[Dict[str, Any]], Awaitable[Dict[str, Any]]]


class BinanceFuturesWsOrderClient:
    """
    Постоянный full-duplex WebSocket API клиент для отправки ордеров в Hot Path:
    - адрес wss://ws-fapi.binance.com/ws-fapi/v1, метод order.place;
    - IPv4 + протокольный ping + автоматический реконнект;
    - подпись HMAC-SHA256 или Ed25519 (если задан ed25519_key_path и установлен cryptography);
    - поддерживает инъекцию send_fn для детерминированных юнит-тестов.
    """

    def __init__(
        self,
        cfg: BinanceFuturesConfig,
        api_key_name: str,
        api_secret_name: str,
        ed25519_key_path_env: Optional[str] = None,
        api_key: Optional[str] = None,
        api_secret: Optional[str] = None,
        send_fn: Optional[WsSendFn] = None,
    ):
        self.cfg = cfg
        self.api_key_name = api_key_name.strip()
        self.api_secret_name = api_secret_name.strip()
        self.api_key: str = api_key if api_key is not None else os.environ.get(self.api_key_name, "")
        self.api_secret: str = api_secret if api_secret is not None else os.environ.get(self.api_secret_name, "")
        self._send_fn = send_fn
        self.logger = UnifiedLogger("BinanceWsOrderAPI")

        self._ed25519_key: Any = None
        if ed25519_key_path_env:
            key_path_str = os.environ.get(ed25519_key_path_env.strip(), "").strip()
            if key_path_str and Path(key_path_str).exists() and _load_pem_key is not None:
                self._ed25519_key = _load_pem_key(Path(key_path_str).read_bytes(), password=None)

        self._session: Optional[aiohttp.ClientSession] = None
        self._ws: Optional[aiohttp.ClientWebSocketResponse] = None
        self._reader_task: Optional[asyncio.Task[None]] = None
        self._stop = asyncio.Event()
        self._pending: Dict[str, asyncio.Future[Dict[str, Any]]] = {}
        self._req_seq: int = 0

    @property
    def is_connected(self) -> bool:
        if self._send_fn is not None:
            return True
        return self._ws is not None and not self._ws.closed

    def _sign_params(self, params: Dict[str, Any]) -> str:
        # Binance WS API требует алфавитную сортировку параметров перед подписью
        payload = "&".join(f"{k}={params[k]}" for k in sorted(params.keys()))
        if self._ed25519_key is not None:
            sig_bytes = self._ed25519_key.sign(payload.encode("ascii"))
            return base64.b64encode(sig_bytes).decode("ascii")
        return hmac.new(self.api_secret.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).hexdigest()

    def build_order_place_request(
        self,
        symbol: str,
        side: str,
        position_side: SideType,
        order_type: OrderKind,
        qty_str: str,
        limit_price_str: Optional[str] = None,
        timestamp_ms: Optional[int] = None,
    ) -> Dict[str, Any]:
        self._req_seq += 1
        ts = int(timestamp_ms) if timestamp_ms is not None else int((time.time() - self.cfg.time_slack_sec) * 1000)
        req_id = f"nb_{ts}_{self._req_seq}"
        params: Dict[str, Any] = {
            "apiKey": self.api_key,
            "symbol": symbol.upper(),
            "side": side.upper(),
            "positionSide": position_side,
            "quantity": qty_str,
            "newOrderRespType": "RESULT",
            "recvWindow": self.cfg.recv_window_ms,
            "timestamp": ts,
        }
        if order_type == "LIMIT_IOC":
            if not limit_price_str:
                raise ValueError("limit_price_str is required for LIMIT_IOC order")
            params["type"] = "LIMIT"
            params["timeInForce"] = "IOC"
            params["price"] = limit_price_str
        else:
            params["type"] = "MARKET"
        params["signature"] = self._sign_params(params)
        return {"id": req_id, "method": "order.place", "params": params}

    async def start(self) -> None:
        if not self.cfg.use_ws_order_api or self.cfg.dry_run or self._send_fn is not None:
            return
        if is_placeholder_secret(self.api_key) or is_placeholder_secret(self.api_secret):
            self.logger.warning("[WS_FAPI] API keys are placeholders; WS order socket will not connect.")
            return
        if self._reader_task is not None and not self._reader_task.done():
            return
        self._stop.clear()
        self._reader_task = asyncio.create_task(self._connection_loop(), name="binance_ws_fapi_orders")

    async def stop(self) -> None:
        self._stop.set()
        if self._ws is not None and not self._ws.closed:
            with contextlib.suppress(Exception):
                await self._ws.close()
        if self._reader_task is not None:
            self._reader_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._reader_task
            self._reader_task = None
        if self._session is not None and not self._session.closed:
            with contextlib.suppress(Exception):
                await self._session.close()
        self._session = None
        self._ws = None
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(RuntimeError("WS order client stopped"))
        self._pending.clear()

    async def _connection_loop(self) -> None:
        connector = aiohttp.TCPConnector(family=socket.AF_INET, ttl_dns_cache=300)
        self._session = aiohttp.ClientSession(connector=connector)
        while not self._stop.is_set():
            try:
                async with self._session.ws_connect(
                    self.cfg.ws_fapi_url,
                    autoping=True,
                    heartbeat=self.cfg.ws_ping_sec,
                    receive_timeout=self.cfg.ws_ping_sec * 3.0,
                ) as ws:
                    self._ws = ws
                    self.logger.info(f"[WS_FAPI] Connected to {self.cfg.ws_fapi_url}")
                    async for msg in ws:
                        if self._stop.is_set():
                            break
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            data = loads_json(msg.data)
                            if isinstance(data, dict) and "id" in data:
                                fut = self._pending.pop(str(data["id"]), None)
                                if fut is not None and not fut.done():
                                    fut.set_result(data)
                        elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED):
                            break
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.logger.warning(f"[WS_FAPI] Reconnecting in 1.5s: {exc}")
                self._ws = None
                await asyncio.sleep(1.5)
        self._ws = None

    async def place_hedge_order(
        self,
        symbol: str,
        side: str,
        position_side: SideType,
        order_type: OrderKind,
        qty_str: str,
        limit_price_str: Optional[str] = None,
    ) -> Dict[str, Any]:
        req = self.build_order_place_request(
            symbol=symbol,
            side=side,
            position_side=position_side,
            order_type=order_type,
            qty_str=qty_str,
            limit_price_str=limit_price_str,
        )
        if self._send_fn is not None:
            resp = await self._send_fn(req)
        else:
            if self._ws is None or self._ws.closed:
                raise RuntimeError("Binance WS order socket is not connected")
            loop = asyncio.get_running_loop()
            fut: asyncio.Future[Dict[str, Any]] = loop.create_future()
            req_id = str(req["id"])
            self._pending[req_id] = fut
            try:
                await self._ws.send_str(dumps_json_str(req))
                resp = await asyncio.wait_for(fut, timeout=self.cfg.ws_order_timeout_sec)
            finally:
                self._pending.pop(req_id, None)

        status = int(resp.get("status", 200))
        if status >= 400 or "error" in resp:
            raise RuntimeError(f"Binance WS API error {status}: {resp.get('error')}")
        result = resp.get("result")
        return result if isinstance(result, dict) else resp
