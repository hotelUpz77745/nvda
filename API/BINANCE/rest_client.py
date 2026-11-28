# Path: API/BINANCE/rest_client.py
# Role: Прогретый REST-адаптер Binance USD-M Futures (sync + async aiohttp TCP_NODELAY + POST /order/test warmup)

from __future__ import annotations

import hashlib
import hmac
import os
import socket
import time
import urllib.parse
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, List, Optional

import aiohttp
import requests

from API.BINANCE.rest_warmup import BinancePostWarmupLoop
from NewsBot.CORE.models import OrderKind, SideType
from NewsBot.CORE.spec_manager import format_decimal_str

HttpTransportFn = Callable[[str, str, Dict[str, str], Optional[Dict[str, Any]], float], Any]
AsyncHttpTransportFn = Callable[[str, str, Dict[str, str], Optional[Dict[str, Any]], float], Awaitable[Any]]


def make_nodelay_connector(limit: int = 16, keepalive_timeout: float = 60.0) -> aiohttp.TCPConnector:
    """Создаёт IPv4 aiohttp TCPConnector с keep-alive и DNS-кэшем для минимальной латентности."""
    return aiohttp.TCPConnector(
        family=socket.AF_INET,
        limit=limit,
        ttl_dns_cache=300,
        keepalive_timeout=keepalive_timeout,
        enable_cleanup_closed=True,
    )


def apply_tcp_nodelay(response: aiohttp.ClientResponse) -> None:
    """Включает TCP_NODELAY на активном сокете keep-alive соединения (если транспорт доступен)."""
    conn = getattr(response, "connection", None)
    transport = getattr(conn, "transport", None) if conn is not None else None
    sock = transport.get_extra_info("socket") if transport is not None else None
    if sock is not None:
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass


@dataclass(frozen=True, slots=True)
class BinanceFuturesConfig:
    """Строгая конфигурация Binance USD-M Futures из app.json['binance_futures']."""

    base_url: str
    ws_fapi_url: str
    use_ws_order_api: bool
    ws_order_timeout_sec: float
    ws_ping_sec: float
    recv_window_ms: int
    timeout_sec: float
    time_slack_sec: float
    api_rate_limit_sec: float
    taker_fee_rate: float
    rest_keepalive_enabled: bool = False
    rest_keepalive_interval_sec: float = 25.0
    rest_idle_warmup_sec: float = 20.0
    rest_warmup_endpoint: str = "/fapi/v1/order/test"
    rest_warmup_symbol: str = "BTCUSDT"

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "BinanceFuturesConfig":
        return cls(
            base_url=str(raw["base_url"]).rstrip("/"),
            ws_fapi_url=str(raw["ws_fapi_url"]).strip(),
            use_ws_order_api=bool(raw["use_ws_order_api"]),
            ws_order_timeout_sec=float(raw["ws_order_timeout_sec"]),
            ws_ping_sec=float(raw["ws_ping_sec"]),
            recv_window_ms=int(raw["recv_window_ms"]),
            timeout_sec=float(raw["timeout_sec"]),
            time_slack_sec=float(raw["time_slack_sec"]),
            api_rate_limit_sec=float(raw["api_rate_limit_sec"]),
            taker_fee_rate=float(raw["taker_fee_rate"]),
            rest_keepalive_enabled=bool(raw["rest_keepalive_enabled"]),
            rest_keepalive_interval_sec=float(raw["rest_keepalive_interval_sec"]),
            rest_idle_warmup_sec=float(raw["rest_idle_warmup_sec"]),
            rest_warmup_endpoint=str(raw["rest_warmup_endpoint"]).strip(),
            rest_warmup_symbol=str(raw["rest_warmup_symbol"]).upper().strip(),
        )


class BinanceFuturesRestClient:
    """
    Прогретый REST-клиент Binance USD-M Futures (HEDGE Mode):
    - sync requests.Session для фоновых GET (exchangeInfo, klines, account, prices_bulk);
    - persistent async aiohttp.ClientSession (IPv4 + TCP_NODELAY + keep-alive) для HFT POST ордеров;
    - официальный фоновый POST-прогрев через /fapi/v1/order/test (0 ордеров, HTTP 200 {}).
    """

    def __init__(
        self,
        cfg: BinanceFuturesConfig,
        api_key_name: str,
        api_secret_name: str,
        api_key: Optional[str] = None,
        api_secret: Optional[str] = None,
        transport: Optional[HttpTransportFn] = None,
        async_transport: Optional[AsyncHttpTransportFn] = None,
    ):
        self.cfg = cfg
        self.api_key_name = api_key_name.strip()
        self.api_secret_name = api_secret_name.strip()
        self.api_key: str = api_key if api_key is not None else os.environ.get(self.api_key_name, "")
        self.api_secret: str = api_secret if api_secret is not None else os.environ.get(self.api_secret_name, "")
        self._session = requests.Session()
        self._async_session: Optional[aiohttp.ClientSession] = None
        self._transport = transport
        self._async_transport = async_transport
        self._last_send_mono: float = 0.0
        self.last_post_mono: float = 0.0
        self.post_warmup = BinancePostWarmupLoop(self)

    def _prepare_signed(
        self,
        path: str,
        params: Optional[Dict[str, Any]],
        signed: bool,
    ) -> tuple[str, Dict[str, str], Dict[str, Any]]:
        safe_params: Dict[str, Any] = dict(params) if params else {}
        headers: Dict[str, str] = {}
        url = f"{self.cfg.base_url}{path}"
        if signed:
            if not self.api_key or not self.api_secret:
                raise RuntimeError(f"API credentials missing in env ({self.api_key_name} / {self.api_secret_name})")
            safe_params["timestamp"] = int((time.time() - self.cfg.time_slack_sec) * 1000)
            safe_params["recvWindow"] = self.cfg.recv_window_ms
            query = urllib.parse.urlencode(safe_params, safe=",")
            sig = hmac.new(self.api_secret.encode("utf-8"), query.encode("utf-8"), hashlib.sha256).hexdigest()
            safe_params["signature"] = sig
            headers["X-MBX-APIKEY"] = self.api_key
        return url, headers, safe_params

    def _default_transport(
        self,
        method: str,
        url: str,
        headers: Dict[str, str],
        params: Optional[Dict[str, Any]],
        timeout_sec: float,
    ) -> Any:
        resp = self._session.request(method=method, url=url, headers=headers, params=params, timeout=timeout_sec)
        if resp.status_code >= 400:
            raise RuntimeError(f"Binance API HTTP {resp.status_code}: {resp.text[:300]}")
        return resp.json()

    def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        signed: bool = False,
    ) -> Any:
        if self._transport is None and self.cfg.api_rate_limit_sec > 0.0:
            elapsed = time.monotonic() - self._last_send_mono
            if elapsed < self.cfg.api_rate_limit_sec:
                time.sleep(self.cfg.api_rate_limit_sec - elapsed)
            self._last_send_mono = time.monotonic()

        url, headers, safe_params = self._prepare_signed(path, params, signed)
        fn = self._transport if self._transport is not None else self._default_transport
        if method.upper() == "POST":
            self.last_post_mono = time.monotonic()
        return fn(method.upper(), url, headers, safe_params, self.cfg.timeout_sec)

    async def _get_async_session(self) -> aiohttp.ClientSession:
        if self._async_session is None or self._async_session.closed:
            self._async_session = aiohttp.ClientSession(
                connector=make_nodelay_connector(limit=16, keepalive_timeout=60.0),
                timeout=aiohttp.ClientTimeout(total=self.cfg.timeout_sec),
            )
        return self._async_session

    async def _request_async(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        signed: bool = False,
    ) -> Any:
        url, headers, safe_params = self._prepare_signed(path, params, signed)
        method_u = method.upper()
        if method_u == "POST":
            self.last_post_mono = time.monotonic()
        if self._async_transport is not None:
            return await self._async_transport(method_u, url, headers, safe_params, self.cfg.timeout_sec)
        if self._transport is not None:
            return self._transport(method_u, url, headers, safe_params, self.cfg.timeout_sec)

        session = await self._get_async_session()
        async with session.request(method_u, url, headers=headers, params=safe_params) as resp:
            apply_tcp_nodelay(resp)
            if resp.status >= 400:
                txt = await resp.text()
                raise RuntimeError(f"Binance API HTTP {resp.status}: {txt[:300]}")
            return await resp.json()

    async def post_warmup_test_async(self) -> Dict[str, Any]:
        """Официальный подписанный POST /fapi/v1/order/test (HTTP 200 {}, не создаёт ордер, держит POST TLS горячим)."""
        params: Dict[str, Any] = {
            "symbol": self.cfg.rest_warmup_symbol,
            "side": "BUY",
            "positionSide": "LONG",
            "type": "MARKET",
            "quantity": "0.001",
        }
        data = await self._request_async("POST", self.cfg.rest_warmup_endpoint, params=params, signed=True)
        return data if isinstance(data, dict) else {}

    async def start_post_warmup(self) -> None:
        await self.post_warmup.start()

    async def aclose(self) -> None:
        await self.post_warmup.stop()
        if self._async_session is not None and not self._async_session.closed:
            await self._async_session.close()
        self._async_session = None

    def warm_ping(self) -> bool:
        try:
            self._request("GET", "/fapi/v1/ping", signed=False)
            return True
        except Exception:
            return False

    def get_exchange_info(self) -> Dict[str, Any]:
        return self._request("GET", "/fapi/v1/exchangeInfo", signed=False)

    def get_exchange_instruments(self) -> List[Dict[str, Any]]:
        payload = self.get_exchange_info()
        symbols = payload.get("symbols") if isinstance(payload, dict) else None
        if not isinstance(symbols, list):
            return []
        return [row for row in symbols if isinstance(row, dict) and isinstance(row.get("symbol"), str)]

    def get_klines(
        self,
        symbol: str,
        interval: str,
        start_time_ms: Optional[int] = None,
        end_time_ms: Optional[int] = None,
        limit: int = 100,
    ) -> List[List[Any]]:
        params: Dict[str, Any] = {
            "symbol": symbol.upper().strip(),
            "interval": str(interval).strip(),
            "limit": int(limit),
        }
        if start_time_ms is not None:
            params["startTime"] = int(start_time_ms)
        if end_time_ms is not None:
            params["endTime"] = int(end_time_ms)
        data = self._request("GET", "/fapi/v1/klines", params=params, signed=False)
        return data if isinstance(data, list) else []

    def get_agg_trades(
        self,
        symbol: str,
        start_time_ms: Optional[int] = None,
        end_time_ms: Optional[int] = None,
        from_id: Optional[int] = None,
        limit: int = 1000,
    ) -> List[Dict[str, Any]]:
        params: Dict[str, Any] = {
            "symbol": symbol.upper().strip(),
            "limit": min(1000, max(1, int(limit))),
        }
        if from_id is not None:
            params["fromId"] = int(from_id)
        else:
            if start_time_ms is not None:
                params["startTime"] = int(start_time_ms)
            if end_time_ms is not None:
                params["endTime"] = int(end_time_ms)
        data = self._request("GET", "/fapi/v1/aggTrades", params=params, signed=False)
        return [row for row in data if isinstance(row, dict)] if isinstance(data, list) else []

    def get_all_ticker_prices(self) -> List[Dict[str, Any]]:
        data = self._request("GET", "/fapi/v1/ticker/price", signed=False)
        return [row for row in data if isinstance(row, dict)] if isinstance(data, list) else []

    def get_prices_bulk(self, symbols: List[str] | tuple[str, ...]) -> Dict[str, float]:
        wanted = {str(s).upper().strip() for s in symbols if isinstance(s, str) and s.strip()}
        if not wanted:
            return {}
        out: Dict[str, float] = {}
        for row in self.get_all_ticker_prices():
            sym = str(row.get("symbol", "")).upper().strip()
            if sym in wanted:
                try:
                    px = float(row.get("price", 0.0) or 0.0)
                    if px > 0.0:
                        out[sym] = px
                except (TypeError, ValueError):
                    continue
        return out

    def fetch_account_info(self) -> Dict[str, Any]:
        return self._request("GET", "/fapi/v2/account", signed=True)

    @staticmethod
    def _build_hedge_order_params(
        symbol: str,
        side: str,
        position_side: SideType,
        order_type: OrderKind,
        qty_str: str,
        limit_price_str: Optional[str],
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {
            "symbol": symbol.upper(),
            "side": side.upper(),
            "positionSide": position_side,
            "quantity": qty_str,
            "newOrderRespType": "RESULT",
        }
        if order_type == "LIMIT_IOC":
            if not limit_price_str:
                raise ValueError("limit_price_str is required for LIMIT_IOC order")
            params["type"] = "LIMIT"
            params["timeInForce"] = "IOC"
            params["price"] = limit_price_str
        else:
            params["type"] = "MARKET"
        return params

    def place_hedge_order(
        self,
        symbol: str,
        side: str,
        position_side: SideType,
        order_type: OrderKind,
        qty_str: str,
        limit_price_str: Optional[str] = None,
    ) -> Dict[str, Any]:
        params = self._build_hedge_order_params(symbol, side, position_side, order_type, qty_str, limit_price_str)
        return self._request("POST", "/fapi/v1/order", params=params, signed=True)

    async def place_hedge_order_async(
        self,
        symbol: str,
        side: str,
        position_side: SideType,
        order_type: OrderKind,
        qty_str: str,
        limit_price_str: Optional[str] = None,
    ) -> Dict[str, Any]:
        params = self._build_hedge_order_params(symbol, side, position_side, order_type, qty_str, limit_price_str)
        data = await self._request_async("POST", "/fapi/v1/order", params=params, signed=True)
        return data if isinstance(data, dict) else {}

    def place_hedge_market_order(self, symbol: str, side: str, position_side: SideType, qty: float) -> Dict[str, Any]:
        return self.place_hedge_order(
            symbol=symbol,
            side=side,
            position_side=position_side,
            order_type="MARKET",
            qty_str=format_decimal_str(abs(qty)),
        )
