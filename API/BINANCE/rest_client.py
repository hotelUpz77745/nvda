# Path: API/BINANCE/rest_client.py
# Role: Прогретый REST-адаптер Binance USD-M Futures (HEDGE Mode, LIMIT IOC + MARKET, HMAC-SHA256)

from __future__ import annotations

import hashlib
import hmac
import os
import time
import urllib.parse
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

import requests

from NewsBot.CORE.models import OrderKind, SideType
from NewsBot.CORE.spec_manager import format_decimal_str

HttpTransportFn = Callable[[str, str, Dict[str, str], Optional[Dict[str, Any]], float], Any]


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
    dry_run: bool
    taker_fee_rate: float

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
            dry_run=bool(raw["dry_run"]),
            taker_fee_rate=float(raw["taker_fee_rate"]),
        )


class BinanceFuturesRestClient:
    """
    Прогретый REST-клиент Binance USD-M Futures (HEDGE Mode):
    - основной канал для exchangeInfo / account / prices_bulk и резервный канал для ордеров;
    - поддерживает HEDGE MARKET и HEDGE LIMIT IOC (с жестким price_cap);
    - keep-alive сессия с возможностью периодического прогрева /fapi/v1/ping.
    """

    def __init__(
        self,
        cfg: BinanceFuturesConfig,
        api_key_name: str,
        api_secret_name: str,
        api_key: Optional[str] = None,
        api_secret: Optional[str] = None,
        transport: Optional[HttpTransportFn] = None,
    ):
        self.cfg = cfg
        self.api_key_name = api_key_name.strip()
        self.api_secret_name = api_secret_name.strip()
        self.api_key: str = api_key if api_key is not None else os.environ.get(self.api_key_name, "")
        self.api_secret: str = api_secret if api_secret is not None else os.environ.get(self.api_secret_name, "")
        self._session = requests.Session()
        self._transport = transport
        self._last_send_mono: float = 0.0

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

        fn = self._transport if self._transport is not None else self._default_transport
        return fn(method.upper(), url, headers, safe_params, self.cfg.timeout_sec)

    def warm_ping(self) -> bool:
        """Прогрев TCP/TLS keep-alive окна сокета."""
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
        """GET /fapi/v1/klines (для фонового расчёта ATR и исторического новостного бэктеста)."""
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
        """GET /fapi/v1/aggTrades (реальные тиковые сделки Binance Futures для точного бэктеста)."""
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

    def place_hedge_order(
        self,
        symbol: str,
        side: str,
        position_side: SideType,
        order_type: OrderKind,
        qty_str: str,
        limit_price_str: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Размещает ордер в HEDGE Mode: LIMIT+IOC (с price_cap) либо MARKET."""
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
        return self._request("POST", "/fapi/v1/order", params=params, signed=True)

    def place_hedge_market_order(self, symbol: str, side: str, position_side: SideType, qty: float) -> Dict[str, Any]:
        return self.place_hedge_order(
            symbol=symbol,
            side=side,
            position_side=position_side,
            order_type="MARKET",
            qty_str=format_decimal_str(abs(qty)),
        )
