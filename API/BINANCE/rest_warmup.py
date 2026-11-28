# Path: API/BINANCE/rest_warmup.py
# Role: Фоновый прогрев подписанной POST-сессии Binance Futures через официальный POST /fapi/v1/order/test

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Any, Optional

from NewsBot.c_log import UnifiedLogger
from NewsBot.INGESTION.base_feed import is_placeholder_secret


class BinancePostWarmupLoop:
    """
    Держит TCP/TLS + HMAC-SHA256 TRADE-маршрут POST /fapi/v1/order* постоянно горячим:
    - Использует официальный эндпоинт POST /fapi/v1/order/test (HTTP 200 {}, 0 ордеров, 0 списаний, 0 400-ошибок WAF);
    - Срабатывает ТОЛЬКО при простое POST-сессии >= rest_idle_warmup_sec и наличии реальных API-ключей;
    - Логирует 1 строку INFO на старте и уходит в DEBUG (0 спама).
    """

    def __init__(self, rest_client: Any):
        self.client = rest_client
        self.cfg = rest_client.cfg
        self.logger = UnifiedLogger("BinancePostWarmup")
        self._task: Optional[asyncio.Task[None]] = None
        self._stop = asyncio.Event()
        self.warmup_count: int = 0
        self.last_warmup_ms: Optional[float] = None

    def can_warmup(self) -> bool:
        if not self.cfg.rest_keepalive_enabled:
            return False
        if self.client._transport is not None or getattr(self.client, "_async_transport", None) is not None:
            return bool(self.client.api_key and self.client.api_secret)
        return (not is_placeholder_secret(self.client.api_key)) and (
            not is_placeholder_secret(self.client.api_secret)
        )

    async def warmup_once(self, force: bool = False) -> bool:
        if not self.can_warmup():
            return False
        idle_sec = time.monotonic() - float(self.client.last_post_mono)
        if not force and self.client.last_post_mono > 0.0 and idle_sec < self.cfg.rest_idle_warmup_sec:
            return False

        t0 = time.perf_counter()
        try:
            await self.client.post_warmup_test_async()
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.warmup_count += 1
            self.last_warmup_ms = round(elapsed_ms, 2)
            if self.warmup_count == 1:
                self.logger.info(
                    f"[POST_WARMUP] Binance signed POST session warm ({self.cfg.rest_warmup_endpoint}, "
                    f"{elapsed_ms:.1f}ms, interval={self.cfg.rest_keepalive_interval_sec:.0f}s)"
                )
            else:
                self.logger.debug(
                    f"[POST_WARMUP] Keep-alive OK ({self.cfg.rest_warmup_endpoint}, {elapsed_ms:.1f}ms, #{self.warmup_count})"
                )
            return True
        except Exception as exc:
            self.logger.warning(f"[POST_WARMUP] Warmup request failed ({type(exc).__name__}: {exc})")
            return False

    async def start(self) -> None:
        if not self.can_warmup():
            return
        if self._task is not None and not self._task.done():
            return
        self._stop.clear()
        await self.warmup_once(force=True)
        self._task = asyncio.create_task(self._loop(), name="binance_post_warmup")

    async def _loop(self) -> None:
        interval = max(5.0, float(self.cfg.rest_keepalive_interval_sec))
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=interval)
                break
            except asyncio.TimeoutError:
                await self.warmup_once(force=False)
            except asyncio.CancelledError:
                break

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        self._task = None
