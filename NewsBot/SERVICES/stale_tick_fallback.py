# Path: NewsBot/SERVICES/stale_tick_fallback.py
# Role: Stale-Tick REST Fallback — страховочная подтяжка цен при тишине WS > stale_threshold_sec (из CLAVA)

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence

from NewsBot.c_log import UnifiedLogger


@dataclass(frozen=True, slots=True)
class StaleTickFallbackConfig:
    enabled: bool
    stale_threshold_sec: float
    poll_interval_sec: float
    open_positions_only: bool

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "StaleTickFallbackConfig":
        return cls(
            enabled=bool(raw["enabled"]),
            stale_threshold_sec=float(raw["stale_threshold_sec"]),
            poll_interval_sec=float(raw["poll_interval_sec"]),
            open_positions_only=bool(raw["open_positions_only"]),
        )


class StaleTickRestFallback:
    """Страховочный REST-фоллбек актуальности цен для виртуальных SL/Trailing/MaxHold."""

    def __init__(
        self,
        cfg: StaleTickFallbackConfig,
        runtime: Any,
        prices_fetcher: Callable[[Sequence[str]], Dict[str, float]],
        now_fn: Callable[[], float] = time.monotonic,
    ):
        self.logger = UnifiedLogger("StaleTickFallback")
        self.cfg = cfg
        self.runtime = runtime
        self._prices_fetcher = prices_fetcher
        self._now_fn = now_fn
        self._task: Optional[asyncio.Task[None]] = None
        self._last_tick_mono: Dict[str, float] = {}
        self.fallback_fetches: int = 0

    def record_tick(self, symbol: str) -> None:
        self._last_tick_mono[symbol.upper().strip()] = self._now_fn()

    async def start(self) -> None:
        if not self.cfg.enabled:
            return
        if self._task is not None and not self._task.done():
            return
        self._task = asyncio.create_task(self._loop(), name="news_stale_tick_fallback")

    async def stop(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        self._task = None

    async def _loop(self) -> None:
        while True:
            try:
                await self.check_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.warning(f"[STALE_FALLBACK] Error: {exc}")
            await asyncio.sleep(self.cfg.poll_interval_sec)

    def _collect_candidates(self) -> List[str]:
        syms = set()
        for slot in getattr(self.runtime, "slots", []):
            if self.cfg.open_positions_only:
                syms.update(slot.broker.get_all_open_positions().keys())
            else:
                syms.update(slot.passport.symbols)
                syms.update(slot.broker.get_all_open_positions().keys())
        return sorted(s.upper().strip() for s in syms if s)

    async def check_once(self) -> Dict[str, float]:
        if not self.cfg.enabled:
            return {}
        now = self._now_fn()
        candidates = self._collect_candidates()
        if not candidates:
            return {}
        stale = [s for s in candidates if (s not in self._last_tick_mono or (now - self._last_tick_mono[s]) >= self.cfg.stale_threshold_sec)]
        if not stale:
            return {}
        prices = await asyncio.to_thread(self._prices_fetcher, stale)
        if not prices:
            return {}
        self.fallback_fetches += 1
        now_ms = int(time.time() * 1000)
        refreshed: Dict[str, float] = {}
        for sym, raw_px in prices.items():
            px = float(raw_px)
            if px <= 0.0:
                continue
            sym_u = sym.upper().strip()
            refreshed[sym_u] = px
            self._last_tick_mono[sym_u] = self._now_fn()
            for slot in getattr(self.runtime, "slots", []):
                if sym_u in slot.passport.symbols or slot.broker.has_open_position(sym_u):
                    slot.broker.on_price_tick(sym_u, px, now_ms)
        if refreshed and hasattr(self.runtime, "game_loop_step"):
            self.runtime.game_loop_step(now_ms=now_ms)
        return refreshed
