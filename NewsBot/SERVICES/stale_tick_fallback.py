# Path: NewsBot/SERVICES/stale_tick_fallback.py
# Role: Контроль тишины стрима цен (ERROR >= 60с) + аккуратный REST fallback без маскировки мёртвого стрима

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
    stream_silence_error_sec: float
    poll_interval_sec: float
    open_positions_only: bool

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "StaleTickFallbackConfig":
        return cls(
            enabled=bool(raw["enabled"]),
            stale_threshold_sec=float(raw["stale_threshold_sec"]),
            stream_silence_error_sec=float(raw["stream_silence_error_sec"]),
            poll_interval_sec=float(raw["poll_interval_sec"]),
            open_positions_only=bool(raw["open_positions_only"]),
        )


class StaleTickRestFallback:
    """
    Двойной предохранитель актуальности цен (строго вне Hot Path):
    1. Раздельно отслеживает реальные тики стрима (`_last_stream_tick_mono`) и REST-фоллбек (`_last_rest_fetch_mono`):
       если стрим цен молчит >= stream_silence_error_sec (60с) — ВСЕГДА пишет ERROR в лог,
       даже если REST fallback подтянул резервную цену!
    2. Аккуратно (один оптовый REST-запрос с троттлингом) обновляет цену для виртуальных SL/Trailing/MaxHold.
    """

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
        self._start_mono: float = self._now_fn()
        self._last_stream_tick_mono: Dict[str, float] = {}
        self._last_rest_fetch_mono: Dict[str, float] = {}
        self._last_error_log_mono: float = 0.0
        self.fallback_fetches: int = 0
        self.stream_silence_errors: int = 0

    def record_tick(self, symbol: str) -> None:
        """Фиксирует ТОЛЬКО живой тик из WS/IPC стрима цен (REST fallback сюда не пишет!)."""
        self._last_stream_tick_mono[symbol.upper().strip()] = self._now_fn()

    async def start(self) -> None:
        if not self.cfg.enabled:
            return
        if self._task is not None and not self._task.done():
            return
        self._start_mono = self._now_fn()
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

    def _stream_age_sec(self, sym: str, now: float) -> float:
        last = self._last_stream_tick_mono.get(sym)
        return (now - last) if last is not None else (now - self._start_mono)

    async def check_once(self) -> Dict[str, float]:
        if not self.cfg.enabled:
            return {}
        now = self._now_fn()
        candidates = self._collect_candidates()
        if not candidates:
            return {}

        # 1. Обязательная диагностика тишины живого стрима (>= 60с -> ERROR, даже при работе REST!)
        crit_silent = [
            s for s in candidates if self._stream_age_sec(s, now) >= self.cfg.stream_silence_error_sec
        ]
        if crit_silent and (self._last_error_log_mono == 0.0 or (now - self._last_error_log_mono) >= self.cfg.stream_silence_error_sec):
            self._last_error_log_mono = now
            self.stream_silence_errors += 1
            max_age = max(self._stream_age_sec(s, now) for s in crit_silent)
            self.logger.error(
                f"[PRICE_STREAM_SILENCE] Стрим цен не отдаёт тики >= {self.cfg.stream_silence_error_sec:.0f}с "
                f"(макс. тишина {max_age:.1f}с) по {len(crit_silent)} тикерам: {crit_silent[:10]}!"
            )

        # 2. Аккуратный REST fallback только по протухшим символам (троттлинг по _last_rest_fetch_mono)
        stale: List[str] = []
        for s in candidates:
            stream_stale = self._stream_age_sec(s, now) >= self.cfg.stale_threshold_sec
            last_rest = self._last_rest_fetch_mono.get(s)
            rest_ready = (last_rest is None) or ((now - last_rest) >= self.cfg.stale_threshold_sec)
            if stream_stale and rest_ready:
                stale.append(s)

        if not stale:
            return {}
        prices = await asyncio.to_thread(self._prices_fetcher, stale)
        if not prices:
            self.logger.warning(f"[STALE_FALLBACK] REST fallback вернул пустые цены для {stale[:10]}")
            return {}

        self.fallback_fetches += 1
        now_ms = int(time.time() * 1000)
        refreshed: Dict[str, float] = {}
        fetch_mono = self._now_fn()
        for sym, raw_px in prices.items():
            px = float(raw_px)
            if px <= 0.0:
                continue
            sym_u = sym.upper().strip()
            refreshed[sym_u] = px
            # ВАЖНО: обновляем ТОЛЬКО _last_rest_fetch_mono, НЕ затирая _last_stream_tick_mono!
            self._last_rest_fetch_mono[sym_u] = fetch_mono
            for slot in getattr(self.runtime, "slots", []):
                if sym_u in slot.passport.symbols or slot.broker.has_open_position(sym_u):
                    slot.broker.on_price_tick(sym_u, px, now_ms)
        if refreshed and hasattr(self.runtime, "game_loop_step"):
            self.runtime.game_loop_step(now_ms=now_ms)
        return refreshed
