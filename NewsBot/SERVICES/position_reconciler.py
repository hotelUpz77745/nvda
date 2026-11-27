# Path: NewsBot/SERVICES/position_reconciler.py
# Role: Резервный REST-фоллбек сверки позиций (работает в паре с основным User Data Stream ACCOUNT_UPDATE)

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass
from typing import Any, Dict, Sequence

from NewsBot.c_log import UnifiedLogger


@dataclass(frozen=True, slots=True)
class PositionReconcileConfig:
    """Настройки страховочного REST-фоллбека сверки позиций с Binance (основной канал — User Data Stream)."""

    enabled: bool
    active_poll_interval_sec: float
    idle_poll_interval_sec: float
    notify_telegram: bool

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "PositionReconcileConfig":
        return cls(
            enabled=bool(raw["enabled"]),
            active_poll_interval_sec=float(raw["active_poll_interval_sec"]),
            idle_poll_interval_sec=float(raw["idle_poll_interval_sec"]),
            notify_telegram=bool(raw["notify_telegram"]),
        )


class PositionReconciliationService:
    """
    Страховочный REST-фоллбек сверки позиций (строго вне Hot Path):
    - Основной real-time парсер позиций — BinanceFuturesPositionStream (User Data Stream ACCOUNT_UPDATE);
    - Если User Data Stream активен — REST fallback срабатывает редко (раз в idle_poll_interval_sec) как страховка;
    - Если User Data Stream временно отвалился — переключается на частый опрос active_poll_interval_sec (5с),
      чтобы гарантированно поймать ручное закрытие и сбросить CFG/runtime/<slot>/<sym>.json до дефолта.
    """

    def __init__(self, cfg: PositionReconcileConfig, slots: Sequence[Any]):
        self.cfg = cfg
        self.slots = list(slots)
        self.logger = UnifiedLogger("PositionReconciler")
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._last_sync_mono: float = 0.0

    async def start(self) -> None:
        if not self.cfg.enabled:
            return
        if self._task is not None and not self._task.done():
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._loop(), name="position_reconciliation_fallback")

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        self._task = None

    async def reconcile_once(self) -> int:
        changes = 0
        for slot in self.slots:
            broker = slot.broker
            if not hasattr(broker, "reconcile_live_positions"):
                continue
            try:
                summary = await asyncio.to_thread(
                    broker.reconcile_live_positions,
                    slot.passport.symbols,
                    self.cfg.notify_telegram,
                )
                changes += (
                    len(summary.get("closed_externally", []))
                    + len(summary.get("qty_synced", []))
                    + len(summary.get("adopted", []))
                )
            except Exception as exc:
                self.logger.warning(f"[RECONCILE_FALLBACK][{slot.slot_id}] Ошибка REST-сверки: {exc}")
        self._last_sync_mono = time.monotonic()
        return changes

    async def _loop(self) -> None:
        while not self._stop.is_set():
            any_stream_down = any(
                getattr(s, "position_stream", None) is not None and not s.position_stream.is_connected
                for s in self.slots
            )
            has_open = any(s.broker.open_positions_count() > 0 for s in self.slots)
            # Если User Data Stream жив — REST fallback редкий (idle_poll_interval_sec); если упал — частый (active)
            delay = self.cfg.active_poll_interval_sec if (any_stream_down and has_open) else self.cfg.idle_poll_interval_sec
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=max(1.0, delay))
            if self._stop.is_set():
                break
            await self.reconcile_once()
