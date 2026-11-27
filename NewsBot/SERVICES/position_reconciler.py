# Path: NewsBot/SERVICES/position_reconciler.py
# Role: Фоновый сервис сверки боевых позиций с Binance (детект ручного закрытия и сброс CFG/runtime в дефолт)

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
from typing import Any, Dict, Sequence

from NewsBot.c_log import UnifiedLogger


@dataclass(frozen=True, slots=True)
class PositionReconcileConfig:
    """Настройки фоновой сверки позиций с биржей Binance (строго вне Hot Path)."""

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
    Периодически (вне Hot Path) сверяет открытые позиции боевых слотов с Binance Futures:
    - обнаруживает ручное закрытие позиции в терминале Binance и мгновенно сбрасывает
      CFG/runtime/<slot>/<sym>.json до чистой дефолтной структуры (in_position=false, поля=null);
    - синхронизирует частичное ручное сокращение объёма;
    - подхватывает позиции, открытые вручную по символам вочлиста.
    """

    def __init__(self, cfg: PositionReconcileConfig, slots: Sequence[Any]):
        self.cfg = cfg
        self.slots = list(slots)
        self.logger = UnifiedLogger("PositionReconciler")
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if not self.cfg.enabled:
            return
        if self._task is not None and not self._task.done():
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._loop(), name="position_reconciliation_service")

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
                self.logger.warning(f"[RECONCILE][{slot.slot_id}] Ошибка сверки с биржей: {exc}")
        return changes

    async def _loop(self) -> None:
        while not self._stop.is_set():
            has_open = any(s.broker.open_positions_count() > 0 for s in self.slots)
            delay = self.cfg.active_poll_interval_sec if has_open else self.cfg.idle_poll_interval_sec
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=max(1.0, delay))
            if self._stop.is_set():
                break
            await self.reconcile_once()
