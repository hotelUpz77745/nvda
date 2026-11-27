# Path: NewsBot/SERVICES/watchdog_service.py
# Role: Watchdog + Telegram Heartbeat (контроль лупы, WS стакана, тишины новостных фидов и IPC failover)

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional

from NewsBot.c_log import UnifiedLogger


@dataclass(frozen=True, slots=True)
class WatchdogConfig:
    enabled: bool
    loop_timeout_sec: float
    ws_silence_timeout_sec: float
    feed_silence_timeout_sec: float
    check_interval_sec: float
    heartbeat_interval_sec: float
    heartbeat_autodelete_sec: float
    notify_role_switch: bool

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "WatchdogConfig":
        return cls(
            enabled=bool(raw["enabled"]),
            loop_timeout_sec=float(raw["loop_timeout_sec"]),
            ws_silence_timeout_sec=float(raw["ws_silence_timeout_sec"]),
            feed_silence_timeout_sec=float(raw["feed_silence_timeout_sec"]),
            check_interval_sec=float(raw["check_interval_sec"]),
            heartbeat_interval_sec=float(raw["heartbeat_interval_sec"]),
            heartbeat_autodelete_sec=float(raw["heartbeat_autodelete_sec"]),
            notify_role_switch=bool(raw["notify_role_switch"]),
        )


class NewsWatchdogService:
    """Контроллер жизнеспособности NewsBot / NewsPaper (лупа + стакан + новостные фиды + IPC + Heartbeat)."""

    def __init__(
        self,
        cfg: WatchdogConfig,
        runtime: Any,
        now_fn: Callable[[], float] = time.monotonic,
    ):
        self.logger = UnifiedLogger("NewsWatchdog")
        self.cfg = cfg
        self.runtime = runtime
        self._now_fn = now_fn

        now = self._now_fn()
        self._task: Optional[asyncio.Task[None]] = None
        self._last_loop_beat: float = now
        self._last_tick_mono: float = now
        self._last_news_mono: float = now
        self._loop_frozen_alerted: bool = False
        self._ws_silent_alerted: bool = False
        self._feed_silent_alerted: bool = False
        self._last_ipc_role: Optional[str] = None
        self._last_heartbeat_mono: float = 0.0

    def beat_game_loop(self) -> None:
        self._last_loop_beat = self._now_fn()

    def record_price_tick(self) -> None:
        self._last_tick_mono = self._now_fn()

    def record_news_event(self) -> None:
        self._last_news_mono = self._now_fn()

    @property
    def loop_age_sec(self) -> float:
        return max(0.0, self._now_fn() - self._last_loop_beat)

    async def start(self) -> None:
        if not self.cfg.enabled:
            return
        if self._task is not None and not self._task.done():
            return
        now = self._now_fn()
        self._last_loop_beat = now
        self._last_tick_mono = now
        self._last_news_mono = now
        self._last_heartbeat_mono = 0.0
        self._task = asyncio.create_task(self._loop(), name="news_watchdog")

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
                self.logger.error(f"[WATCHDOG] Error: {exc}")
            await asyncio.sleep(self.cfg.check_interval_sec)

    def _notify(self, html_text: str) -> None:
        if hasattr(self.runtime, "_dispatch_tg_alert"):
            self.runtime._dispatch_tg_alert(html_text)

    async def check_once(self) -> Dict[str, Any]:
        events: Dict[str, Any] = {}
        if not self.cfg.enabled:
            return events

        now = self._now_fn()
        label = f"{self.runtime.app_cfg['app']['name']} [{getattr(self.runtime, 'mode', 'PROD')}]"

        # 1. Зависание игровой лупы
        loop_diff = max(0.0, now - self._last_loop_beat)
        if loop_diff > self.cfg.loop_timeout_sec:
            if not self._loop_frozen_alerted:
                self._loop_frozen_alerted = True
                events["loop_frozen"] = True
                self._notify(f"🚨 <b>[WATCHDOG] Зависание лупы {label}!</b> ({int(loop_diff)}с)")
        elif self._loop_frozen_alerted:
            self._loop_frozen_alerted = False
            events["loop_recovered"] = True
            self._notify(f"✅ <b>[WATCHDOG] Лупа {label} восстановилась.</b>")

        # 2. Тишина рыночного WS/IPC
        ws_diff = max(0.0, now - self._last_tick_mono)
        if ws_diff > self.cfg.ws_silence_timeout_sec:
            if not self._ws_silent_alerted:
                self._ws_silent_alerted = True
                events["ws_silent"] = True
                self._notify(f"⚠️ <b>[WATCHDOG] Стрим стакана {label} молчит {int(ws_diff)}с!</b>")
        elif self._ws_silent_alerted:
            self._ws_silent_alerted = False
            events["ws_recovered"] = True
            self._notify(f"✅ <b>[WATCHDOG] Стрим стакана {label} восстановлен.</b>")

        # 3. Тишина новостных фидов
        feed_diff = max(0.0, now - self._last_news_mono)
        if feed_diff > self.cfg.feed_silence_timeout_sec:
            if not self._feed_silent_alerted:
                self._feed_silent_alerted = True
                events["feed_silent"] = True
                self._notify(f"⚠️ <b>[WATCHDOG] Новостные фиды {label} молчат {int(feed_diff)}с!</b>")
        elif self._feed_silent_alerted:
            self._feed_silent_alerted = False
            events["feed_recovered"] = True

        # 4. Переключение IPC MASTER <-> SLAVE
        hub = getattr(self.runtime, "market_hub", None)
        if self.cfg.notify_role_switch and hub is not None and hub.ready.is_set():
            cur_role = str(hub.role)
            if self._last_ipc_role is not None and cur_role != self._last_ipc_role:
                events["role_switch"] = f"{self._last_ipc_role}->{cur_role}"
                self._notify(f"🔄 <b>[IPC FAILOVER] {label}:</b> <code>{self._last_ipc_role}</code> → <b>{cur_role}</b>")
            self._last_ipc_role = cur_role

        # 5. Тихий Heartbeat в Telegram
        tg = getattr(self.runtime, "tg_adapter", None)
        if (
            tg is not None
            and self.cfg.heartbeat_interval_sec > 0.0
            and (self._last_heartbeat_mono == 0.0 or (now - self._last_heartbeat_mono) >= self.cfg.heartbeat_interval_sec)
        ):
            self._last_heartbeat_mono = now
            events["heartbeat"] = True
            state_tag = "PAUSED" if getattr(self.runtime, "is_paused", False) else "RUNNING"
            ipc_role = str(hub.role) if hub is not None else "N/A"
            open_cnt = sum(s.broker.open_positions_count() for s in getattr(self.runtime, "slots", []))
            await tg.send_or_update_heartbeat(
                server_name=label,
                autodelete_sec=self.cfg.heartbeat_autodelete_sec,
                status_line=f"State: <b>{state_tag}</b> | IPC: <code>{ipc_role}</code> | Open: <code>{open_cnt}</code>",
            )
        return events
