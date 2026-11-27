# Path: NewsBot/TELEMETRY/zmq_publisher.py
# Role: Неблокирующий ZeroMQ PUB сокет Hot Path (ZMQ_NOBLOCK + SNDHWM, без влияния на торговлю)

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Dict, Optional

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.fast_json import dumps_json_bytes

try:
    import zmq as _zmq
except ImportError:
    _zmq = None


@dataclass(frozen=True, slots=True)
class TelemetryZmqConfig:
    enabled: bool
    bind_endpoint: str
    sndhwm: int

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "TelemetryZmqConfig":
        return cls(
            enabled=bool(raw["enabled"]),
            bind_endpoint=str(raw["bind_endpoint"]).strip(),
            sndhwm=int(raw["sndhwm"]),
        )


class NoopTelemetryPublisher:
    """Нулевая заглушка при отключённом ZMQ или отсутствии pyzmq."""

    def publish(self, topic: str, payload: Dict[str, Any]) -> bool:
        return False

    def close(self) -> None:
        return


class ZmqTelemetryPublisher:
    """
    Отвязывает Cold Path аналитику от боевого Hot Path:
    - отправляет сообщения строго с флагом ZMQ_NOBLOCK;
    - если NewsAnalytics не запущен или завис, пакеты тихо сбрасываются за микросекунды.
    """

    def __init__(self, cfg: TelemetryZmqConfig):
        self.cfg = cfg
        self.logger = UnifiedLogger("ZmqTelemetryPub")
        self._ctx: Any = None
        self._sock: Any = None
        self.published_count: int = 0
        self.dropped_count: int = 0

        if cfg.enabled and _zmq is not None:
            try:
                self._ctx = _zmq.Context.instance()
                self._sock = self._ctx.socket(_zmq.PUB)
                self._sock.setsockopt(_zmq.SNDHWM, max(100, cfg.sndhwm))
                self._sock.setsockopt(_zmq.LINGER, 0)
                self._sock.bind(cfg.bind_endpoint)
                self.logger.info(f"[ZMQ_PUB] Bound on {cfg.bind_endpoint} (sndhwm={cfg.sndhwm})")
            except Exception as exc:
                self.logger.warning(f"[ZMQ_PUB] Failed to bind {cfg.bind_endpoint}: {exc} (fallback to noop)")
                self.close()

    @property
    def is_active(self) -> bool:
        return self._sock is not None

    def publish(self, topic: str, payload: Dict[str, Any]) -> bool:
        if self._sock is None or _zmq is None:
            return False
        envelope = {
            "topic": topic,
            "pub_ts_ms": int(time.time() * 1000),
            "data": payload,
        }
        try:
            self._sock.send_multipart(
                [topic.encode("utf-8"), dumps_json_bytes(envelope)],
                flags=_zmq.NOBLOCK,
            )
            self.published_count += 1
            return True
        except Exception:
            self.dropped_count += 1
            return False

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close(linger=0)
            except Exception:
                pass
            self._sock = None
