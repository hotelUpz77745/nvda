# Path: NewsAnalytics/main.py
# Role: Точка входа автономного Cold-Path сервиса NewsAnalytics (ZeroMQ SUB -> SQLite, запуск по требованию)

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any, Dict

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from NewsAnalytics.CORE.event_store import TelemetryEventStore
from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.fast_json import loads_json

try:
    import zmq as _zmq
except ImportError:
    _zmq = None


class NewsAnalyticsService:
    """Подписчик ZeroMQ SUB, записывающий телеметрию NewsBot и NewsPaper в SQLite."""

    def __init__(self, cfg: Dict[str, Any], base_dir: Path):
        self.cfg = cfg
        self.base_dir = Path(base_dir)
        self.logger = UnifiedLogger("NewsAnalyticsService")
        db_path = (self.base_dir / str(cfg["storage"]["sqlite_path"])).resolve()
        self.store = TelemetryEventStore(db_path=db_path)

    def run_forever(self) -> None:
        if _zmq is None:
            raise RuntimeError("pyzmq is required to run NewsAnalyticsService")
        sub_cfg = self.cfg["zmq_subscriber"]
        endpoints = [str(e) for e in sub_cfg["endpoints"]]
        topics = [str(t) for t in sub_cfg["topics"]]
        poll_ms = int(sub_cfg["poll_timeout_ms"])

        ctx = _zmq.Context.instance()
        sock = ctx.socket(_zmq.SUB)
        for ep in endpoints:
            sock.connect(ep)
        for tp in topics:
            sock.setsockopt_string(_zmq.SUBSCRIBE, tp)

        poller = _zmq.Poller()
        poller.register(sock, _zmq.POLLIN)
        self.logger.info(f"[COLD_PATH] Subscribed to {endpoints} | db={self.store.db_path}")

        try:
            while True:
                events = dict(poller.poll(poll_ms))
                if sock in events:
                    parts = sock.recv_multipart()
                    if len(parts) >= 2:
                        envelope = loads_json(parts[1])
                        if isinstance(envelope, dict):
                            self.store.insert_envelope(envelope)
        except KeyboardInterrupt:
            self.logger.info("[COLD_PATH] Stopped by Ctrl+C")
        finally:
            sock.close(linger=0)
            self.store.close()


def main() -> None:
    app_dir = Path(__file__).resolve().parent
    cfg = StrictConfigLoader.read_json(app_dir / "CFG" / "analytics.json")
    service = NewsAnalyticsService(cfg=cfg, base_dir=app_dir)
    if "--check" in sys.argv:
        service.store.close()
        return
    if "--report" in sys.argv:
        board = service.store.get_source_latency_leaderboard()
        print("Source Latency Leaderboard:", board)
        service.store.close()
        return
    service.run_forever()


if __name__ == "__main__":
    main()

# Примеры запуска:
# python NewsAnalytics/main.py --check   (проверка инициализации БД и конфига)
# python NewsAnalytics/main.py           (запуск on-demand сборщика ZMQ SUB -> SQLite)
# python NewsAnalytics/main.py --report  (вывод лидерборда скорости фидов)
