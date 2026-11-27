# Path: NewsAnalytics/CORE/event_store.py
# Role: SQLite-хранилище сырых событий, векторов задержек и отчёта скорости новостных источников

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any, Dict, List


class TelemetryEventStore:
    """
    Cold-Path хранилище в SQLite (запускается on-demand отдельно от Hot Path):
    - сохраняет каждое событие, топик, тикер, вердикт, вектор задержек;
    - формирует сводку скорости источников (source latency leaderboard) и датасет для дообучения моделей.
    """

    def __init__(self, db_path: Path):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path))
        self._init_schema()

    def _init_schema(self) -> None:
        cur = self._conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS telemetry_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                pub_ts_ms INTEGER NOT NULL,
                topic TEXT NOT NULL,
                event_id TEXT,
                source TEXT,
                symbol TEXT,
                side TEXT,
                status TEXT,
                internal_hot_path_ms REAL,
                feed_delivery_lag_ms REAL,
                payload_json TEXT NOT NULL
            )
            """
        )
        cur.execute("CREATE INDEX IF NOT EXISTS idx_tel_source ON telemetry_events(source)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_tel_symbol ON telemetry_events(symbol)")
        self._conn.commit()

    def insert_envelope(self, envelope: Dict[str, Any]) -> None:
        topic = str(envelope["topic"])
        pub_ts_ms = int(envelope["pub_ts_ms"])
        data = envelope["data"] if isinstance(envelope["data"], dict) else {}
        lat = data.get("latency") if isinstance(data.get("latency"), dict) else {}

        src_ts = lat.get("source_ts_ms")
        recv_ts = lat.get("recv_ts_ms")
        feed_lag = float(recv_ts - src_ts) if (src_ts is not None and recv_ts is not None) else None
        hot_ms = float(lat["internal_hot_path_ms"]) if lat.get("internal_hot_path_ms") is not None else None

        self._conn.execute(
            """
            INSERT INTO telemetry_events (
                pub_ts_ms, topic, event_id, source, symbol, side, status,
                internal_hot_path_ms, feed_delivery_lag_ms, payload_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                pub_ts_ms,
                topic,
                data.get("event_id") or lat.get("event_id"),
                data.get("source") or lat.get("source"),
                data.get("symbol") or lat.get("symbol"),
                data.get("side"),
                data.get("status") or data.get("reason"),
                hot_ms,
                feed_lag,
                json.dumps(data, ensure_ascii=False),
            ),
        )
        self._conn.commit()

    def get_source_latency_leaderboard(self) -> List[Dict[str, Any]]:
        """Возвращает статистику по источникам новостей: число событий, средняя задержка доставки и Hot Path."""
        cur = self._conn.cursor()
        rows = cur.execute(
            """
            SELECT
                COALESCE(source, 'unknown') AS src,
                COUNT(*) AS cnt,
                AVG(feed_delivery_lag_ms) AS avg_feed_lag_ms,
                AVG(internal_hot_path_ms) AS avg_hot_ms
            FROM telemetry_events
            GROUP BY src
            ORDER BY avg_feed_lag_ms ASC
            """
        ).fetchall()
        return [
            {
                "source": str(r[0]),
                "events_count": int(r[1]),
                "avg_feed_lag_ms": round(float(r[2]), 2) if r[2] is not None else None,
                "avg_hot_path_ms": round(float(r[3]), 2) if r[3] is not None else None,
            }
            for r in rows
        ]

    def close(self) -> None:
        self._conn.close()
