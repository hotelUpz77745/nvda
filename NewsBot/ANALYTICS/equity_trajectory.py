# Path: NewsBot/ANALYTICS/equity_trajectory.py
# Role: Персистентный кэш 5-минутных слепков эквити для графика движения баланса и трекинга ATH (по образцу HRON_3)

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from NewsBot.EXECUTION.runtime_state_store import atomic_write_json

DEFAULT_SNAPSHOT_INTERVAL_SEC = 300
DEFAULT_SNAPSHOT_RETENTION_DAYS = 30.0


class EquitySnapshotStore:
    """
    Персистентный RAM + дисковый кэш периодических слепков эквити (STATS/equity_snapshots_cache.json).
    - При перезапуске восстанавливает накопленную траекторию эквити строго по сделкам и открытым позициям бота.
    - На частых тиках (< interval_sec) проверяет таймер за O(1) в RAM без обращения к диску.
    - При срабатывании таймера (или force=True при закрытии сделки) дописывает [ts_ms, equity],
      обрезает хвост старше retention_days и атомарно сохраняет кэш на диск.
    """

    def __init__(
        self,
        cache_file: Path,
        interval_sec: int = DEFAULT_SNAPSHOT_INTERVAL_SEC,
        retention_days: float = DEFAULT_SNAPSHOT_RETENTION_DAYS,
    ):
        self.cache_file: Path = Path(cache_file)
        self.interval_sec: int = max(1, int(interval_sec))
        self.retention_days: float = max(0.01, float(retention_days))
        self._cache: Dict[str, List[List[Any]]] = {}
        self._disk_mtime: float = -1.0
        self._load_from_disk(force=True)

    def _load_from_disk(self, force: bool = False) -> None:
        if not self.cache_file.exists():
            if force:
                self._cache = {}
                self._disk_mtime = -1.0
            return
        try:
            stat_mtime = self.cache_file.stat().st_mtime
            if not force and stat_mtime == self._disk_mtime:
                return
            raw = json.loads(self.cache_file.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                parsed: Dict[str, List[List[Any]]] = {}
                for k, v in raw.items():
                    if not isinstance(v, list) or not v:
                        continue
                    ref_ts = max(
                        (int(it[0]) for it in v if isinstance(it, (list, tuple)) and len(it) >= 2),
                        default=int(time.time() * 1000),
                    )
                    parsed[str(k)] = self._normalize_and_trim(v, ref_now_ms=ref_ts)
                self._cache = parsed
                self._disk_mtime = stat_mtime
        except Exception:
            pass

    def _save_to_disk(self) -> None:
        try:
            self.cache_file.parent.mkdir(parents=True, exist_ok=True)
            atomic_write_json(self.cache_file, self._cache)
            if self.cache_file.exists():
                self._disk_mtime = self.cache_file.stat().st_mtime
        except Exception:
            pass

    def _normalize_and_trim(self, raw_items: List[Any], ref_now_ms: int) -> List[List[Any]]:
        step_ms = self.interval_sec * 1000
        retention_ms = max(step_ms * 2, int(self.retention_days * 86_400_000.0))
        max_len = max(16, int((self.retention_days * 86_400.0) / self.interval_sec) + 256)
        cutoff_ms = int(ref_now_ms) - retention_ms

        valid: List[List[Any]] = []
        for item in raw_items:
            if isinstance(item, (list, tuple)) and len(item) >= 2:
                try:
                    p_ts = int(item[0])
                    p_eq = round(float(item[1]), 4)
                    if p_ts >= cutoff_ms:
                        valid.append([p_ts, p_eq])
                except (ValueError, TypeError):
                    continue
        valid.sort(key=lambda x: x[0])
        if len(valid) > max_len:
            valid = valid[-max_len:]
        return valid

    def record_snapshot(
        self,
        scope_id: str,
        current_equity: float,
        now_ms: Optional[int] = None,
        force: bool = False,
    ) -> bool:
        key = (scope_id or "ALL").strip()
        ts = int(now_ms if now_ms is not None else time.time() * 1000)
        eq_val = round(max(0.0, float(current_equity)), 4)
        step_ms = self.interval_sec * 1000

        bucket = self._cache.get(key)
        if bucket and not force and (ts - int(bucket[-1][0])) < step_ms:
            return False

        updated = list(bucket) if bucket else []
        if updated and int(updated[-1][0]) == ts:
            updated[-1] = [ts, eq_val]
        else:
            updated.append([ts, eq_val])

        self._cache[key] = self._normalize_and_trim(updated, ref_now_ms=ts)
        self._save_to_disk()
        return True

    def get_snapshots(self, scope_id: str) -> List[List[Any]]:
        self._load_from_disk(force=False)
        key = (scope_id or "ALL").strip()
        return [list(pt) for pt in self._cache.get(key, [])]

    def get_max_recorded_equity(self, scope_id: str) -> Optional[float]:
        pts = self.get_snapshots(scope_id)
        equities = [
            float(p[1])
            for p in pts
            if isinstance(p, (list, tuple)) and len(p) >= 2 and isinstance(p[1], (int, float))
        ]
        return round(max(equities), 4) if equities else None

    def get_min_recorded_equity(self, scope_id: str) -> Optional[float]:
        pts = self.get_snapshots(scope_id)
        equities = [
            float(p[1])
            for p in pts
            if isinstance(p, (list, tuple)) and len(p) >= 2 and isinstance(p[1], (int, float))
        ]
        return round(min(equities), 4) if equities else None

    def extract_series(
        self,
        scope_id: str,
        start_balance: float,
        current_equity: float,
        start_dt: Optional[datetime] = None,
        now_dt: Optional[datetime] = None,
        ledger_points: Optional[List[Tuple[int, float]]] = None,
    ) -> Tuple[List[datetime], List[float], List[float]]:
        """
        Собирает упорядоченный временной ряд (times_utc, net_profits, balances):
        объединяет персистентные 5-минутные слепки, исторические точки закрытых сделок из леджера
        и актуальное плавающее эквити в финальной точке.
        """
        now_u = now_dt if now_dt is not None else datetime.now(timezone.utc).replace(tzinfo=None)
        ts_now = int(now_u.replace(tzinfo=timezone.utc).timestamp() * 1000)
        retention_ms = max(60_000, int(self.retention_days * 86_400_000.0))
        cutoff_ms = ts_now - retention_ms

        start_ts_ms: Optional[int] = (
            int(start_dt.replace(tzinfo=timezone.utc).timestamp() * 1000) if start_dt is not None else None
        )

        merged: Dict[int, float] = {}
        for p in self._normalize_and_trim(self.get_snapshots(scope_id), ref_now_ms=ts_now):
            merged[int(p[0])] = round(float(p[1]), 4)

        if ledger_points:
            for l_ts, l_eq in ledger_points:
                if int(l_ts) >= cutoff_ms:
                    merged.setdefault(int(l_ts), round(float(l_eq), 4))

        pts: List[Tuple[int, float]] = sorted(merged.items(), key=lambda x: x[0])

        cur_eq_clean = round(max(0.0, float(current_equity)), 4)
        start_bal_clean = round(float(start_balance), 4)

        if not pts:
            if start_ts_ms is not None and start_ts_ms < ts_now:
                s_ts = max(start_ts_ms, cutoff_ms)
            else:
                s_ts = ts_now - 60_000
            if s_ts >= ts_now:
                s_ts = ts_now - 60_000
            pts = [(s_ts, start_bal_clean), (ts_now, cur_eq_clean)]
        else:
            first_ts, first_eq = pts[0]
            if start_ts_ms is not None and start_ts_ms < first_ts:
                anchor_ts = max(start_ts_ms, cutoff_ms)
                if anchor_ts < first_ts:
                    pts.insert(0, (anchor_ts, start_bal_clean))
            elif abs(first_eq - start_bal_clean) > 1e-4:
                pts.insert(0, (max(first_ts - 60_000, cutoff_ms), start_bal_clean))

            if ts_now > pts[-1][0]:
                pts.append((ts_now, cur_eq_clean))
            else:
                pts[-1] = (pts[-1][0], cur_eq_clean)

            if len(pts) == 1:
                only_ts, _ = pts[0]
                s_ts = max(start_ts_ms if (start_ts_ms is not None and start_ts_ms < only_ts) else (only_ts - 60_000), cutoff_ms)
                pts.insert(0, (s_ts, start_bal_clean))

        times = [datetime.fromtimestamp(t / 1000.0, tz=timezone.utc).replace(tzinfo=None) for t, _ in pts]
        balances = [round(v, 4) for _, v in pts]
        net_profits = [round(v - start_bal_clean, 4) for v in balances]
        return times, net_profits, balances
