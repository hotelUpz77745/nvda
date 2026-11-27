# Path: NewsBot/INGESTION/deduplicator.py
# Role: Сверхбыстрый кольцевой дедупликатор новостей (< 0.05 мс; первым пришёл — победил)

from __future__ import annotations

import hashlib
import re
import time
from collections import deque
from typing import Callable, Deque, Dict, List, Tuple

from NewsBot.CORE.models import NewsEvent

_WS_RE = re.compile(r"\s+")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9\s]")


class EventDeduplicator:
    """
    Кольцевой буфер дедупликации по трём независимым ключам:
    1. Внешний event_id (в рамках источника);
    2. Нормализованный URL (без query-трекеров utm_*);
    3. Хэш нормализованного текста (title + body) для отсечения дублей с разных фидов.
    """

    def __init__(
        self,
        ring_size: int,
        ttl_sec: float,
        now_fn: Callable[[], float] = time.monotonic,
    ):
        if int(ring_size) < 1:
            raise ValueError("dedup_ring_size must be >= 1")
        if float(ttl_sec) <= 0.0:
            raise ValueError("dedup_ttl_sec must be > 0")
        self.ring_size: int = int(ring_size)
        self.ttl_sec: float = float(ttl_sec)
        self._now_fn = now_fn

        self._order: Deque[Tuple[str, float]] = deque()
        self._seen: Dict[str, float] = {}
        self.total_checked: int = 0
        self.total_duplicates: int = 0

    @staticmethod
    def _blake_hex(text: str) -> str:
        return hashlib.blake2b(text.encode("utf-8", errors="ignore"), digest_size=16).hexdigest()

    @staticmethod
    def normalize_url(url: str) -> str:
        cleaned = url.strip().lower()
        if "?" in cleaned:
            cleaned = cleaned.split("?", 1)[0]
        return cleaned.rstrip("/")

    @staticmethod
    def normalize_text(text: str) -> str:
        lowered = text.lower()
        stripped = _NON_ALNUM_RE.sub(" ", lowered)
        return _WS_RE.sub(" ", stripped).strip()

    def build_fingerprints(self, event: NewsEvent) -> List[str]:
        keys: List[str] = []
        if event.event_id.strip():
            keys.append(f"id:{event.source.lower()}:{event.event_id.strip()}")
        if event.url and event.url.strip():
            norm_url = self.normalize_url(event.url)
            if norm_url:
                keys.append(f"url:{self._blake_hex(norm_url)}")
        norm_text = self.normalize_text(event.combined_text)
        if norm_text:
            keys.append(f"txt:{self._blake_hex(norm_text)}")
        return keys

    def _evict_expired(self, now_mono: float) -> None:
        cutoff = now_mono - self.ttl_sec
        while self._order and (len(self._seen) > self.ring_size or self._order[0][1] < cutoff):
            key, ts = self._order.popleft()
            if self._seen.get(key) == ts:
                del self._seen[key]

    def is_duplicate(self, event: NewsEvent) -> bool:
        """Возвращает True если событие уже встречалось, иначе регистрирует его и возвращает False."""
        self.total_checked += 1
        now_mono = self._now_fn()
        self._evict_expired(now_mono)

        fingerprints = self.build_fingerprints(event)
        if not fingerprints:
            return False

        cutoff = now_mono - self.ttl_sec
        for fp in fingerprints:
            prev_ts = self._seen.get(fp)
            if prev_ts is not None and prev_ts >= cutoff:
                self.total_duplicates += 1
                return True

        for fp in fingerprints:
            self._seen[fp] = now_mono
            self._order.append((fp, now_mono))
        self._evict_expired(now_mono)
        return False
