# Path: NewsBot/INGESTION/deduplicator.py
# Role: Двухуровневый кольцевой дедупликатор новостей (ID + URL + текст без суффикса издателя + семантические токены)

from __future__ import annotations

import hashlib
import re
import time
from collections import deque
from typing import Callable, Deque, Dict, List, Optional, Tuple

from NewsBot.CORE.models import NewsEvent

try:
    from rapidfuzz import fuzz as _rf_fuzz
except ImportError:  # pragma: no cover
    _rf_fuzz = None  # type: ignore[assignment]

_WS_RE = re.compile(r"\s+")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9\s]")
_POSSESSIVE_S_RE = re.compile(r"([a-z0-9])['\u2019]s\b", re.IGNORECASE)
_WIRE_TAIL_NOISE_RE = re.compile(
    r"(?:\s*\|\s*(?:FJ|WJ|News|Twitter|Per\s+[^|]{1,24})|\s+@[A-Za-z0-9_]{2,32}|\s+\$[A-Z]{2,8})+$",
    re.IGNORECASE,
)
_PUBLISHER_SUFFIX_RE = re.compile(r"\s+(?:-|–|—|\|)\s+[^-–—|]{1,40}\.?$")
_TWITTER_HANDLE_TITLE_RE = re.compile(r"^.{1,80}\(@[A-Za-z0-9_]{1,32}\)$")
_WIRE_PREFIX_RE = re.compile(
    r"^(?:[\W_]*?(?:just\s+in|breaking|urgent|alert|update|the\s+block|bloomberg|reuters|wsj|cnbc|unchained|forbes|fortune|semafor|thehill\.com|washingtonpost|techcrunch|wublockchain)\s*[:\-–—]\s*"
    r"|\$[a-z]{2,6}\s*[-–—:]\s*)+",
    re.IGNORECASE,
)
_COMPACT_NUM_SUFFIX_RE = re.compile(r"\b(\d+(?:\.\d+)?)\s*([mb])\b", re.IGNORECASE)
_THOUSANDS_COMMA_RE = re.compile(r"(\d),(\d{3})\b")
_CANON_TOKEN_MAP: Dict[str, str] = {
    "btc": "bitcoin",
    "eth": "ethereum",
    "buys": "buy",
    "bought": "buy",
    "buying": "buy",
    "purchases": "buy",
    "purchased": "buy",
    "acquired": "buy",
    "acquires": "buy",
    "adds": "buy",
    "sells": "sell",
    "sold": "sell",
    "selling": "sell",
    "dumps": "sell",
    "dumped": "sell",
}
_CONFLICTING_ACTION_PAIRS = (
    ({"buy"}, {"sell"}),
    ({"ban", "bans", "banned", "impose", "imposes", "imposed"}, {"lift", "lifts", "lifted", "pause", "pauses", "paused"}),
    ({"resign", "resigns", "resigned", "fired", "ousted"}, {"reinstate", "reinstates", "reinstated", "returns", "returned"}),
    ({"approve", "approves", "approved"}, {"reject", "rejects", "rejected"}),
    ({"sue", "sues", "sued", "indicted"}, {"dismiss", "dismisses", "dismissed", "drops", "dropped", "cleared"}),
    ({"cut", "cuts"}, {"raise", "raises", "raised", "hike", "hikes"}),
)
_STOP_WORDS = frozenset(
    {
        "the", "and", "for", "with", "that", "this", "from", "into", "over", "after",
        "amid", "news", "breaking", "urgent", "report", "says", "said", "will", "have",
        "has", "been", "were", "about", "stock", "shares", "price", "market", "today",
        "worth", "another", "just", "per",
    }
)


class EventDeduplicator:
    """
    Уровень 1 защиты от дублей и перепечаток разными СМИ (< 0.1 мс):
    1. Внешний event_id (в рамках источника);
    2. Нормализованный URL (без utm_*);
    3. Хэш заголовка/текста после очистки суффикса издателя ('- CNBC', '- Axios', '- WSJ', '| Reuters');
    4. Семантический токен-отпечаток значимых слов заголовка (ловит перепечатки с перестановкой слов).
    """

    def __init__(
        self,
        ring_size: int,
        ttl_sec: float,
        now_fn: Callable[[], float] = time.monotonic,
        fuzzy_threshold_ratio: float = 0.88,
        fuzzy_ring_limit: int = 250,
    ):
        if int(ring_size) < 1:
            raise ValueError("dedup_ring_size must be >= 1")
        if float(ttl_sec) <= 0.0:
            raise ValueError("dedup_ttl_sec must be > 0")
        self.ring_size: int = int(ring_size)
        self.ttl_sec: float = float(ttl_sec)
        self._now_fn = now_fn
        self.fuzzy_threshold_pct: float = float(fuzzy_threshold_ratio) * 100.0
        self.fuzzy_ring_limit: int = max(10, int(fuzzy_ring_limit))

        self._order: Deque[Tuple[str, float]] = deque()
        self._seen: Dict[str, float] = {}
        self._recent_titles: Deque[Tuple[str, float]] = deque()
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
    def strip_publisher_suffix(title: str) -> str:
        cur = title.strip()
        for _ in range(3):
            nxt = _WIRE_TAIL_NOISE_RE.sub("", cur).strip()
            nxt = _PUBLISHER_SUFFIX_RE.sub("", nxt).strip()
            if nxt == cur:
                break
            cur = nxt
        return cur

    @classmethod
    def normalize_text(cls, text: str) -> str:
        cleaned = cls.strip_publisher_suffix(text)
        cleaned = _WIRE_PREFIX_RE.sub("", cleaned).strip()
        cleaned = _POSSESSIVE_S_RE.sub(r"\1", cleaned)
        cleaned = _THOUSANDS_COMMA_RE.sub(r"\1\2", cleaned)
        cleaned = _COMPACT_NUM_SUFFIX_RE.sub(
            lambda m: f"{m.group(1)} {'million' if m.group(2).lower() == 'm' else 'billion'}",
            cleaned,
        )
        lowered = cleaned.lower()
        stripped = _NON_ALNUM_RE.sub(" ", lowered)
        tokens = [_CANON_TOKEN_MAP.get(tok, tok) for tok in _WS_RE.sub(" ", stripped).strip().split()]
        return " ".join(tokens)

    @staticmethod
    def _effective_headline(event: NewsEvent) -> str:
        title = (event.title or "").strip()
        body = (event.body or "").strip()
        if body and (not title or _TWITTER_HANDLE_TITLE_RE.match(title)):
            return body[:300]
        return title or body[:300]

    @staticmethod
    def _has_conflicting_action(a_text: str, b_text: str) -> bool:
        a_toks = set(a_text.split())
        b_toks = set(b_text.split())
        for left_set, right_set in _CONFLICTING_ACTION_PAIRS:
            if (a_toks & left_set and b_toks & right_set) or (a_toks & right_set and b_toks & left_set):
                return True
        return False

    @classmethod
    def build_semantic_topic_key(cls, title: str) -> Optional[str]:
        """Строит канонический ключ из отсортированных значимых слов заголовка (>= 3 символов)."""
        norm = cls.normalize_text(title)
        if not norm:
            return None
        tokens = sorted({tok for tok in norm.split() if len(tok) >= 3 and tok not in _STOP_WORDS})
        if len(tokens) < 3:
            return None
        return " ".join(tokens[:8])

    def build_fingerprints(self, event: NewsEvent) -> List[str]:
        keys: List[str] = []
        if event.event_id.strip():
            keys.append(f"id:{event.source.lower()}:{event.event_id.strip()}")
        if event.url and event.url.strip():
            norm_url = self.normalize_url(event.url)
            if norm_url:
                keys.append(f"url:{self._blake_hex(norm_url)}")
        raw_head = self._effective_headline(event)
        clean_title = self.normalize_text(raw_head)
        if clean_title:
            keys.append(f"ttl:{self._blake_hex(clean_title)}")
        topic_key = self.build_semantic_topic_key(raw_head)
        if topic_key:
            keys.append(f"sem:{self._blake_hex(topic_key)}")
        return keys

    def _evict_expired(self, now_mono: float) -> None:
        cutoff = now_mono - self.ttl_sec
        while self._order and (len(self._seen) > self.ring_size or self._order[0][1] < cutoff):
            key, ts = self._order.popleft()
            if self._seen.get(key) == ts:
                del self._seen[key]
        while self._recent_titles and (
            len(self._recent_titles) > self.fuzzy_ring_limit or self._recent_titles[0][1] < cutoff
        ):
            self._recent_titles.popleft()

    def _is_fuzzy_duplicate(self, clean_title: str, now_mono: float) -> bool:
        if _rf_fuzz is None or not clean_title or len(clean_title.split()) < 4:
            return False
        cutoff = now_mono - self.ttl_sec
        for prev_title, ts in reversed(self._recent_titles):
            if ts < cutoff:
                continue
            if self._has_conflicting_action(clean_title, prev_title):
                continue
            if float(_rf_fuzz.token_set_ratio(clean_title, prev_title)) >= self.fuzzy_threshold_pct:
                return True
        return False

    def is_duplicate(self, event: NewsEvent) -> bool:
        """Возвращает True если событие (или его перепечатка) уже встречалось, иначе регистрирует его."""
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

        clean_title = self.normalize_text(self._effective_headline(event))
        # Официальные SEC 8-K не отсекаем нечётким матчингом (они могут уточнять форму 8-K по тому же тикеру)
        if event.sec_form_type != "8-K" and self._is_fuzzy_duplicate(clean_title, now_mono):
            self.total_duplicates += 1
            return True

        for fp in fingerprints:
            self._seen[fp] = now_mono
            self._order.append((fp, now_mono))
        if clean_title and len(clean_title.split()) >= 4 and event.sec_form_type != "8-K":
            self._recent_titles.append((clean_title, now_mono))
        self._evict_expired(now_mono)
        return False
