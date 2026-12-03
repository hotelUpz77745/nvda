# Path: NewsBot/PREFILTER/news_memory_store.py
# Role: Персистентный 72-часовой кэш новостной ленты (привязка к монетам + тематический кросс-поиск + авто-обрезка хвоста)

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from NewsBot.CORE.models import NewsEvent
from NewsBot.EXECUTION.runtime_state_store import atomic_write_json
from NewsBot.INGESTION.deduplicator import EventDeduplicator

try:
    from rapidfuzz import fuzz as _rf_fuzz
except ImportError:  # pragma: no cover
    _rf_fuzz = None  # type: ignore[assignment]

_TOKEN_RE = re.compile(r"[a-z0-9$]{2,24}")
_WIRE_PREFIX_RE = re.compile(
    r"^(?:\$[A-Z]{2,8}\s*[-–—:]\s*|(?:BREAKING|JUST\s+IN|URGENT|ALERT|UPDATE|EXCLUSIVE|WATCH)\s*[-–—:]\s*)+",
    re.IGNORECASE,
)
_WIRE_SUFFIX_RE = re.compile(
    r"(?:\s*\|[A-Z]{2,5}|\s*\$[A-Z]{2,8}|\s+[-–—]\s+(?:Reuters|Bloomberg|CNBC|WSJ|FT|DW\.com|The\s+[A-Z][\w\s]{2,28}))+$",
    re.IGNORECASE,
)
_GENERIC_REASONS = frozenset(
    {
        "fast_api_json",
        "no clear actionable catalyst",
        "no new fundamental shock",
        "no fundamental shock",
        "no actionable catalyst",
        "not actionable",
        "routine noise",
        "neutral noise",
        "political noise",
        "no market impact",
        "missing_api_key",
    }
)
_SHORT_KEY_TOKENS = frozenset({"sec", "doj", "occ", "bis", "fed", "ceo", "cfo", "etf", "h20", "8k", "us", "btc", "eth", "usd1", "wlfi", "wlf", "nvda", "tsla", "mstr", "coin", "doge"})
_MEMORY_STOP_WORDS = frozenset(
    {
        "the", "and", "for", "with", "that", "this", "from", "into", "over", "after",
        "amid", "news", "breaking", "urgent", "report", "says", "said", "will", "have",
        "has", "been", "were", "about", "stock", "shares", "price", "market", "today",
        "worth", "another", "just", "than", "their", "they", "what", "when", "where",
        "which", "while", "more", "some", "also", "other", "would", "could", "should",
        "under", "before", "during", "according", "twitter", "intel", "bloomberg",
        "reuters", "walterbloomberg", "financialjuice", "watcherguru", "solidintel",
        "synoptic", "coindesk", "cointelegraph", "decrypt",
    }
)
_EXTRA_CONFLICT_PAIRS = (
    ({"denies", "denied", "deny", "isnt", "not"}, {"admits", "admitted", "acknowledges", "acknowledged", "confirms", "confirmed", "issues", "issued"}),
    ({"subpoena", "subpoenas", "charges", "charged", "probe", "probes", "investigating"}, {"cleared", "drops", "dropped", "dismissed", "dismisses", "ends", "closed"}),
)


def extract_topic_tokens(text: str, max_tokens: int = 24) -> Tuple[str, ...]:
    """Извлекает значимые тематические токены (сущности, термины, годы, тикеры) для кросс-поиска по памяти."""
    norm = EventDeduplicator.normalize_text(text or "")
    out: List[str] = []
    seen: Set[str] = set()
    for raw_tok in _TOKEN_RE.findall(norm):
        tok = raw_tok.lstrip("$")
        if not tok or tok in seen or tok in _MEMORY_STOP_WORDS:
            continue
        if len(tok) >= 4 or tok in _SHORT_KEY_TOKENS or (tok.isdigit() and len(tok) == 4):
            seen.add(tok)
            out.append(tok)
            if len(out) >= max_tokens:
                break
    return tuple(out)


def _has_conflict(a_norm: str, b_norm: str) -> bool:
    if EventDeduplicator._has_conflicting_action(a_norm, b_norm):
        return True
    a_toks = set(a_norm.split())
    b_toks = set(b_norm.split())
    for left_set, right_set in _EXTRA_CONFLICT_PAIRS:
        if (a_toks & left_set and b_toks & right_set) or (a_toks & right_set and b_toks & left_set):
            return True
    return False


def _fmt_age(age_ms: int) -> str:
    sec = max(0, int(age_ms // 1000))
    if sec < 60:
        return f"{sec}s"
    mins = sec // 60
    if mins < 60:
        return f"{mins}m"
    hours = sec / 3600.0
    if hours < 48.0:
        return f"{hours:.1f}h"
    return f"{hours / 24.0:.1f}d"


def _clean_essence_clause(text: str, max_len: int = 88) -> str:
    """Сжимает заголовок/тело до сухой сути без фид-мусора ($NVDA -, BREAKING:, |FJ, суффиксов СМИ)."""
    s = " ".join((text or "").split()).strip()
    if not s:
        return ""
    s = _WIRE_PREFIX_RE.sub("", s).strip()
    s = _WIRE_SUFFIX_RE.sub("", s).strip()
    if len(s) <= max_len:
        return s
    cut = s[:max_len].rsplit(" ", 1)[0].rstrip(" ,;:-")
    return cut if len(cut) >= int(max_len * 0.6) else s[:max_len].rstrip(" ,;:-")


def _is_generic_reason(reason: str) -> bool:
    low = " ".join((reason or "").lower().split()).strip()
    if not low or len(low) < 6:
        return True
    if low in _GENERIC_REASONS:
        return True
    return any(low.startswith(p) for p in ("no clear ", "no new ", "no immediate ", "lacks immediate ", "lacks clear "))


def distill_essence_note(title: str, body: str = "", summary_hint: str = "", max_len: int = 96) -> str:
    """
    Формирует ультракомпактную пометку сути новости для кэша памяти и экономной подачи в LLM:
    - очищает фид-обвязку ($NVDA -, BREAKING:, |FJ, - Outlet);
    - добавляет содержательную LLM-пометку (summary_hint), отбрасывая пустые отписки;
    - экономит ~2.5-3x токенов в блоке RECENT NEWS MEMORY.
    """
    core = _clean_essence_clause(title or body, max_len=80)
    hint = " ".join((summary_hint or "").split()).strip()
    if hint and not _is_generic_reason(hint):
        # Убираем служебный префикс барьера ("not_novel:", "price_recap:") ради чистой сути
        for pref in ("not_novel:", "price_recap:", "wrong_entity:"):
            if hint.lower().startswith(pref):
                hint = hint[len(pref) :].strip()
        hint_clean = _clean_essence_clause(hint, max_len=52)
        if hint_clean and core:
            h_toks = set(extract_topic_tokens(hint_clean, max_tokens=10))
            c_toks = set(extract_topic_tokens(core, max_tokens=12))
            # Если LLM-пометка не дублирует уже сказанное в ядре — компактно дописываем в скобках
            if hint_clean.lower() not in core.lower() and (not h_toks or len(h_toks - c_toks) >= 2):
                merged = f"{core} ({hint_clean})"
                return merged[:max_len].rstrip(" ,;:-")
        if hint_clean and not core:
            return hint_clean[:max_len]
    return core[:max_len]


def _compact_tag(symbol: str, decision: str, side: str, impact_score: int) -> str:
    coin = symbol.upper().replace("USDT", "")[:6]
    s_u = side.upper()
    d_u = decision.upper()
    if d_u == "EXECUTED":
        st = f"EXEC-{s_u[0]}" if s_u in ("LONG", "SHORT") else "EXEC"
    elif s_u == "LONG":
        st = f"L{impact_score}" if impact_score > 0 else "L"
    elif s_u == "SHORT":
        st = f"S{impact_score}" if impact_score > 0 else "S"
    elif d_u in ("STALE", "EDITORIAL", "PRICE_RECAP"):
        st = d_u[:5]
    else:
        st = "NEUT"
    return f"{coin}|{st}"


@dataclass(slots=True)
class NewsMemoryItem:
    ts_ms: int
    symbol: str
    symbols: Tuple[str, ...]
    feed: str
    title: str
    summary: str
    decision: str
    side: str
    impact_score: int
    norm_title: str
    tokens: Tuple[str, ...]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ts_ms": self.ts_ms,
            "symbol": self.symbol,
            "symbols": list(self.symbols),
            "feed": self.feed,
            "title": self.title,
            "summary": self.summary,
            "decision": self.decision,
            "side": self.side,
            "impact_score": self.impact_score,
            "norm_title": self.norm_title,
            "tokens": list(self.tokens),
        }

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> Optional["NewsMemoryItem"]:
        try:
            ts_ms = int(raw["ts_ms"])
            symbol = str(raw["symbol"]).upper().strip()
            title = str(raw["title"]).strip()
            if not symbol or not title:
                return None
            syms_raw = raw.get("symbols") or [symbol]
            syms = tuple(str(s).upper().strip() for s in syms_raw if str(s).strip())
            norm_title = str(raw.get("norm_title") or EventDeduplicator.normalize_text(title))
            toks_raw = raw.get("tokens")
            toks = (
                tuple(str(t).strip().lower() for t in toks_raw if str(t).strip())
                if isinstance(toks_raw, list)
                else extract_topic_tokens(f"{title} {raw.get('summary', '')}")
            )
            summary_raw = str(raw.get("summary") or "").strip()
            note_val = str(raw.get("note") or "").strip() or distill_essence_note(title, summary_raw, summary_raw)
            return cls(
                ts_ms=ts_ms,
                symbol=symbol,
                symbols=syms or (symbol,),
                feed=str(raw.get("feed") or "unknown").strip(),
                title=title[:180],
                summary=note_val[:110],
                decision=str(raw.get("decision") or "SEEN").strip(),
                side=str(raw.get("side") or "NONE").upper().strip(),
                impact_score=int(raw.get("impact_score") or 0),
                norm_title=norm_title,
                tokens=toks,
            )
        except Exception:
            return None


class NewsMemoryStore:
    """
    Персистентная 72-часовая память новостной ленты (RAM + атомарный JSON):
    - привязка к монете служит ориентиром, а тематический индекс по токенам подхватывает
      связанные события даже между смежными тикерами (напр. TRUMP <-> WLFI, NVDA <-> BIS/Megaspeed);
    - автоматически вычищает хвост старше retention_hours (по умолчанию 72ч = 3 суток);
    - даёт два уровня защиты: быстрый локальный MEMORY_DUP (0 токенов) и компактную выжимку
      RECENT NEWS MEMORY в системный контекст LLM для отсева пересказов и ретроспектив.
    """

    def __init__(
        self,
        cache_file: Optional[Path] = None,
        retention_hours: float = 72.0,
        max_items_per_symbol: int = 40,
        max_total_items: int = 250,
        prompt_max_items: int = 8,
        prompt_max_chars: int = 1200,
        exact_story_dedup_hours: float = 24.0,
        exact_story_similarity_ratio: float = 0.86,
        now_ms_fn: Callable[[], int] = lambda: int(time.time() * 1000),
    ):
        self.cache_file: Optional[Path] = Path(cache_file) if cache_file is not None else None
        self.retention_hours: float = max(1.0, float(retention_hours))
        self.max_items_per_symbol: int = max(5, int(max_items_per_symbol))
        self.max_total_items: int = max(20, int(max_total_items))
        self.prompt_max_items: int = max(1, int(prompt_max_items))
        self.prompt_max_chars: int = max(250, int(prompt_max_chars))
        self.exact_story_dedup_hours: float = max(0.5, float(exact_story_dedup_hours))
        self.exact_story_similarity_pct: float = max(70.0, min(99.0, float(exact_story_similarity_ratio) * 100.0))
        self._now_ms_fn = now_ms_fn
        self._items: List[NewsMemoryItem] = []
        self._last_flush_mono: float = 0.0
        self._load_from_disk()

    def _load_from_disk(self) -> None:
        if self.cache_file is None or not self.cache_file.exists():
            return
        try:
            raw = json.loads(self.cache_file.read_text(encoding="utf-8"))
            raw_items = raw.get("items") if isinstance(raw, dict) else None
            if not isinstance(raw_items, list):
                return
            parsed: List[NewsMemoryItem] = []
            for entry in raw_items:
                if isinstance(entry, dict):
                    item = NewsMemoryItem.from_dict(entry)
                    if item is not None:
                        parsed.append(item)
            self._items = parsed
            ref_ts = max((it.ts_ms for it in parsed), default=self._now_ms_fn())
            self.prune(now_ms=max(ref_ts, self._now_ms_fn()))
        except Exception:
            self._items = []

    def flush(self) -> None:
        if self.cache_file is None:
            return
        try:
            payload = {
                "version": 1,
                "updated_ts_ms": self._now_ms_fn(),
                "retention_hours": self.retention_hours,
                "items": [it.to_dict() for it in self._items],
            }
            atomic_write_json(self.cache_file, payload)
            self._last_flush_mono = time.monotonic()
        except Exception:
            pass

    def prune(self, now_ms: Optional[int] = None) -> int:
        """Удаляет устаревший хвост старше retention_hours и соблюдает лимиты по монетам/всего."""
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        cutoff_ms = ts - int(self.retention_hours * 3_600_000.0)
        before = len(self._items)

        fresh = [it for it in self._items if it.ts_ms >= cutoff_ms]
        fresh.sort(key=lambda x: x.ts_ms)

        # Лимит на монету (храним самые свежие)
        per_sym_counts: Dict[str, int] = {}
        kept_rev: List[NewsMemoryItem] = []
        for it in reversed(fresh):
            cnt = per_sym_counts.get(it.symbol, 0)
            if cnt >= self.max_items_per_symbol:
                continue
            per_sym_counts[it.symbol] = cnt + 1
            kept_rev.append(it)
            if len(kept_rev) >= self.max_total_items:
                break
        kept_rev.reverse()
        self._items = kept_rev
        return max(0, before - len(self._items))

    @property
    def size(self) -> int:
        return len(self._items)

    def get_items(self, symbol: Optional[str] = None) -> List[NewsMemoryItem]:
        if symbol is None:
            return list(self._items)
        sym_u = symbol.upper().strip()
        return [it for it in self._items if it.symbol == sym_u or sym_u in it.symbols]

    def record_event(
        self,
        event: NewsEvent,
        primary_symbol: str,
        matched_symbols: Sequence[str],
        decision: str,
        side: str = "NONE",
        impact_score: int = 0,
        summary_hint: str = "",
        now_ms: Optional[int] = None,
        force_flush: bool = False,
    ) -> NewsMemoryItem:
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        sym_u = primary_symbol.upper().strip()
        syms = tuple(dict.fromkeys([sym_u] + [str(s).upper().strip() for s in matched_symbols if str(s).strip()]))
        title_clean = " ".join((event.title or "").split())[:180]
        if not title_clean:
            title_clean = " ".join((event.body or "").split())[:180]
        body_clean = " ".join((event.body or "").split())
        summary_clean = distill_essence_note(title_clean, body_clean, summary_hint, max_len=104)

        norm_title = EventDeduplicator.normalize_text(title_clean)
        toks = extract_topic_tokens(f"{title_clean} {summary_clean} {body_clean[:350]}")
        ev_ts = min(ts, int(event.source_ts_ms)) if int(event.source_ts_ms) > 0 else ts
        # Не даём слишком древнему RSS сдвинуть запись сразу за пределы retention_hours при записи
        cutoff_ms = ts - int(self.retention_hours * 3_600_000.0)
        stored_ts = max(ev_ts, cutoff_ms + 60_000)

        new_item = NewsMemoryItem(
            ts_ms=stored_ts,
            symbol=sym_u,
            symbols=syms,
            feed=str(event.source or "unknown").strip(),
            title=title_clean,
            summary=summary_clean,
            decision=str(decision).strip(),
            side=str(side).upper().strip(),
            impact_score=int(impact_score),
            norm_title=norm_title,
            tokens=toks,
        )

        # Обновляем дубль за последние 15 минут вместо дублирования строки памяти
        merged = False
        merge_window_ms = 900_000
        for idx in range(len(self._items) - 1, -1, -1):
            prev = self._items[idx]
            if (ts - prev.ts_ms) > merge_window_ms:
                break
            if prev.symbol == sym_u and prev.norm_title == norm_title:
                self._items[idx] = new_item
                merged = True
                break
        if not merged:
            self._items.append(new_item)

        self.prune(now_ms=ts)
        if self.cache_file is not None:
            if force_flush or (time.monotonic() - self._last_flush_mono) >= 5.0:
                self.flush()
        return new_item

    def find_near_duplicate(
        self,
        event: NewsEvent,
        target_symbol: str,
        now_ms: Optional[int] = None,
    ) -> Tuple[bool, Optional[NewsMemoryItem], float]:
        """
        Быстрый локальный барьер (0 токенов) против буквальных перепечаток той же новости спустя часы:
        - никогда не режет SEC Form 8-K;
        - никогда не режет противоположные действия (denies vs admits, subpoena vs cleared, ban vs lift).
        """
        if event.sec_form_type == "8-K" or event.source.strip().lower() == "sec_edgar":
            return False, None, 0.0

        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        self.prune(now_ms=ts)
        sym_u = target_symbol.upper().strip()
        clean_title = EventDeduplicator.normalize_text(event.title or event.body[:220])
        words = clean_title.split()
        if len(words) < 5:
            return False, None, 0.0

        dedup_cutoff = ts - int(self.exact_story_dedup_hours * 3_600_000.0)
        for item in reversed(self._items):
            if item.ts_ms < dedup_cutoff:
                continue
            if item.symbol != sym_u and sym_u not in item.symbols:
                continue
            if not item.norm_title or len(item.norm_title.split()) < 4:
                continue
            if _has_conflict(clean_title, item.norm_title):
                continue

            if clean_title == item.norm_title:
                return True, item, 100.0

            if _rf_fuzz is not None:
                # Защита от ложного совпадения короткого заголовка внутри очень длинной строки
                len_ratio = min(len(clean_title), len(item.norm_title)) / max(1, max(len(clean_title), len(item.norm_title)))
                if len_ratio < 0.45:
                    continue
                score = float(_rf_fuzz.token_set_ratio(clean_title, item.norm_title))
                if score >= self.exact_story_similarity_pct:
                    return True, item, score
        return False, None, 0.0

    def query_context(
        self,
        event: NewsEvent,
        target_symbol: str,
        matched_symbols: Iterable[str] = (),
        now_ms: Optional[int] = None,
    ) -> Tuple[str, int]:
        """
        Подбирает до prompt_max_items наиболее релевантных прошлых новостей за retention_hours:
        - монета (target_symbol) — сильный ориентир, но тематический кросс-поиск по токенам
          подхватывает связанные истории и по другим тикерам;
        - возвращает (formatted_memory_block, items_count).
        """
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        self.prune(now_ms=ts)
        if not self._items:
            return "", 0

        sym_u = target_symbol.upper().strip()
        related_syms = {str(s).upper().strip() for s in matched_symbols if str(s).strip()}
        q_tokens = set(extract_topic_tokens(f"{event.title or ''} {(event.body or '')[:450]}"))

        scored: List[Tuple[float, NewsMemoryItem]] = []
        for item in self._items:
            same_coin = (item.symbol == sym_u) or (sym_u in item.symbols)
            shared_sym = bool(related_syms.intersection(item.symbols))
            it_tokens = set(item.tokens)
            overlap = len(q_tokens & it_tokens) if (q_tokens and it_tokens) else 0
            overlap_ratio = (overlap / max(1, min(len(q_tokens), len(it_tokens)))) if overlap else 0.0

            # Если монета другая — включаем только при реальном тематическом пересечении (>= 2 редких токена)
            if not same_coin and not shared_sym and overlap < 2:
                continue

            age_h = max(0.0, (ts - item.ts_ms) / 3_600_000.0)
            score = 0.0
            if same_coin:
                score += 2.2
            elif shared_sym:
                score += 1.1
            score += 4.5 * overlap_ratio
            if overlap >= 3:
                score += 0.8
            score += 1.2 / (1.0 + age_h / 12.0)
            if item.decision in ("EXECUTED", "PASS_T1") or item.impact_score >= 7:
                score += 0.6

            if score >= 1.5:
                scored.append((score, item))

        if not scored:
            return "", 0

        scored.sort(key=lambda pair: (pair[0], pair[1].ts_ms), reverse=True)
        top_items = [it for _, it in scored[: self.prompt_max_items]]
        # В промпте сортируем хронологически: самые свежие сверху — легче читать ИИ
        top_items.sort(key=lambda x: x.ts_ms, reverse=True)

        lines: List[str] = [f"RECENT NEWS MEMORY ({int(self.retention_hours)}h essence notes, newest first):"]
        total_len = len(lines[0])
        included = 0
        seen_notes: Set[str] = set()
        for it in top_items:
            note_txt = it.summary.strip() if it.summary.strip() else distill_essence_note(it.title, max_len=96)
            note_key = EventDeduplicator.normalize_text(note_txt)[:72]
            if note_key and note_key in seen_notes:
                continue
            age_s = _fmt_age(max(0, ts - it.ts_ms))
            tag = _compact_tag(it.symbol, it.decision, it.side, it.impact_score)
            line = f"- [{age_s}|{tag}] {note_txt}"
            if total_len + len(line) + 1 > self.prompt_max_chars and included >= 2:
                break
            lines.append(line)
            if note_key:
                seen_notes.add(note_key)
            total_len += len(line) + 1
            included += 1

        if included == 0:
            return "", 0
        return "\n".join(lines), included
