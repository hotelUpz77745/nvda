# Path: NewsBot/PREFILTER/news_memory_store.py
# Role: Персистентный 72-часовой кэш новостной ленты (привязка к монетам + тематический кросс-поиск + авто-обрезка хвоста)

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from NewsBot.CORE.models import NewsEvent
from NewsBot.EXECUTION.runtime_state_store import atomic_write_json
from NewsBot.INGESTION.deduplicator import EventDeduplicator
from NewsBot.PREFILTER.news_memory_distiller import (
    ENTITY_ALIAS_TOKENS,
    ESCALATION_TERMS,
    compact_memory_tag,
    distill_essence_note,
    extract_topic_tokens,
    fmt_memory_age,
    has_story_conflict,
    stem_topic_word,
)

try:
    from rapidfuzz import fuzz as _rf_fuzz
except ImportError:  # pragma: no cover
    _rf_fuzz = None  # type: ignore[assignment]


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
    Персистентная 72-часовая память новостной ленты (0 I/O в горячих проверках; атомарный сброс на диск раз в >=5с или на сигнале):
    - привязывает события к тикерам и общим тематическим токенам;
    - чистит устаревший хвост (> retention_hours) при чтении и записи;
    - защищает от поздних перепечаток уже отторгованного/отклонённого сюжета и формирует history-блок для ИИ.
    """

    def __init__(
        self,
        cache_file: Optional[Path],
        retention_hours: float = 72.0,
        max_items_per_symbol: int = 40,
        max_total_items: int = 250,
        prompt_max_items: int = 6,
        prompt_max_chars: int = 900,
        exact_story_dedup_hours: float = 24.0,
        exact_story_similarity_ratio: float = 0.86,
        now_ms_fn: Callable[[], int] = lambda: int(time.time() * 1000),
    ):
        self.cache_file: Optional[Path] = Path(cache_file) if cache_file is not None else None
        self.retention_hours: float = max(1.0, float(retention_hours))
        self.max_items_per_symbol: int = max(5, int(max_items_per_symbol))
        self.max_total_items: int = max(20, int(max_total_items))
        self.prompt_max_items: int = max(1, int(prompt_max_items))
        self.prompt_max_chars: int = max(200, int(prompt_max_chars))
        self.exact_story_dedup_hours: float = max(0.5, float(exact_story_dedup_hours))
        self.exact_story_similarity_pct: float = float(exact_story_similarity_ratio) * 100.0
        self._now_ms_fn = now_ms_fn

        self._items: List[NewsMemoryItem] = []
        self._last_flush_mono: float = 0.0
        if self.cache_file is not None:
            self.load()

    @property
    def size(self) -> int:
        return len(self._items)

    def get_items(self) -> Tuple[NewsMemoryItem, ...]:
        return tuple(self._items)

    def load(self) -> None:
        if self.cache_file is None or not self.cache_file.exists():
            return
        try:
            raw = json.loads(self.cache_file.read_text(encoding="utf-8"))
        except Exception:
            return
        rows = raw.get("items") if isinstance(raw, dict) else (raw if isinstance(raw, list) else [])
        loaded: List[NewsMemoryItem] = []
        for r in rows or []:
            if isinstance(r, dict):
                it = NewsMemoryItem.from_dict(r)
                if it is not None:
                    loaded.append(it)
        loaded.sort(key=lambda x: x.ts_ms)
        self._items = loaded
        self.prune(now_ms=self._now_ms_fn())

    def flush(self) -> None:
        if self.cache_file is None:
            return
        self.cache_file.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "updated_ts_ms": self._now_ms_fn(),
            "retention_hours": self.retention_hours,
            "items": [it.to_dict() for it in self._items],
        }
        atomic_write_json(self.cache_file, payload)
        self._last_flush_mono = time.monotonic()

    def prune(self, now_ms: Optional[int] = None) -> int:
        if not self._items:
            return 0
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        cutoff_ms = ts - int(self.retention_hours * 3_600_000.0)
        before = len(self._items)

        fresh = [it for it in self._items if it.ts_ms >= cutoff_ms]
        fresh.sort(key=lambda x: x.ts_ms)

        sym_counts: Dict[str, int] = {}
        per_sym_kept: List[NewsMemoryItem] = []
        for it in reversed(fresh):
            cnt = sym_counts.get(it.symbol, 0)
            if cnt >= self.max_items_per_symbol:
                continue
            sym_counts[it.symbol] = cnt + 1
            per_sym_kept.append(it)
        per_sym_kept.reverse()

        if len(per_sym_kept) > self.max_total_items:
            per_sym_kept = per_sym_kept[-self.max_total_items :]

        self._items = per_sym_kept
        return max(0, before - len(self._items))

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
        toks = extract_topic_tokens(f"{title_clean} {summary_clean} {body_clean[:600]}")
        ev_ts = min(ts, int(event.source_ts_ms)) if int(event.source_ts_ms) > 0 else ts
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
        """Быстрый локальный барьер (0 токенов) против буквальных перепечаток той же новости спустя часы."""
        if event.sec_form_type == "8-K" or event.source.strip().lower() == "sec_edgar":
            return False, None, 0.0

        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        self.prune(now_ms=ts)
        sym_u = target_symbol.upper().strip()
        clean_title = EventDeduplicator.normalize_text(event.title or event.body[:220])
        if len(clean_title.split()) < 5:
            return False, None, 0.0

        dedup_cutoff = ts - int(self.exact_story_dedup_hours * 3_600_000.0)
        for item in reversed(self._items):
            if item.ts_ms < dedup_cutoff:
                continue
            if item.symbol != sym_u and sym_u not in item.symbols:
                continue
            if not item.norm_title or len(item.norm_title.split()) < 4:
                continue
            if has_story_conflict(clean_title, item.norm_title):
                continue
            if clean_title == item.norm_title:
                return True, item, 100.0
            if _rf_fuzz is not None:
                len_ratio = min(len(clean_title), len(item.norm_title)) / max(1, max(len(clean_title), len(item.norm_title)))
                if len_ratio >= 0.45:
                    score = float(_rf_fuzz.token_set_ratio(clean_title, item.norm_title))
                    if score >= self.exact_story_similarity_pct:
                        return True, item, score
        return False, None, 0.0

    def find_executed_followup(
        self,
        event: NewsEvent,
        target_symbol: str,
        now_ms: Optional[int] = None,
        cooldown_hours: float = 36.0,
        recent_signal_hours: float = 3.0,
    ) -> Tuple[bool, Optional[NewsMemoryItem], float]:
        """Защита от перепечаток/перефразов уже отторгованного, off-hours или недавно прошедшего PASS_T1/ANTI_CHASE сюжета."""
        if event.sec_form_type == "8-K" or event.source.strip().lower() == "sec_edgar":
            return False, None, 0.0
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        self.prune(now_ms=ts)
        sym_u = target_symbol.upper().strip()
        clean_title = EventDeduplicator.normalize_text(event.title or event.body[:220])
        if not clean_title:
            return False, None, 0.0
        new_toks = set(extract_topic_tokens(f"{event.title or ''} {(event.body or '')[:220]}"))
        new_story = {stem_topic_word(t) for t in new_toks} - ENTITY_ALIAS_TOKENS
        if not new_story:
            return False, None, 0.0

        exec_cutoff_ms = ts - int(cooldown_hours * 3_600_000.0)
        recent_cutoff_ms = ts - int(recent_signal_hours * 3_600_000.0)
        for item in reversed(self._items):
            is_exec = item.decision in ("EXECUTED", "DROP_OFFHOURS") and item.ts_ms >= exec_cutoff_ms
            is_recent_sig = item.decision in ("EXECUTED", "PASS_T1", "GATE_BLOCK") and item.ts_ms >= recent_cutoff_ms
            if not is_exec and not is_recent_sig:
                continue
            if item.symbol != sym_u and sym_u not in item.symbols:
                continue
            if has_story_conflict(clean_title, item.norm_title):
                continue
            item_toks = set(item.tokens)
            new_esc = (new_toks & ESCALATION_TERMS) - item_toks
            if new_esc:
                continue
            item_story = {stem_topic_word(t) for t in item_toks} - ENTITY_ALIAS_TOKENS
            shared = new_story & item_story
            sim = float(_rf_fuzz.token_set_ratio(clean_title, item.norm_title)) if (_rf_fuzz is not None and item.norm_title) else 0.0
            req_tokens = 2 if is_recent_sig else 3
            if len(shared) >= req_tokens or sim >= 72.0:
                score = max(sim, float(len(shared) * 25))
                return True, item, score
        return False, None, 0.0

    def query_context(
        self,
        event: NewsEvent,
        target_symbol: str,
        matched_symbols: Iterable[str] = (),
        now_ms: Optional[int] = None,
    ) -> Tuple[str, int]:
        """Подбирает до prompt_max_items прошлых записей (строго для проверки новизны, не для переторговли)."""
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
            if not same_coin and not shared_sym and overlap < 2:
                continue

            age_h = max(0.0, (ts - item.ts_ms) / 3_600_000.0)
            score = (2.2 if same_coin else (1.1 if shared_sym else 0.0)) + 4.5 * overlap_ratio
            if overlap >= 3:
                score += 0.8
            score += 1.2 / (1.0 + age_h / 12.0)
            if item.decision in ("EXECUTED", "PASS_T1", "GATE_BLOCK") or item.impact_score >= 7:
                score += 0.6
            if score >= 1.5:
                scored.append((score, item))

        if not scored:
            return "", 0

        scored.sort(key=lambda pair: (pair[0], pair[1].ts_ms), reverse=True)
        top_items = [it for _, it in scored[: self.prompt_max_items]]
        top_items.sort(key=lambda x: x.ts_ms, reverse=True)

        lines: List[str] = [
            f"RECENT NEWS MEMORY ({int(self.retention_hours)}h ALREADY-PRICED-IN PAST HISTORY ONLY — DO NOT TRADE THESE):"
        ]
        total_len = len(lines[0])
        included = 0
        seen_notes: Set[str] = set()
        for it in top_items:
            note_txt = it.summary.strip() if it.summary.strip() else distill_essence_note(it.title, max_len=96)
            note_key = EventDeduplicator.normalize_text(note_txt)[:72]
            if note_key and note_key in seen_notes:
                continue
            age_s = fmt_memory_age(max(0, ts - it.ts_ms))
            tag = compact_memory_tag(it.symbol, it.decision, it.side, it.impact_score)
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
