# Path: NewsBot/PREFILTER/news_memory_distiller.py
# Role: Выделение тематических токенов, нормализация синонимов сюжетов и компактная дистилляция сути новостей

from __future__ import annotations

import re
from typing import Dict, List, Set, Tuple

from NewsBot.INGESTION.deduplicator import EventDeduplicator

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
_SHORT_KEY_TOKENS = frozenset(
    {
        "sec", "doj", "occ", "bis", "fed", "ceo", "cfo", "etf", "h20", "8k", "us",
        "btc", "eth", "sol", "usd1", "wlfi", "wlf", "nvda", "tsla", "mstr", "coin", "doge",
    }
)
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
ENTITY_ALIAS_TOKENS = frozenset(
    {
        "nvda", "nvidia", "tsla", "tesla", "mstr", "microstrategy", "strategy",
        "coin", "coinbase", "wlfi", "wlf", "world", "liberty", "financial", "usd1",
        "doge", "dogecoin", "btc", "bitcoin", "eth", "ethereum", "sol", "solana",
        "trump", "corp", "inc", "elon", "musk", "saylor", "michael", "brian", "armstrong",
    }
)
ESCALATION_TERMS = frozenset(
    {
        "subpoena", "subpoenas", "indicted", "indictment", "charges", "charged",
        "settlement", "settled", "fine", "fined", "halt", "halted", "bankruptcy",
        "bankrupt", "delist", "delisted", "delisting", "hack", "hacked", "exploit",
        "earnings", "guidance",
    }
)
_STORY_SYNONYM_MAP: Dict[str, str] = {
    "discontinue": "end",
    "discontinued": "end",
    "discontinues": "end",
    "terminate": "end",
    "terminated": "end",
    "terminates": "end",
    "ended": "end",
    "ending": "end",
    "ends": "end",
    "combination": "merger",
    "combine": "merger",
    "merging": "merger",
    "mergers": "merger",
    "discussion": "talks",
    "discussions": "talks",
    "negotiation": "talks",
    "negotiations": "talks",
    "evaluation": "talks",
    "inquiry": "probe",
    "investigation": "probe",
    "investigations": "probe",
}


def stem_topic_word(tok: str) -> str:
    w = tok.lower().strip()
    if w in _STORY_SYNONYM_MAP:
        return _STORY_SYNONYM_MAP[w]
    if len(w) <= 4:
        return w
    for suf in ("ed", "es", "ing", "s"):
        if w.endswith(suf) and len(w) - len(suf) >= 4:
            cand = w[: -len(suf)]
            return _STORY_SYNONYM_MAP.get(cand, cand)
    return w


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


def has_story_conflict(a_norm: str, b_norm: str) -> bool:
    if EventDeduplicator._has_conflicting_action(a_norm, b_norm):
        return True
    a_toks = set(a_norm.split())
    b_toks = set(b_norm.split())
    for left_set, right_set in _EXTRA_CONFLICT_PAIRS:
        if (a_toks & left_set and b_toks & right_set) or (a_toks & right_set and b_toks & left_set):
            return True
    return False


def fmt_memory_age(age_ms: int) -> str:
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


def _clean_essence_clause(text: str, max_len: int = 96) -> str:
    s = EventDeduplicator.strip_publisher_suffix(" ".join((text or "").split()).strip())
    if not s:
        return ""
    s = _WIRE_PREFIX_RE.sub("", s).strip()
    s = _WIRE_SUFFIX_RE.sub("", s).strip()
    if len(s) <= max_len:
        return s
    cut = s[:max_len].rsplit(" ", 1)[0].rstrip(" ,;:-")
    return cut if len(cut) >= int(max_len * 0.55) else s[:max_len].rstrip(" ,;:-")


def _is_generic_reason(reason: str) -> bool:
    low = " ".join((reason or "").lower().split()).strip()
    if not low or len(low) < 6:
        return True
    if low in _GENERIC_REASONS:
        return True
    return any(low.startswith(p) for p in ("no clear ", "no new ", "no immediate ", "lacks immediate ", "lacks clear "))


def distill_essence_note(title: str, body: str = "", summary_hint: str = "", max_len: int = 96) -> str:
    """Формирует компактную пометку сути новости без фид-мусора и обрывов ключевых слов посередине."""
    core = _clean_essence_clause(title or body, max_len=max_len)
    hint = " ".join((summary_hint or "").split()).strip()
    if hint and not _is_generic_reason(hint):
        for pref in ("not_novel:", "price_recap:", "wrong_entity:"):
            if hint.lower().startswith(pref):
                hint = hint[len(pref) :].strip()
        hint_clean = _clean_essence_clause(hint, max_len=min(52, max_len))
        if hint_clean and core:
            h_stems = {stem_topic_word(t) for t in extract_topic_tokens(hint_clean, max_tokens=10)} - ENTITY_ALIAS_TOKENS
            c_stems = {stem_topic_word(t) for t in extract_topic_tokens(core, max_tokens=12)} - ENTITY_ALIAS_TOKENS
            if hint_clean.lower() not in core.lower() and (not h_stems or len(h_stems - c_stems) >= 2):
                budget = max_len - len(hint_clean) - 3
                if budget >= 24:
                    core_fit = _clean_essence_clause(core, max_len=budget) if len(core) > budget else core
                    return f"{core_fit} ({hint_clean})"
                return core
        if hint_clean and not core:
            return hint_clean
    return core


def compact_memory_tag(symbol: str, decision: str, side: str, impact_score: int) -> str:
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
    return f"PAST-{coin}|{st}"
