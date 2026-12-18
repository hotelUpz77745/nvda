# Path: NewsBot/CLASSIFIER/local_nlp_scorer.py
# Role: Локальный полуумный NLP-анализатор (< 0.5 мс, без API/GPU): финансовый VADER + контрастные оговорки + RapidFuzz + редакционный фильтр

from __future__ import annotations

import re
import warnings
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Tuple

from NewsBot.CORE.models import VerdictSide
from NewsBot.INGESTION.deduplicator import EventDeduplicator
from NewsBot.PREFILTER.automaton import FastAhoCorasick

try:
    from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
except ImportError:  # pragma: no cover
    SentimentIntensityAnalyzer = None  # type: ignore[assignment,misc]

try:
    from rapidfuzz import fuzz as _rf_fuzz
except ImportError:  # pragma: no cover
    _rf_fuzz = None  # type: ignore[assignment]

_CONTRAST_SPLIT_RE = re.compile(
    r"\b(?:but|however|while|although|though|despite|even as|yet)\b",
    re.IGNORECASE,
)

# Термины-признаки статей/подкастов: широкие ("why", "explained") ищем строго в заголовке,
# чтобы подзаголовок "Why it matters:" в теле Axios/Semafor не убивал breaking-новости.
_TITLE_ONLY_EDITORIAL_TERMS = frozenset(
    {
        "why",
        "explained",
        "here's why",
        "heres why",
        "here's how",
        "heres how",
        "what to know",
        "what it means",
        "could mean",
        "lessons from",
        "takeaways",
        "winners and losers",
        "opinion:",
        "analysis:",
        "outlook",
        "boasts",
        "aims to keep",
        "behind the",
        "inside the",
        "watch:",
    }
)

# Детектор рекапов УЖЕ случившегося движения цены (вход в такой заголовок = ловля дна/хая спустя часы!)
_PRICE_RECAP_RE = re.compile(
    r"(?:"
    r"\b(?:fell|plunged|dropped|crashed|tumbled|sank|slid|slumped|surged|soared|jumped|rallied|gained|lost)\b"
    r"[^.!?\n]{0,45}\b\d+(?:\.\d+)?%[^.!?\n]{0,45}\b(?:overnight|today|yesterday|earlier|past\s+\d+|last\s+\d+|24\s*h|this\s+week|so\s+far)\b"
    r"|\b(?:extends\s+losses|extends\s+slide|extends\s+gains|recovers\s+after|rebounds\s+after|rebounds\s+from|trades\s+(?:down|up)\s+\d+%)\b"
    r"|\b(?:down|up)\s+(?:over\s+|more\s+than\s+|>\s*)?\d+(?:\.\d+)?%\s+(?:overnight|today|in\s+24\s*h|in\s+the\s+past)\b"
    r")",
    re.IGNORECASE,
)

# Расширение базового словаря VADER финансовыми и корпоративными катализаторами
_FINANCIAL_VADER_LEXICON: Dict[str, float] = {
    "reinstated": 2.7,
    "reinstates": 2.7,
    "reinstate": 2.5,
    "reinstatement": 2.7,
    "ousted": -2.9,
    "resigns": -2.8,
    "resigned": -2.8,
    "resignation": -2.7,
    "fired": -2.7,
    "indicted": -3.2,
    "indictment": -3.1,
    "subpoena": -2.4,
    "antitrust": -2.2,
    "lawsuit": -2.5,
    "sues": -2.6,
    "sued": -2.6,
    "dismisses": 2.2,
    "dismissed": 2.2,
    "approves": 2.5,
    "approved": 2.5,
    "approval": 2.4,
    "rejected": -2.5,
    "rejection": -2.5,
    "tariffs": -2.2,
    "tariff": -2.0,
    "sanctions": -2.6,
    "embargo": -2.8,
    "ban": -2.6,
    "bans": -2.6,
    "banned": -2.6,
    "restrictions": -2.2,
    "exemption": 2.3,
    "exemptions": 2.3,
    "waiver": 2.0,
    "pauses": 1.4,
    "paused": 1.4,
    "underwater": -2.8,
    "plunge": -2.9,
    "plunges": -2.9,
    "plunged": -2.9,
    "crashes": -3.0,
    "crashed": -3.0,
    "tumbles": -2.6,
    "tumbled": -2.6,
    "selloff": -2.7,
    "skyrockets": 2.8,
    "skyrocketed": 2.8,
    "surges": 2.6,
    "surged": 2.6,
    "soars": 2.6,
    "soared": 2.6,
    "rallies": 2.4,
    "rally": 2.2,
    "bankruptcy": -3.6,
    "bankrupt": -3.6,
    "insolvent": -3.4,
    "insolvency": -3.4,
    "hack": -3.2,
    "hacked": -3.4,
    "breach": -2.9,
    "recall": -2.3,
    "delisting": -3.2,
    "delisted": -3.2,
    "partnership": 2.2,
    "beats": 2.0,
    "beat": 1.8,
    "misses": -2.2,
    "missed": -2.2,
    "cuts": -1.8,
    "cut": -1.6,
    "raises": 1.8,
    "raised": 1.8,
    "downgrade": -2.4,
    "downgraded": -2.4,
    "upgrade": 2.4,
    "upgraded": 2.4,
    "probe": -2.2,
    "investigation": -2.2,
    "settlement": 1.6,
    "cleared": 2.0,
    "shakeup": -1.8,
    "shocking": -1.5,
    "crisis": -2.7,
    "dispute": -1.8,
    "threat": -2.1,
    "boasts": -0.4,
    "returns": 0.0,
    "guidance": 0.0,
    "leverage": 0.0,
}


@dataclass(frozen=True, slots=True)
class LocalNlpAssessment:
    """Результат локального полуумного NLP-анализа новости (< 0.5 мс)."""

    compound: float
    contrast_triggered: bool
    is_editorial: bool
    editorial_reason: Optional[str]
    fuzzy_side: Optional[VerdictSide]
    fuzzy_score_ratio: float
    fuzzy_phrase: Optional[str]
    is_price_recap: bool = False
    price_recap_reason: Optional[str] = None


class LocalFinancialNlpScorer:
    """
    Быстрый локальный полуумный слой без API-ключей и GPU (< 0.5 мс):
    1. Editorial/Opinion-фильтр (Aho-Corasick + заголовки-вопросы с '?');
    2. Финансовый VADER (`vaderSentiment`) с выделением контрастных оговорок (`but`, `while`, `however`, `despite`);
    3. RapidFuzz (`rapidfuzz` C++ SIMD) для мягкого сопоставления многословных катализаторов при вариациях формулировок.
    """

    def __init__(
        self,
        editorial_terms: Iterable[str],
        bullish_phrases: Iterable[str],
        bearish_phrases: Iterable[str],
        fuzzy_threshold_ratio: float = 0.88,
    ):
        self.fuzzy_threshold_ratio: float = float(fuzzy_threshold_ratio)

        self._editorial_title_auto: FastAhoCorasick[str] = FastAhoCorasick(whole_words_only=True)
        self._editorial_body_auto: FastAhoCorasick[str] = FastAhoCorasick(whole_words_only=True)
        for term in editorial_terms:
            cleaned = str(term).strip()
            if not cleaned:
                continue
            self._editorial_title_auto.add_pattern(cleaned, cleaned)
            if cleaned.lower() not in _TITLE_ONLY_EDITORIAL_TERMS:
                self._editorial_body_auto.add_pattern(cleaned, cleaned)
        self._editorial_title_auto.build()
        self._editorial_body_auto.build()

        # Берём многословные катализаторы (>= 2 слов) для безопасного RapidFuzz-сопоставления
        self._fuzzy_phrases: List[Tuple[str, VerdictSide]] = []
        for phrase in bullish_phrases:
            norm = EventDeduplicator.normalize_text(phrase)
            if len(norm.split()) >= 2:
                self._fuzzy_phrases.append((norm, "LONG"))
        for phrase in bearish_phrases:
            norm = EventDeduplicator.normalize_text(phrase)
            if len(norm.split()) >= 2:
                self._fuzzy_phrases.append((norm, "SHORT"))

        if SentimentIntensityAnalyzer is not None:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", DeprecationWarning)
                self._vader = SentimentIntensityAnalyzer()
            self._vader.lexicon.update(_FINANCIAL_VADER_LEXICON)
        else:
            self._vader = None

    @staticmethod
    def _normalize_quotes(text: str) -> str:
        return text.replace("\u2019", "'").replace("\u2018", "'").replace("\u201c", '"').replace("\u201d", '"')

    def detect_editorial(
        self, title: str, body: str = "", allow_question_filter: bool = True
    ) -> Tuple[bool, Optional[str]]:
        clean_title = self._normalize_quotes(EventDeduplicator.strip_publisher_suffix(title or ""))
        title_hits = list(self._editorial_title_auto.iter_matches(clean_title))
        if title_hits:
            return True, f"editorial:{title_hits[0].pattern}"

        if allow_question_filter and clean_title.endswith("?"):
            return True, "editorial:question_headline"

        clean_body = self._normalize_quotes((body or "")[:1200])
        if clean_body and clean_body.lower() != clean_title.lower():
            body_hits = list(self._editorial_body_auto.iter_matches(clean_body))
            if body_hits:
                return True, f"editorial:{body_hits[0].pattern}"

        return False, None

    def detect_price_recap(self, title: str, body: str = "") -> Tuple[bool, Optional[str]]:
        """Отсекает рекапы уже случившегося движения цены ('plunged >50% overnight', 'extends losses' и т.п.)."""
        clean_title = self._normalize_quotes(EventDeduplicator.strip_publisher_suffix(title or ""))
        m = _PRICE_RECAP_RE.search(clean_title)
        if m:
            snippet = " ".join(m.group(0).split())[:48]
            return True, f"price_recap:{snippet}"
        if body and body.strip() and body.strip().lower() != clean_title.lower():
            m_body = _PRICE_RECAP_RE.search(self._normalize_quotes(body[:260]))
            if m_body:
                snippet = " ".join(m_body.group(0).split())[:48]
                return True, f"price_recap:{snippet}"
        return False, None

    def score_sentiment(self, title: str, body: str = "") -> Tuple[float, bool]:
        if self._vader is None:
            return 0.0, False

        clean_title = EventDeduplicator.strip_publisher_suffix(title or "")
        if not clean_title and not body:
            return 0.0, False

        title_compound = float(self._vader.polarity_scores(clean_title)["compound"]) if clean_title else 0.0
        contrast_triggered = False

        # В финансовых заголовках оговорка после but/while/however/despite перевешивает вводную часть
        if clean_title:
            parts = _CONTRAST_SPLIT_RE.split(clean_title)
            if len(parts) >= 2 and parts[-1].strip():
                tail_compound = float(self._vader.polarity_scores(parts[-1].strip())["compound"])
                if abs(tail_compound) >= 0.15:
                    title_compound = 0.35 * title_compound + 0.65 * tail_compound
                    contrast_triggered = True

        if body and body.strip() and body.strip().lower() != clean_title.lower():
            body_compound = float(self._vader.polarity_scores(body[:300])["compound"])
            blended = 0.75 * title_compound + 0.25 * body_compound
        else:
            blended = title_compound

        return round(max(-1.0, min(1.0, blended)), 4), contrast_triggered

    def match_fuzzy_catalyst(self, title: str) -> Tuple[Optional[VerdictSide], float, Optional[str]]:
        if _rf_fuzz is None or not self._fuzzy_phrases:
            return None, 0.0, None

        norm_title = EventDeduplicator.normalize_text(title or "")
        title_tokens = norm_title.split()
        if not norm_title or len(title_tokens) < 3:
            return None, 0.0, None

        best_side: Optional[VerdictSide] = None
        best_score = 0.0
        best_phrase: Optional[str] = None
        min_pct = max(92.0, self.fuzzy_threshold_ratio * 100.0)

        for phrase, side in self._fuzzy_phrases:
            phrase_tokens = phrase.split()
            # Жёсткий барьер: каждое значимое слово фразы (len >= 4) должно реально совпасть (ratio >= 88%)
            # Это полностью исключает баги вроде partial_ratio('crypto probe', 'crypto project') == 92%!
            if not all(
                any(float(_rf_fuzz.ratio(pt, tt)) >= 88.0 for tt in title_tokens)
                for pt in phrase_tokens
                if len(pt) >= 4
            ):
                continue
            score_pct = float(_rf_fuzz.token_set_ratio(phrase, norm_title))
            if score_pct >= min_pct and score_pct > best_score:
                best_score = score_pct
                best_side = side
                best_phrase = phrase

        if best_side is None:
            return None, 0.0, None
        return best_side, round(best_score / 100.0, 4), best_phrase

    def analyze(
        self,
        title: str,
        body: str = "",
        allow_question_filter: bool = True,
        compute_fuzzy: bool = False,
    ) -> LocalNlpAssessment:
        is_ed, ed_reason = self.detect_editorial(title, body, allow_question_filter=allow_question_filter)
        is_recap, recap_reason = self.detect_price_recap(title, body)
        compound, contrast = self.score_sentiment(title, body)
        f_side: Optional[VerdictSide] = None
        f_score = 0.0
        f_phrase: Optional[str] = None
        if compute_fuzzy and not is_ed and not is_recap:
            f_side, f_score, f_phrase = self.match_fuzzy_catalyst(title)
        return LocalNlpAssessment(
            compound=compound,
            contrast_triggered=contrast,
            is_editorial=is_ed,
            editorial_reason=ed_reason,
            fuzzy_side=f_side,
            fuzzy_score_ratio=f_score,
            fuzzy_phrase=f_phrase,
            is_price_recap=is_recap,
            price_recap_reason=recap_reason,
        )
