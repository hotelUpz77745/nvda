# Path: NewsBot/CLASSIFIER/rule_classifier.py
# Role: Сверхбыстрый детерминированный лексикон-классификатор (< 0.3 мс, 0 внешних API)

from __future__ import annotations

import time
from typing import Callable

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CORE.config_loader import ClassifierConfig
from NewsBot.CORE.models import ClassificationVerdict, PrefilterMatch, VerdictSide
from NewsBot.PREFILTER.automaton import FastAhoCorasick


class RuleLexiconClassifier(BaseNewsClassifier):
    """
    Базовый скоростной Tier-1 классификатор на старте (< 0.3 мс):
    - при наличии hard_rule_side из Tier-0 мгновенно выдаёт high-confidence вердикт;
    - считает баланс bullish/bearish триггеров через Aho-Corasick + детектор слухов (rumor_terms);
    - усиливает impact_score для официальных документов SEC Form 8-K.
    """

    engine_name: str = "rule_lexicon"

    def __init__(
        self,
        cfg: ClassifierConfig,
        now_ms_fn: Callable[[], int] = lambda: int(time.time() * 1000),
    ):
        self.cfg = cfg
        self._now_ms_fn = now_ms_fn
        self._bull_auto: FastAhoCorasick[str] = FastAhoCorasick(whole_words_only=True)
        self._bear_auto: FastAhoCorasick[str] = FastAhoCorasick(whole_words_only=True)
        self._rumor_auto: FastAhoCorasick[str] = FastAhoCorasick(whole_words_only=True)

        for term in cfg.bullish_terms:
            self._bull_auto.add_pattern(term, term)
        for term in cfg.bearish_terms:
            self._bear_auto.add_pattern(term, term)
        for term in cfg.rumor_terms:
            self._rumor_auto.add_pattern(term, term)

        self._bull_auto.build()
        self._bear_auto.build()
        self._rumor_auto.build()

    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        now_ms = self._now_ms_fn()
        text = match.event.combined_text
        rumor_hits = list(self._rumor_auto.iter_matches(text))
        is_rumor = bool(rumor_hits)

        if match.hard_rule_side is not None and not is_rumor:
            impact = 9 if match.event.sec_form_type == "8-K" else 8
            return ClassificationVerdict(
                symbol=symbol.upper(),
                side=match.hard_rule_side,
                confidence_ratio=0.92,
                impact_score=impact,
                is_rumor=False,
                engine=self.engine_name,
                classify_ts_ms=now_ms,
                reason=match.hard_rule_reason or "hard_rule_bypass",
            )

        bull_hits = list(dict.fromkeys(h.pattern for h in self._bull_auto.iter_matches(text)))
        bear_hits = list(dict.fromkeys(h.pattern for h in self._bear_auto.iter_matches(text)))

        bull_score = len(bull_hits)
        bear_score = len(bear_hits)
        total = bull_score + bear_score

        if total == 0 or bull_score == bear_score:
            return ClassificationVerdict(
                symbol=symbol.upper(),
                side="NEUTRAL",
                confidence_ratio=0.50,
                impact_score=4,
                is_rumor=is_rumor,
                engine=self.engine_name,
                classify_ts_ms=now_ms,
                reason=f"ambiguous(bull={bull_score},bear={bear_score})",
            )

        dominant = max(bull_score, bear_score)
        side: VerdictSide = "LONG" if bull_score > bear_score else "SHORT"
        dominance_ratio = dominant / float(total)
        # Базовая уверенность растёт с чистотой перевеса и числом подтверждающих маркеров
        confidence = min(0.95, 0.65 + 0.15 * dominance_ratio + 0.06 * min(dominant, 3))
        if is_rumor:
            confidence = min(confidence, 0.45)

        impact = 6 + min(dominant, 2) + (1 if match.event.sec_form_type == "8-K" else 0)
        impact = max(1, min(10, impact))
        terms_preview = ",".join((bull_hits if side == "LONG" else bear_hits)[:3])

        return ClassificationVerdict(
            symbol=symbol.upper(),
            side=side,
            confidence_ratio=round(confidence, 4),
            impact_score=impact,
            is_rumor=is_rumor,
            engine=self.engine_name,
            classify_ts_ms=now_ms,
            reason=f"lexicon:{terms_preview}",
        )
