# Path: NewsBot/CLASSIFIER/rule_classifier.py
# Role: Сверхбыстрый детерминированный лексикон-классификатор (< 0.3 мс) с инверсией двойных отрицаний и mixed-earnings

from __future__ import annotations

import time
from typing import Callable, List, Tuple

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CORE.config_loader import ClassifierConfig
from NewsBot.CORE.models import ClassificationVerdict, PrefilterMatch, VerdictSide
from NewsBot.PREFILTER.automaton import FastAhoCorasick


class RuleLexiconClassifier(BaseNewsClassifier):
    """
    Базовый скоростной Tier-1 классификатор на старте (< 0.3 мс):
    - детектор слухов/рекапов (rumor_terms) блокирует шум до hard_rule_bypass;
    - детектор инверторов смысла (polarity_flip_terms в окне polarity_flip_window_chars перед маркером):
      "does NOT intend to reinstate", "declines to dismiss lawsuit" -> инвертирует полярность и отключает слепой hard_bypass;
    - приоритет прогноза (guidance cut) при смешанных отчётах ("beats estimates, cuts guidance");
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
        self._flip_auto: FastAhoCorasick[str] = FastAhoCorasick(whole_words_only=True)

        for term in cfg.bullish_terms:
            self._bull_auto.add_pattern(term, term)
        for term in cfg.bearish_terms:
            self._bear_auto.add_pattern(term, term)
        for term in cfg.rumor_terms:
            self._rumor_auto.add_pattern(term, term)
        for term in cfg.polarity_flip_terms:
            self._flip_auto.add_pattern(term, term)

        self._bull_auto.build()
        self._bear_auto.build()
        self._rumor_auto.build()
        self._flip_auto.build()

    def _score_hits_with_inversion(
        self, text: str
    ) -> Tuple[List[str], List[str], List[str]]:
        flips = list(self._flip_auto.iter_matches(text))
        win = self.cfg.polarity_flip_window_chars

        # Собираем все бычьи/медвежьи совпадения в порядке появления; каждый инвертор переворачивает
        # ТОЛЬКО ближайший следующий глагол/маркер в окне polarity_flip_window_chars (а не всю фразу целиком!)
        all_hits: List[Tuple[int, int, str, str]] = []
        for h in self._bull_auto.iter_matches(text):
            all_hits.append((h.start, h.end, h.pattern, "BULL"))
        for h in self._bear_auto.iter_matches(text):
            all_hits.append((h.start, h.end, h.pattern, "BEAR"))
        all_hits.sort(key=lambda x: (x[0], -(x[1] - x[0])))

        flipped_indices = set()
        for fl in flips:
            for idx, (st, _en, _pat, _kind) in enumerate(all_hits):
                dist = st - fl.end
                if 0 <= dist <= win:
                    flipped_indices.add(idx)
                    break

        eff_bull: List[str] = []
        eff_bear: List[str] = []
        inverted_notes: List[str] = []

        for idx, (_st, _en, pat, kind) in enumerate(all_hits):
            is_flipped = idx in flipped_indices
            if kind == "BULL":
                if is_flipped:
                    eff_bear.append(f"!{pat}")
                    inverted_notes.append(pat)
                else:
                    eff_bull.append(pat)
            else:
                if is_flipped:
                    eff_bull.append(f"!{pat}")
                    inverted_notes.append(pat)
                else:
                    eff_bear.append(pat)

        return (
            list(dict.fromkeys(eff_bull)),
            list(dict.fromkeys(eff_bear)),
            list(dict.fromkeys(inverted_notes)),
        )

    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        now_ms = self._now_ms_fn()
        text = match.event.combined_text
        rumor_hits = list(self._rumor_auto.iter_matches(text))
        is_rumor = bool(rumor_hits)
        bull_hits, bear_hits, inverted_notes = self._score_hits_with_inversion(text)

        # Жёсткий bypass разрешён ТОЛЬКО если нет слухов И нет инверторов смысла в тексте!
        if match.hard_rule_side is not None and not is_rumor and not inverted_notes:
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

        # В смешанных отчётах ("beats estimates, cuts guidance") снижение прогноза перевешивает прошлый квартал
        if any("cuts guidance" in b or "cut guidance" in b for b in bear_hits) and bull_hits:
            bear_hits.append("guidance_override")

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
        confidence = min(0.95, 0.65 + 0.15 * dominance_ratio + 0.06 * min(dominant, 3))
        if is_rumor:
            confidence = min(confidence, 0.45)

        impact = 6 + min(dominant, 2) + (1 if match.event.sec_form_type == "8-K" else 0)
        impact = max(1, min(10, impact))
        terms_preview = ",".join((bull_hits if side == "LONG" else bear_hits)[:3])
        prefix = "inverted:" if inverted_notes else "lexicon:"

        return ClassificationVerdict(
            symbol=symbol.upper(),
            side=side,
            confidence_ratio=round(confidence, 4),
            impact_score=impact,
            is_rumor=is_rumor,
            engine=self.engine_name,
            classify_ts_ms=now_ms,
            reason=f"{prefix}{terms_preview}",
        )
