# Path: NewsBot/CLASSIFIER/rule_classifier.py
# Role: Сверхбыстрый лексикон + локальный полуумный NLP-классификатор (< 0.5 мс): контекст, редакционный фильтр, VADER и RapidFuzz

from __future__ import annotations

import time
from typing import Callable, List, Optional, Tuple

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CLASSIFIER.local_nlp_scorer import LocalFinancialNlpScorer, LocalNlpAssessment
from NewsBot.CORE.config_loader import ClassifierConfig
from NewsBot.CORE.models import ClassificationVerdict, PrefilterMatch, VerdictSide
from NewsBot.PREFILTER.automaton import FastAhoCorasick


class RuleLexiconClassifier(BaseNewsClassifier):
    """
    Скоростной полуумный Tier-1 классификатор (< 0.5 мс, без внешних API и GPU):
    - детектор слухов/рекапов (rumor_terms) + жёсткий Editorial/Opinion-фильтр (outlook, here's how, '?', ...);
    - детектор инверторов смысла (polarity_flip_terms в окне polarity_flip_window_chars перед маркером):
      "does NOT intend to reinstate", "declines to dismiss lawsuit" -> инвертирует полярность и отключает слепой hard_bypass;
    - приоритет прогноза (guidance cut) при смешанных отчётах ("beats estimates, cuts guidance");
    - локальный полуумный NLP-слой (финансовый VADER + контрастные оговорки + RapidFuzz):
      1) блокирует слабый ложный лексикон-сигнал, если тональность VADER резко противоречит ему;
      2) вытаскивает новые/нестандартные формулировки катализаторов через RapidFuzz или сильный VADER;
      3) подтверждает совпадение лексикона и контекста небольшим бустом уверенности.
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

        self._local_nlp: Optional[LocalFinancialNlpScorer] = (
            LocalFinancialNlpScorer(
                editorial_terms=cfg.editorial_terms,
                bullish_phrases=cfg.bullish_terms,
                bearish_phrases=cfg.bearish_terms,
                fuzzy_threshold_ratio=cfg.local_nlp_fuzzy_threshold_ratio,
            )
            if cfg.local_nlp_enabled
            else None
        )

    def _score_hits_with_inversion(
        self, text: str
    ) -> Tuple[List[str], List[str], List[str]]:
        flips = list(self._flip_auto.iter_matches(text))
        win = self.cfg.polarity_flip_window_chars

        # Каждый инвертор переворачивает ТОЛЬКО ближайший следующий маркер в окне polarity_flip_window_chars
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
        ev = match.event
        text = ev.combined_text
        is_8k = ev.sec_form_type == "8-K"

        rumor_hits = list(self._rumor_auto.iter_matches(text))
        is_rumor = bool(rumor_hits)

        # 1. Жёсткий Editorial/Opinion-фильтр и фильтр рекапов прошлого движения цены (пропускает SEC Form 8-K)
        if self._local_nlp is not None and not is_8k:
            is_ed, ed_reason = self._local_nlp.detect_editorial(ev.title, ev.body, allow_question_filter=True)
            if is_ed:
                return ClassificationVerdict(
                    symbol=symbol.upper(),
                    side="NEUTRAL",
                    confidence_ratio=0.35,
                    impact_score=3,
                    is_rumor=True,
                    engine=self.engine_name,
                    classify_ts_ms=now_ms,
                    reason=ed_reason or "editorial_filter",
                )
            if self.cfg.fast_api_block_price_recap:
                is_recap, recap_reason = self._local_nlp.detect_price_recap(ev.title, ev.body)
                if is_recap:
                    return ClassificationVerdict(
                        symbol=symbol.upper(),
                        side="NEUTRAL",
                        confidence_ratio=0.30,
                        impact_score=2,
                        is_rumor=False,
                        engine=self.engine_name,
                        classify_ts_ms=now_ms,
                        reason=recap_reason or "price_recap_filter",
                        is_price_recap=True,
                    )

        if is_rumor:
            return ClassificationVerdict(
                symbol=symbol.upper(),
                side="NEUTRAL",
                confidence_ratio=0.35,
                impact_score=3,
                is_rumor=True,
                engine=self.engine_name,
                classify_ts_ms=now_ms,
                reason=f"rumor:{rumor_hits[0].pattern}",
            )

        bull_hits, bear_hits, inverted_notes = self._score_hits_with_inversion(text)

        # 2. Жёсткий bypass разрешён ТОЛЬКО если нет слухов, редакторских маркеров и инверторов смысла
        if match.hard_rule_side is not None and not inverted_notes:
            impact = 9 if is_8k else 8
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

        # 3. В смешанных отчётах ("beats estimates, cuts guidance") снижение прогноза перевешивает прошлый квартал
        if any("cuts guidance" in b or "cut guidance" in b for b in bear_hits) and bull_hits:
            bear_hits.append("guidance_override")

        bull_score = len(bull_hits)
        bear_score = len(bear_hits)
        total = bull_score + bear_score

        nlp: Optional[LocalNlpAssessment] = None
        if self._local_nlp is not None:
            nlp = self._local_nlp.analyze(
                ev.title,
                ev.body,
                allow_question_filter=not is_8k,
                compute_fuzzy=(total == 0 or bull_score == bear_score),
            )

        # 4. Если словарь не нашёл однозначных совпадений -> полуумный локальный NLP (RapidFuzz -> сильный VADER)
        # На медленных RSS-агрегаторах zero-lexicon rescue отключён (там эмоциональные маркет-рекапы, не молнии)
        is_slow_rss = "rss" in ev.source.lower()
        if total == 0 or bull_score == bear_score:
            if nlp is not None and not inverted_notes and not is_slow_rss:
                if nlp.fuzzy_side is not None and nlp.fuzzy_phrase is not None:
                    conf = round(min(0.85, 0.72 + 0.13 * nlp.fuzzy_score_ratio), 4)
                    return ClassificationVerdict(
                        symbol=symbol.upper(),
                        side=nlp.fuzzy_side,
                        confidence_ratio=conf,
                        impact_score=7,
                        is_rumor=False,
                        engine=self.engine_name,
                        classify_ts_ms=now_ms,
                        reason=f"fuzzy_nlp:{nlp.fuzzy_phrase}({nlp.fuzzy_score_ratio:.2f})",
                    )
                if abs(nlp.compound) >= self.cfg.local_nlp_rescue_threshold:
                    rescued_side: VerdictSide = "LONG" if nlp.compound > 0.0 else "SHORT"
                    conf = round(min(0.84, 0.58 + 0.30 * abs(nlp.compound)), 4)
                    imp = 7 if abs(nlp.compound) >= 0.65 else 6
                    return ClassificationVerdict(
                        symbol=symbol.upper(),
                        side=rescued_side,
                        confidence_ratio=conf,
                        impact_score=imp,
                        is_rumor=False,
                        engine=self.engine_name,
                        classify_ts_ms=now_ms,
                        reason=f"vader_nlp(compound={nlp.compound:+.2f})",
                    )

            return ClassificationVerdict(
                symbol=symbol.upper(),
                side="NEUTRAL",
                confidence_ratio=0.50,
                impact_score=4,
                is_rumor=False,
                engine=self.engine_name,
                classify_ts_ms=now_ms,
                reason=f"ambiguous(bull={bull_score},bear={bear_score})",
            )

        dominant = max(bull_score, bear_score)
        side: VerdictSide = "LONG" if bull_score > bear_score else "SHORT"

        # 5. Защита от ложных лексикон-срабатываний: одиночный термин противоречит сильному финансовому VADER -> NEUTRAL
        if (
            nlp is not None
            and dominant == 1
            and not is_8k
            and not inverted_notes
        ):
            thr = self.cfg.local_nlp_conflict_threshold
            if (side == "LONG" and nlp.compound <= -thr) or (side == "SHORT" and nlp.compound >= thr):
                return ClassificationVerdict(
                    symbol=symbol.upper(),
                    side="NEUTRAL",
                    confidence_ratio=0.48,
                    impact_score=4,
                    is_rumor=False,
                    engine=self.engine_name,
                    classify_ts_ms=now_ms,
                    reason=f"nlp_conflict:{side}(vader={nlp.compound:+.2f})",
                )

        dominance_ratio = dominant / float(total)
        confidence = min(0.95, 0.65 + 0.15 * dominance_ratio + 0.06 * min(dominant, 3))
        vader_note = ""
        if nlp is not None:
            if (side == "LONG" and nlp.compound >= 0.25) or (side == "SHORT" and nlp.compound <= -0.25):
                confidence = min(0.95, confidence + 0.04)
            vader_note = f"|vader={nlp.compound:+.2f}"

        impact = 6 + min(dominant, 2) + (1 if is_8k else 0)
        impact = max(1, min(10, impact))
        terms_preview = ",".join((bull_hits if side == "LONG" else bear_hits)[:3])
        prefix = "inverted:" if inverted_notes else "lexicon:"

        return ClassificationVerdict(
            symbol=symbol.upper(),
            side=side,
            confidence_ratio=round(confidence, 4),
            impact_score=impact,
            is_rumor=False,
            engine=self.engine_name,
            classify_ts_ms=now_ms,
            reason=f"{prefix}{terms_preview}{vader_note}",
        )
