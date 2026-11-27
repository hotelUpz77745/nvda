# Path: NewsBot/PREFILTER/explainer.py
# Role: Пошаговый «рентген» (X-Ray) работы Tier-0 (Ахо-Корасик) и Tier-1 (формула оценки / ИИ) для демонстрации

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional, Tuple

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CLASSIFIER.rule_classifier import RuleLexiconClassifier
from NewsBot.CORE.config_loader import NewsStrategyPassport
from NewsBot.CORE.models import ClassificationVerdict, NewsEvent, PrefilterMatch
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper


@dataclass(frozen=True, slots=True)
class XRayTrace:
    """Подробная пошаговая расшифровка того, почему алгоритм/ИИ выдал именно такое решение."""

    engine_badge: str
    alias_hits_desc: Tuple[str, ...]
    trigger_hits_desc: Tuple[str, ...]
    negation_hits_desc: Tuple[str, ...]
    min_proximity_chars: Optional[int]
    hard_phrase_desc: Optional[str]
    bull_hits: Tuple[str, ...]
    bear_hits: Tuple[str, ...]
    rumor_hits: Tuple[str, ...]
    formula_breakdown: str
    trade_preview: str


class NewsScoringExplainer:
    """Снимает прозрачный X-Ray слепок с боевых EntityWatchlistMapper и Classifier без изменения их логики."""

    def __init__(
        self,
        passport: NewsStrategyPassport,
        prefilter: EntityWatchlistMapper,
        classifier: BaseNewsClassifier,
    ):
        self.passport = passport
        self.prefilter = prefilter
        self.classifier = classifier

    def _engine_badge(self) -> str:
        eng = self.passport.classifier.engine
        if eng == "rule_lexicon":
            return "АЛГОРИТМ (rule_lexicon: Ахо-Корасик + словари + формула, БЕЗ ИИ)"
        if eng == "onnx_encoder":
            return "ЛОКАЛЬНАЯ ИИ-МОДЕЛЬ (onnx_encoder: INT8 DeBERTa/FinBERT на CPU)"
        if eng == "slm_logit":
            return "ЛОКАЛЬНАЯ ИИ-МОДЕЛЬ (slm_logit: Single-Token Prefill логиты на GPU)"
        return f"ВНЕШНЯЯ ИИ-МОДЕЛЬ ({eng}: LLM JSON API)"

    def explain(
        self,
        event: NewsEvent,
        match: Optional[PrefilterMatch],
        verdict: Optional[ClassificationVerdict],
    ) -> XRayTrace:
        text = event.combined_text
        alias_hits = list(self.prefilter._alias_auto.iter_matches(text))
        trigger_hits = list(self.prefilter._trigger_auto.iter_matches(text))
        neg_hits = list(self.prefilter._negation_auto.iter_matches(text))
        hard_hits = list(self.prefilter._hard_phrase_auto.iter_matches(text))

        alias_desc = tuple(f"'{h.pattern}'@{h.start}->{h.payload}" for h in alias_hits[:8])
        trig_desc = tuple(f"'{h.pattern}'@{h.start}({h.payload})" for h in trigger_hits[:8])
        neg_desc = tuple(f"'{h.pattern}'@{h.start}({h.payload})" for h in neg_hits[:6])
        hard_desc = f"'{hard_hits[0].pattern}' -> {hard_hits[0].payload}" if hard_hits else None

        min_prox: Optional[int] = None
        for al in alias_hits:
            for tr in trigger_hits:
                if al.payload == tr.payload:
                    d = self.prefilter._min_distance(al, tr)
                    min_prox = d if min_prox is None else min(min_prox, d)

        bull_hits: Tuple[str, ...] = ()
        bear_hits: Tuple[str, ...] = ()
        rumor_hits: Tuple[str, ...] = ()
        formula = "Tier-1 не вызывался (новость отсеяна на Tier-0)."

        if isinstance(self.classifier, RuleLexiconClassifier):
            bull_hits = tuple(dict.fromkeys(h.pattern for h in self.classifier._bull_auto.iter_matches(text)))
            bear_hits = tuple(dict.fromkeys(h.pattern for h in self.classifier._bear_auto.iter_matches(text)))
            rumor_hits = tuple(dict.fromkeys(h.pattern for h in self.classifier._rumor_auto.iter_matches(text)))

        if verdict is not None:
            cl = self.passport.classifier
            if match is not None and match.hard_rule_side is not None and not verdict.is_rumor:
                formula = (
                    f"HARD-RULE BYPASS ('{match.hard_rule_reason}'): "
                    f"conf={verdict.confidence_ratio:.2f} (порог >={cl.min_confidence_ratio:.2f}), "
                    f"impact={verdict.impact_score}/10 (порог >={cl.min_impact_score})"
                )
            elif isinstance(self.classifier, RuleLexiconClassifier):
                b, s = len(bull_hits), len(bear_hits)
                tot = b + s
                if tot == 0 or b == s:
                    formula = f"bull={b} vs bear={s} -> ничья/нет маркеров -> NEUTRAL (conf=0.50 < {cl.min_confidence_ratio:.2f})"
                else:
                    dom = max(b, s)
                    dom_r = dom / float(tot)
                    sec_bonus = 1 if (match and match.event.sec_form_type == "8-K") else 0
                    formula = (
                        f"bull={b} vs bear={s} -> dominance={dom}/{tot}={dom_r:.2f} | "
                        f"conf=min(0.95, 0.65 + 0.15*{dom_r:.2f} + 0.06*{min(dom,3)})={verdict.confidence_ratio:.2f} "
                        f"(порог >={cl.min_confidence_ratio:.2f}) | "
                        f"impact=6 + {min(dom,2)} + {sec_bonus}(8-K) = {verdict.impact_score}/10 (порог >={cl.min_impact_score})"
                    )
            else:
                formula = (
                    f"AI output: side={verdict.side}, conf={verdict.confidence_ratio:.2f} (>={cl.min_confidence_ratio:.2f}), "
                    f"impact={verdict.impact_score}/10 (>={cl.min_impact_score}), reason={verdict.reason}"
                )

        sl = self.passport.stop_loss
        ex = self.passport.exit_management
        sl_desc = (
            f"виртуальный триггер {sl.atr.multiplier}xATR({sl.atr.timeframe},p={sl.atr.period}) из кэша (обновл. {sl.atr.refresh_sec:.0f}с)"
            if sl.mode == "atr"
            else f"виртуальный триггер {sl.fixed_pct_from_entry.distance_from_entry_ratio*100:.2f}%"
        )
        tr = ex.trailing
        preview = (
            f"Сайз=${self.passport.capital.fixed_notional_usd:.2f} | "
            f"Вход={self.passport.entry_execution.order_type} | "
            f"SL={sl_desc} | "
            f"BE=+{ex.breakeven.trigger_profit_ratio*100:.1f}% | "
            f"Трейл=max({tr.activation_atr_multiplier}xATR,{tr.activation_fixed_ratio*100:.1f}%) / "
            f"откат max({tr.callback_atr_multiplier}xATR,{tr.callback_fixed_ratio*100:.1f}%) | "
            f"MaxHold={ex.max_hold_sec}с"
        )
        return XRayTrace(
            engine_badge=self._engine_badge(),
            alias_hits_desc=alias_desc,
            trigger_hits_desc=trig_desc,
            negation_hits_desc=neg_desc,
            min_proximity_chars=min_prox,
            hard_phrase_desc=hard_desc,
            bull_hits=bull_hits,
            bear_hits=bear_hits,
            rumor_hits=rumor_hits,
            formula_breakdown=formula,
            trade_preview=preview,
        )
