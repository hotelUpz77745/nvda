# Path: NewsBot/CLASSIFIER/hybrid_classifier.py
# Role: Гибридный Tier-1 классификатор: мгновенный rule_lexicon (<0.3мс) + умный ИИ-фоллбек на неоднозначных новостях

from __future__ import annotations

from typing import Optional

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CLASSIFIER.rule_classifier import RuleLexiconClassifier
from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.config_loader import ClassifierConfig
from NewsBot.CORE.models import ClassificationVerdict, PrefilterMatch


class HybridNewsClassifier(BaseNewsClassifier):
    """
    Двухступенчатый Tier-1 классификатор (лучшее из двух миров):
    1. Fast Path (< 0.3 мс): если rule_lexicon выдал однозначный высокоуверенный вердикт
       (conf >= hybrid_fast_min_confidence_ratio, не слух, нет переворота/смешанных маркеров)
       — возвращаем мгновенно без вызова нейросети;
    2. Smart AI Path: для неоднозначных заголовков (NEUTRAL / низкая уверенность / смешанный отчёт / инверсия)
       делегируем во второй движок (onnx_encoder / fast_api / slm_logit).
       Если ИИ-движок недоступен или ключ не задан — безопасно возвращаем вердикт rule_lexicon.
    """

    engine_name: str = "hybrid"

    def __init__(
        self,
        cfg: ClassifierConfig,
        fast_classifier: Optional[RuleLexiconClassifier] = None,
        fallback_classifier: Optional[BaseNewsClassifier] = None,
    ):
        self.cfg = cfg
        self.fast_classifier = fast_classifier or RuleLexiconClassifier(cfg)
        self.fallback_classifier = fallback_classifier
        self.logger = UnifiedLogger("HybridClassifier")
        self.fast_path_hits: int = 0
        self.ai_escalations: int = 0

    def _should_escalate_to_ai(self, fast_verdict: ClassificationVerdict) -> bool:
        if self.fallback_classifier is None:
            return False
        if fast_verdict.is_rumor or fast_verdict.is_price_recap:
            return False
        if fast_verdict.side == "NEUTRAL":
            return True
        # Никогда не оставлять на Fast Path сигнал, который отсеется по min_impact_score / min_confidence_ratio
        min_fast_conf = max(self.cfg.hybrid_fast_min_confidence_ratio, self.cfg.min_confidence_ratio)
        if fast_verdict.confidence_ratio < min_fast_conf:
            return True
        if fast_verdict.impact_score < self.cfg.min_impact_score:
            return True
        if "inverted:" in fast_verdict.reason or "mixed" in fast_verdict.reason:
            return True
        return False

    async def start_warmup(self) -> None:
        await self.fast_classifier.start_warmup()
        if self.fallback_classifier is not None:
            await self.fallback_classifier.start_warmup()

    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        fast_v = await self.fast_classifier.classify(match, symbol)
        if not self._should_escalate_to_ai(fast_v):
            self.fast_path_hits += 1
            return fast_v

        assert self.fallback_classifier is not None
        self.ai_escalations += 1
        try:
            ai_v = await self.fallback_classifier.classify(match, symbol)
            # Если ИИ-движок не сконфигурирован (вернул missing_api_key / not_configured), не теряем быстрый вердикт
            if any(tag in ai_v.reason for tag in ("missing_api_key", "not_configured", "unavailable", "error")):
                return fast_v
            self.logger.info(
                f"[HYBRID_AI][{symbol}] fast={fast_v.side}({fast_v.confidence_ratio:.2f},{fast_v.reason}) "
                f"-> AI={ai_v.side}({ai_v.confidence_ratio:.2f},imp={ai_v.impact_score},{ai_v.reason})"
            )
            return ai_v
        except Exception as exc:
            self.logger.warning(f"[HYBRID] AI fallback failed ({exc}); keeping fast rule verdict")
            return fast_v

    async def aclose(self) -> None:
        await self.fast_classifier.aclose()
        if self.fallback_classifier is not None:
            await self.fallback_classifier.aclose()
