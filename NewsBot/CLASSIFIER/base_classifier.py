# Path: NewsBot/CLASSIFIER/base_classifier.py
# Role: Абстрактный интерфейс Tier-1 классификатора BaseNewsClassifier (SRP + DI)

from __future__ import annotations

from abc import ABC, abstractmethod

from NewsBot.CORE.models import ClassificationVerdict, PrefilterMatch


class BaseNewsClassifier(ABC):
    """Единый контракт для rule_lexicon, onnx_encoder, slm_logit и fast_api классификаторов."""

    engine_name: str = "base"

    @abstractmethod
    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        """Оценивает направление (LONG/SHORT/NEUTRAL), confidence_ratio и impact_score (1..10)."""
        raise NotImplementedError
