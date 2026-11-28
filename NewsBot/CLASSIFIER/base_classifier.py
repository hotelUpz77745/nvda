# Path: NewsBot/CLASSIFIER/base_classifier.py
# Role: Абстрактный контракт Tier-1 классификатора смысла и направления новости

from __future__ import annotations

from abc import ABC, abstractmethod

from NewsBot.CORE.models import ClassificationVerdict, PrefilterMatch


class BaseNewsClassifier(ABC):
    """Единый интерфейс для rule_lexicon, hybrid, onnx_encoder, slm_logit и fast_api."""

    engine_name: str = "base"

    @abstractmethod
    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        raise NotImplementedError

    async def start_warmup(self) -> None:
        return None

    async def aclose(self) -> None:
        return None
