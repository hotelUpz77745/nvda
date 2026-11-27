# Path: NewsBot/CLASSIFIER/classifier_factory.py
# Role: Фабрика создания Tier-1 классификатора строго по паспорту стратегии (rule_lexicon | hybrid | onnx | slm | fast_api)

from __future__ import annotations

from typing import Optional

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CLASSIFIER.fast_api_classifier import FastApiLlmClassifier
from NewsBot.CLASSIFIER.hybrid_classifier import HybridNewsClassifier
from NewsBot.CLASSIFIER.onnx_classifier import OnnxEncoderClassifier
from NewsBot.CLASSIFIER.rule_classifier import RuleLexiconClassifier
from NewsBot.CLASSIFIER.slm_logit_classifier import LocalSlmLogitClassifier
from NewsBot.CORE.config_loader import ClassifierConfig


class ClassifierFactory:
    """Создаёт конкретный Tier-1 классификатор по полю classifier.engine."""

    @staticmethod
    def _create_single(engine: str, cfg: ClassifierConfig) -> BaseNewsClassifier:
        eng = engine.strip().lower()
        if eng == "rule_lexicon":
            return RuleLexiconClassifier(cfg)
        if eng == "onnx_encoder":
            return OnnxEncoderClassifier(cfg)
        if eng == "slm_logit":
            return LocalSlmLogitClassifier(cfg)
        if eng == "fast_api":
            return FastApiLlmClassifier(cfg)
        raise ValueError(f"Unsupported classifier engine: {engine}")

    @classmethod
    def create(cls, cfg: ClassifierConfig) -> BaseNewsClassifier:
        engine = cfg.engine.strip().lower()
        if engine == "hybrid":
            fb_name = cfg.hybrid_fallback_engine.strip().lower()
            fallback: Optional[BaseNewsClassifier] = None
            if fb_name and fb_name != "rule_lexicon":
                try:
                    fallback = cls._create_single(fb_name, cfg)
                except ValueError:
                    # ИИ-эндпоинт/веса ещё не заданы в конфиге -> гибрид безопасно работает на rule_lexicon
                    fallback = None
            return HybridNewsClassifier(cfg, fast_classifier=RuleLexiconClassifier(cfg), fallback_classifier=fallback)
        return cls._create_single(engine, cfg)
