# Path: NewsBot/CLASSIFIER/classifier_factory.py
# Role: Фабрика создания Tier-1 классификатора строго по паспорту стратегии

from __future__ import annotations

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CLASSIFIER.fast_api_classifier import FastApiLlmClassifier
from NewsBot.CLASSIFIER.onnx_classifier import OnnxEncoderClassifier
from NewsBot.CLASSIFIER.rule_classifier import RuleLexiconClassifier
from NewsBot.CLASSIFIER.slm_logit_classifier import LocalSlmLogitClassifier
from NewsBot.CORE.config_loader import ClassifierConfig


class ClassifierFactory:
    """Создаёт конкретный Tier-1 классификатор по полю classifier.engine."""

    @staticmethod
    def create(cfg: ClassifierConfig) -> BaseNewsClassifier:
        engine = cfg.engine.strip().lower()
        if engine == "rule_lexicon":
            return RuleLexiconClassifier(cfg)
        if engine == "onnx_encoder":
            return OnnxEncoderClassifier(cfg)
        if engine == "slm_logit":
            return LocalSlmLogitClassifier(cfg)
        if engine == "fast_api":
            return FastApiLlmClassifier(cfg)
        raise ValueError(f"Unsupported classifier engine: {cfg.engine}")
