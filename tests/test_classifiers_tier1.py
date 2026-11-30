# Path: tests/test_classifiers_tier1.py
# Role: Тесты Tier-1 классификаторов: rule_lexicon, onnx_encoder (DI), slm_logit (DI), fast_api (DI)

from __future__ import annotations

import asyncio
import dataclasses
import unittest
from pathlib import Path

from NewsBot.CLASSIFIER.classifier_factory import ClassifierFactory
from NewsBot.CLASSIFIER.fast_api_classifier import FastApiLlmClassifier
from NewsBot.CLASSIFIER.hybrid_classifier import HybridNewsClassifier
from NewsBot.CLASSIFIER.onnx_classifier import OnnxEncoderClassifier
from NewsBot.CLASSIFIER.rule_classifier import RuleLexiconClassifier
from NewsBot.CLASSIFIER.slm_logit_classifier import LocalSlmLogitClassifier
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import NewsEvent, PrefilterMatch

ROOT_DIR = Path(__file__).resolve().parent.parent


class TestClassifiersTier1(unittest.TestCase):
    def setUp(self) -> None:
        app_cfg = StrictConfigLoader.read_json(ROOT_DIR / "NewsBot" / "CFG" / "app.json")
        self.passport = StrictConfigLoader.load_primary_slot_passport(ROOT_DIR / "NewsBot", app_cfg)
        self.cfg = self.passport.classifier

    def _make_match(self, title: str, body: str = "", hard_side=None) -> PrefilterMatch:
        ev = NewsEvent("id1", "tree_news", "db", title, body, None, 1000, 1001)
        return PrefilterMatch(ev, ("NVDAUSDT",), ("CEO",), hard_side, "hard_phrase:test" if hard_side else None, 1002)

    def test_factory_creates_rule_lexicon_and_scores_long_short_neutral(self) -> None:
        primary_clf = ClassifierFactory.create(self.cfg)
        self.assertIsInstance(primary_clf, FastApiLlmClassifier)

        hybrid_clf = ClassifierFactory.create(dataclasses.replace(self.cfg, engine="hybrid"))
        self.assertIsInstance(hybrid_clf, HybridNewsClassifier)

        clf = ClassifierFactory.create(dataclasses.replace(self.cfg, engine="rule_lexicon"))
        self.assertIsInstance(clf, RuleLexiconClassifier)

        v_long = asyncio.run(clf.classify(self._make_match("Nvidia raises guidance and beats estimates"), "NVDAUSDT"))
        self.assertEqual(v_long.side, "LONG")
        self.assertGreaterEqual(v_long.confidence_ratio, self.cfg.min_confidence_ratio)
        self.assertFalse(v_long.is_rumor)

        v_short = asyncio.run(clf.classify(self._make_match("US imposes export ban and sanctions on Nvidia chips"), "NVDAUSDT"))
        self.assertEqual(v_short.side, "SHORT")
        self.assertGreaterEqual(v_short.confidence_ratio, self.cfg.min_confidence_ratio)

        v_rumor = asyncio.run(clf.classify(self._make_match("Unconfirmed rumor that Nvidia cuts guidance"), "NVDAUSDT"))
        self.assertTrue(v_rumor.is_rumor)
        self.assertLess(v_rumor.confidence_ratio, self.cfg.min_confidence_ratio)

    def test_onnx_classifier_with_injected_inference(self) -> None:
        clf = OnnxEncoderClassifier(self.cfg, infer_fn=lambda sym, txt: (3.2, -1.0, -0.5))
        v = asyncio.run(clf.classify(self._make_match("Nvidia Blackwell demand surges"), "NVDAUSDT"))
        self.assertEqual(v.side, "LONG")
        self.assertGreater(v.confidence_ratio, 0.90)

    def test_slm_logit_classifier_single_token_prefill(self) -> None:
        def _fake_slm(_url, _payload, _timeout):
            return {
                "choices": [
                    {
                        "text": " SHORT",
                        "logprobs": {"top_logprobs": [{" SHORT": -0.08, " FLAT": -2.8, " LONG": -4.2}]},
                    }
                ]
            }

        clf = LocalSlmLogitClassifier(self.cfg, transport=_fake_slm)
        v = asyncio.run(clf.classify(self._make_match("Trump announces 60% chip tariffs immediately"), "NVDAUSDT"))
        self.assertEqual(v.side, "SHORT")
        self.assertGreater(v.confidence_ratio, 0.85)

    def test_fast_api_classifier_strict_json(self) -> None:
        def _fake_api(_url, _headers, _payload, _timeout):
            return {
                "choices": [
                    {
                        "message": {
                            "content": '{"side":"LONG","confidence_ratio":0.88,"impact_score":9,"is_rumor":false,"reason":"SEC drops suit"}'
                        }
                    }
                ]
            }

        clf = FastApiLlmClassifier(self.cfg, api_key="test", transport=_fake_api)
        v = asyncio.run(clf.classify(self._make_match("SEC drops lawsuit against Coinbase"), "COINUSDT"))
        self.assertEqual(v.side, "LONG")
        self.assertAlmostEqual(v.confidence_ratio, 0.88)
        self.assertEqual(v.impact_score, 9)


if __name__ == "__main__":
    unittest.main()
