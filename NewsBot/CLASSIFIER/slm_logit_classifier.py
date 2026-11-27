# Path: NewsBot/CLASSIFIER/slm_logit_classifier.py
# Role: Локальный GPU SLM-классификатор по логитам первого токена (Single-Token Prefill, vLLM/llama.cpp)

from __future__ import annotations

import asyncio
import math
import time
from typing import Any, Callable, Dict, Optional

import requests

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CORE.config_loader import ClassifierConfig
from NewsBot.CORE.models import ClassificationVerdict, PrefilterMatch, VerdictSide
from NewsBot.PREFILTER.automaton import FastAhoCorasick

SlmTransportFn = Callable[[str, Dict[str, Any], float], Dict[str, Any]]


class LocalSlmLogitClassifier(BaseNewsClassifier):
    """
    Классификация без генерации JSON — один проход prefill (max_tokens=1, logprobs=5):
    - запрашивает логиты токенов LONG / SHORT / FLAT у локального vLLM / TensorRT-LLM / llama.cpp;
    - задержка 5–15 мс на локальной GPU.
    """

    engine_name: str = "slm_logit"

    def __init__(
        self,
        cfg: ClassifierConfig,
        transport: Optional[SlmTransportFn] = None,
        now_ms_fn: Callable[[], int] = lambda: int(time.time() * 1000),
    ):
        self.cfg = cfg
        self._transport = transport
        self._now_ms_fn = now_ms_fn
        self._session = requests.Session()
        self._rumor_auto: FastAhoCorasick[str] = FastAhoCorasick(whole_words_only=True)
        for term in cfg.rumor_terms:
            self._rumor_auto.add_pattern(term, term)
        self._rumor_auto.build()

        if self._transport is None and not self.cfg.slm_endpoint_url:
            raise ValueError("classifier.slm_endpoint_url must be set when engine='slm_logit'")

    @staticmethod
    def build_prompt(symbol: str, text: str) -> str:
        return (
            f"Classify immediate 1-minute directional price impact for {symbol} futures.\n"
            f"News: {text[:400]}\n"
            f"Answer with a single token (LONG, SHORT, or FLAT).\n"
            f"Verdict:"
        )

    def _call_sync(self, prompt: str) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "model": self.cfg.slm_model_name or "local-slm",
            "prompt": prompt,
            "max_tokens": 1,
            "temperature": 0.0,
            "logprobs": 5,
        }
        url = str(self.cfg.slm_endpoint_url or "")
        if self._transport is not None:
            return self._transport(url, payload, self.cfg.slm_timeout_sec)
        resp = self._session.post(url, json=payload, timeout=self.cfg.slm_timeout_sec)
        resp.raise_for_status()
        data = resp.json()
        return data if isinstance(data, dict) else {}

    @staticmethod
    def parse_top_logprobs(resp: Dict[str, Any]) -> Dict[VerdictSide, float]:
        choices = resp.get("choices")
        if not isinstance(choices, list) or not choices:
            return {"LONG": 0.0, "SHORT": 0.0, "NEUTRAL": 1.0}
        first = choices[0]
        lp_block = first.get("logprobs") if isinstance(first, dict) else None
        top_list = lp_block.get("top_logprobs") if isinstance(lp_block, dict) else None
        raw_map: Dict[str, float] = top_list[0] if (isinstance(top_list, list) and top_list and isinstance(top_list[0], dict)) else {}

        scores: Dict[VerdictSide, float] = {"LONG": 0.0, "SHORT": 0.0, "NEUTRAL": 0.0}
        for tok, logp in raw_map.items():
            clean = str(tok).strip().upper()
            prob = math.exp(float(logp))
            if clean.startswith("LONG") or clean == "L":
                scores["LONG"] += prob
            elif clean.startswith("SHORT") or clean == "S":
                scores["SHORT"] += prob
            elif clean.startswith("FLAT") or clean.startswith("NEUT") or clean == "F":
                scores["NEUTRAL"] += prob

        total = sum(scores.values())
        if total <= 0.0:
            txt = str(first.get("text") or "").strip().upper()
            if "LONG" in txt:
                return {"LONG": 0.85, "SHORT": 0.05, "NEUTRAL": 0.10}
            if "SHORT" in txt:
                return {"LONG": 0.05, "SHORT": 0.85, "NEUTRAL": 0.10}
            return {"LONG": 0.0, "SHORT": 0.0, "NEUTRAL": 1.0}
        return {k: v / total for k, v in scores.items()}

    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        text = match.event.combined_text
        is_rumor = any(True for _ in self._rumor_auto.iter_matches(text))
        prompt = self.build_prompt(symbol.upper(), text)
        resp = await asyncio.to_thread(self._call_sync, prompt)
        probs = self.parse_top_logprobs(resp)
        best_side: VerdictSide = max(probs.keys(), key=lambda k: probs[k])
        best_prob = probs[best_side]
        impact = 5 if best_side == "NEUTRAL" else max(6, min(10, int(round(best_prob * 10))))

        return ClassificationVerdict(
            symbol=symbol.upper(),
            side=best_side,
            confidence_ratio=round(best_prob, 4),
            impact_score=impact,
            is_rumor=is_rumor,
            engine=self.engine_name,
            classify_ts_ms=self._now_ms_fn(),
            reason=f"slm_prefill(L={probs['LONG']:.2f},S={probs['SHORT']:.2f},N={probs['NEUTRAL']:.2f})",
        )
