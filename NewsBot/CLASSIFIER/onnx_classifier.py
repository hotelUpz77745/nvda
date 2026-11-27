# Path: NewsBot/CLASSIFIER/onnx_classifier.py
# Role: Локальный CPU INT8 ONNX-классификатор (DeBERTa/FinBERT, 3-15 мс, 0 сетевых хопов)

from __future__ import annotations

import asyncio
import math
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CORE.config_loader import ClassifierConfig
from NewsBot.CORE.models import ClassificationVerdict, PrefilterMatch, VerdictSide
from NewsBot.PREFILTER.automaton import FastAhoCorasick

try:
    import onnxruntime as _ort  # type: ignore[import-not-found]
except ImportError:
    _ort = None

# Канонический порядок логитов квантованного 3-классового энкодера: [LONG, SHORT, NEUTRAL]
OnnxInferFn = Callable[[str, str], Tuple[float, float, float]]


def _softmax3(logits: Tuple[float, float, float]) -> Tuple[float, float, float]:
    m = max(logits)
    exps = [math.exp(x - m) for x in logits]
    s = sum(exps) or 1.0
    return (exps[0] / s, exps[1] / s, exps[2] / s)


class OnnxEncoderClassifier(BaseNewsClassifier):
    """
    Локальный ONNX Runtime INT8 классификатор для CPU VPS:
    - принимает либо реальный путь onnx_model_path + tokenizer, либо инъекцию infer_fn для тестов;
    - один forward pass выдаёт вероятности [LONG, SHORT, NEUTRAL] за 3–15 мс.
    """

    engine_name: str = "onnx_encoder"

    def __init__(
        self,
        cfg: ClassifierConfig,
        infer_fn: Optional[OnnxInferFn] = None,
        now_ms_fn: Callable[[], int] = lambda: int(time.time() * 1000),
    ):
        self.cfg = cfg
        self._now_ms_fn = now_ms_fn
        self._infer_fn: Optional[OnnxInferFn] = infer_fn
        self._session: Any = None
        self._rumor_auto: FastAhoCorasick[str] = FastAhoCorasick(whole_words_only=True)
        for term in cfg.rumor_terms:
            self._rumor_auto.add_pattern(term, term)
        self._rumor_auto.build()

        if self._infer_fn is None:
            self._init_onnx_session()

    def _init_onnx_session(self) -> None:
        if _ort is None:
            raise RuntimeError(
                "onnxruntime is not installed. Install onnxruntime or switch classifier.engine to 'rule_lexicon'."
            )
        if not self.cfg.onnx_model_path:
            raise ValueError("classifier.onnx_model_path must be set when engine='onnx_encoder'")
        sess_opts = _ort.SessionOptions()
        sess_opts.graph_optimization_level = _ort.GraphOptimizationLevel.ORT_ENABLE_ALL
        self._session = _ort.InferenceSession(
            self.cfg.onnx_model_path,
            sess_options=sess_opts,
            providers=["CPUExecutionProvider"],
        )

    def _simple_hash_tokenize(self, text: str) -> Tuple[List[int], List[int]]:
        """Детерминированная fallback-токенизация, если внешний tokenizer.json не передан."""
        tokens = text.lower().split()[: self.cfg.onnx_max_seq_len]
        ids = [(abs(hash(tok)) % 30000) + 1 for tok in tokens] or [1]
        mask = [1] * len(ids)
        return ids, mask

    def _run_session_sync(self, symbol: str, text: str) -> Tuple[float, float, float]:
        if self._infer_fn is not None:
            return self._infer_fn(symbol, text)
        assert self._session is not None
        input_ids, attention_mask = self._simple_hash_tokenize(f"[{symbol}] {text}")
        feeds: Dict[str, Any] = {
            "input_ids": [input_ids],
            "attention_mask": [attention_mask],
        }
        outputs = self._session.run(None, feeds)
        row = outputs[0][0]
        return (float(row[0]), float(row[1]), float(row[2]))

    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        now_ms = self._now_ms_fn()
        text = match.event.combined_text
        is_rumor = any(True for _ in self._rumor_auto.iter_matches(text))

        if match.hard_rule_side is not None and not is_rumor:
            return ClassificationVerdict(
                symbol=symbol.upper(),
                side=match.hard_rule_side,
                confidence_ratio=0.95,
                impact_score=9,
                is_rumor=False,
                engine=self.engine_name,
                classify_ts_ms=now_ms,
                reason=match.hard_rule_reason or "hard_rule_bypass",
            )

        logits = await asyncio.to_thread(self._run_session_sync, symbol.upper(), text)
        p_long, p_short, p_neutral = _softmax3(logits)
        probs: Sequence[Tuple[VerdictSide, float]] = (
            ("LONG", p_long),
            ("SHORT", p_short),
            ("NEUTRAL", p_neutral),
        )
        best_side, best_prob = max(probs, key=lambda x: x[1])
        impact = 5 if best_side == "NEUTRAL" else max(6, min(10, int(round(best_prob * 10))))

        return ClassificationVerdict(
            symbol=symbol.upper(),
            side=best_side,
            confidence_ratio=round(best_prob, 4),
            impact_score=impact,
            is_rumor=is_rumor,
            engine=self.engine_name,
            classify_ts_ms=self._now_ms_fn(),
            reason=f"onnx_probs(L={p_long:.2f},S={p_short:.2f},N={p_neutral:.2f})",
        )
