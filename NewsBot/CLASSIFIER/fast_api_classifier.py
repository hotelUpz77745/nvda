# Path: NewsBot/CLASSIFIER/fast_api_classifier.py
# Role: Опциональный быстрый внешний LLM-классификатор со строгим JSON (Groq / Cerebras)

from __future__ import annotations

import asyncio
import os
import time
from typing import Any, Callable, Dict, Optional

import requests

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CORE.config_loader import ClassifierConfig
from NewsBot.CORE.fast_json import loads_json
from NewsBot.CORE.models import ClassificationVerdict, PrefilterMatch, VerdictSide
from NewsBot.INGESTION.base_feed import is_placeholder_secret

FastApiTransportFn = Callable[[str, Dict[str, str], Dict[str, Any], float], Dict[str, Any]]


class FastApiLlmClassifier(BaseNewsClassifier):
    """Опциональный Tier-1 классификатор через OpenAI-совместимый быстрый API (только если явно включён)."""

    engine_name: str = "fast_api"

    def __init__(
        self,
        cfg: ClassifierConfig,
        api_key: Optional[str] = None,
        transport: Optional[FastApiTransportFn] = None,
        now_ms_fn: Callable[[], int] = lambda: int(time.time() * 1000),
    ):
        self.cfg = cfg
        self.api_key: str = api_key if api_key is not None else os.environ.get(cfg.fast_api_key_env, "")
        self._transport = transport
        self._now_ms_fn = now_ms_fn
        self._session = requests.Session()
        if self._transport is None and not self.cfg.fast_api_url:
            raise ValueError("classifier.fast_api_url must be set when engine='fast_api'")

    def _call_sync(self, symbol: str, text: str) -> Dict[str, Any]:
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        model_name = self.cfg.fast_api_model or "openai/gpt-oss-20b"
        payload: Dict[str, Any] = {
            "model": model_name,
            "temperature": 0.0,
            "max_completion_tokens": 256,
            "response_format": {"type": "json_object"},
            "messages": [
                {
                    "role": "system",
                    "content": (
                        "You are an intraday breaking-news catalyst classifier for Binance Futures. "
                        "Classify ONLY immediate price-moving breaking news for the given symbol. "
                        "Editorial, analysis, recaps, rumors, or non-catalysts -> side=NEUTRAL, impact_score<=4. "
                        "Return strict JSON: "
                        '{"side":"LONG"|"SHORT"|"NEUTRAL","confidence_ratio":0..1,"impact_score":1..10,"is_rumor":bool,"reason":"short"}'
                    ),
                },
                {"role": "user", "content": f"Symbol: {symbol}\nNews: {text[:600]}"},
            ],
        }
        if "gpt-oss" in model_name.lower():
            payload["reasoning_effort"] = "low"
        url = str(self.cfg.fast_api_url or "")
        if self._transport is not None:
            return self._transport(url, headers, payload, self.cfg.fast_api_timeout_sec)
        resp = self._session.post(url, headers=headers, json=payload, timeout=self.cfg.fast_api_timeout_sec)
        resp.raise_for_status()
        data = resp.json()
        return data if isinstance(data, dict) else {}

    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        if self._transport is None and is_placeholder_secret(self.api_key):
            return ClassificationVerdict(
                symbol=symbol.upper(),
                side="NEUTRAL",
                confidence_ratio=0.0,
                impact_score=1,
                is_rumor=False,
                engine=self.engine_name,
                classify_ts_ms=self._now_ms_fn(),
                reason="missing_api_key",
            )
        raw = await asyncio.to_thread(self._call_sync, symbol.upper(), match.event.combined_text)
        choices = raw.get("choices")
        content = ""
        if isinstance(choices, list) and choices and isinstance(choices[0], dict):
            msg = choices[0].get("message")
            if isinstance(msg, dict):
                content = str(msg.get("content") or "")
        parsed = loads_json(content) if content else {}
        side_raw = str(parsed.get("side") or "NEUTRAL").upper().strip()
        side: VerdictSide = side_raw if side_raw in ("LONG", "SHORT", "NEUTRAL") else "NEUTRAL"  # type: ignore[assignment]
        conf = max(0.0, min(1.0, float(parsed.get("confidence_ratio", 0.5))))
        impact = max(1, min(10, int(parsed.get("impact_score", 5))))
        is_rumor = bool(parsed.get("is_rumor", False))
        reason = str(parsed.get("reason") or "fast_api_json")

        return ClassificationVerdict(
            symbol=symbol.upper(),
            side=side,
            confidence_ratio=round(conf, 4),
            impact_score=impact,
            is_rumor=is_rumor,
            engine=self.engine_name,
            classify_ts_ms=self._now_ms_fn(),
            reason=reason,
        )
