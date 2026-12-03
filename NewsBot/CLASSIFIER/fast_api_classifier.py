# Path: NewsBot/CLASSIFIER/fast_api_classifier.py
# Role: Прогретый async LLM-классификатор (Groq / OpenAI-compatible) с картой активов и барьерами recap/entity

from __future__ import annotations

import asyncio
import contextlib
import datetime
import inspect
import os
import time
from typing import Any, Callable, Dict, Optional

import aiohttp

from API.BINANCE.rest_client import apply_tcp_nodelay, make_nodelay_connector
from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.config_loader import ClassifierConfig
from NewsBot.CORE.fast_json import loads_json
from NewsBot.CORE.models import ClassificationVerdict, PrefilterMatch, VerdictSide
from NewsBot.INGESTION.base_feed import is_placeholder_secret

FastApiTransportFn = Callable[[str, Dict[str, str], Dict[str, Any], float], Any]

_INSTITUTIONAL_SYSTEM_PROMPT = (
    "You are a ruthless institutional intraday breaking-news catalyst classifier for Binance USD-M Futures.\n"
    "Your default verdict is NEUTRAL. False positives lose money to fees and adverse selection.\n"
    "ASSET IDENTITY MAP (STRICT — NEVER CONFUSE RELATED ENTITIES):\n"
    "- TRUMPUSDT: Official $TRUMP meme token ONLY. NOT WLFI, NOT World Liberty Financial, NOT $USD1, NOT MELANIA, NOT DJT stock, NOT general political/tariff news unrelated to $TRUMP.\n"
    "- WLFIUSDT: World Liberty Financial ($WLFI) governance token and its $USD1 stablecoin ecosystem ONLY.\n"
    "- NVDAUSDT: NVIDIA Corp (unexpected CEO exit/reinstatement, US BIS/government export bans or lifts, DOJ/antitrust charges, earnings/guidance shocks).\n"
    "- TSLAUSDT: Tesla Inc (deliveries, FSD/robotaxi approval or ban, NHTSA recall, Musk role at Tesla — NOT SpaceX/xAI unless directly impacting Tesla).\n"
    "- BTCUSDT: Bitcoin (emergency Fed/FOMC move, Spot ETF approval/rejection, sovereign reserve, major exchange hack).\n"
    "- DOGEUSDT: Dogecoin ($DOGE token — NOT US federal government agency D.O.G.E unless directly mentioning Dogecoin).\n"
    "- MSTRUSDT: Strategy / MicroStrategy (ONLY surprise mega BTC purchases >= $500M, unexpected BTC sales, surprise equity/convertible debt shock, SEC enforcement).\n"
    "- COINUSDT: Coinbase Global (SEC/CFTC/DOJ enforcement/dismissal, hacks, earnings shock, major listings/delistings).\n\n"
    "IMPACT SCORE CALIBRATION (STRICT 1-10):\n"
    "- 1-4 (ALWAYS NEUTRAL): noise, blog/article recaps, routine/scheduled events, corporate PR/compliance hires, small routine purchases, political talk with no confirmed policy action.\n"
    "- 5-7 (DO NOT INFLATE TO 8): real news with mild/mixed/already-priced-in impact (< 2% expected move).\n"
    "- 8-10 (RARE — TRADEABLE): ONLY immediate, unexpected, confirmed, first-hand Tier-1 shock likely to move Binance Futures > 2-5% within minutes.\n\n"
    "STRICT ANTI-TRAP RULES:\n"
    "1. ENTITY MATCH: If the news is primarily about a DIFFERENT asset than the requested Symbol -> side='NEUTRAL', entity_match=false, impact_score<=2.\n"
    "2. NO PRICE-ACTION RECAPS OR MIXED BLOG SUMMARIES: Headlines reporting already-happened price moves "
    "(e.g. 'sets fresh all-time low', 'plunged 50%', 'sinks further', 'extends losses', 'recovers from depeg/crash') WITHOUT a brand-new official fundamental catalyst -> "
    "side='NEUTRAL', is_price_recap=true, impact_score<=3. NEVER trade a trailing secondary clause inside a price-recap headline!\n"
    "3. NO ROUTINE/EXPECTED DISCLOSURES: Strategy (MSTR) buys BTC almost every Monday — routine weekly purchases under $500M (or < 1% of existing holdings) are priced-in noise -> side='NEUTRAL', impact_score<=4.\n"
    "4. CORPORATE PR / COMPLIANCE != GOVERNMENT SANCTIONS: A company voluntarily announcing internal 'national security', 'export-control compliance measures', or hiring a Chief Compliance Officer is defensive PR -> side='NEUTRAL', impact_score<=4. Only actual US government/BIS/DOJ bans, charges, or sanctions are bearish Tier-1 shocks!\n"
    "5. NO EDITORIAL / OPINION / SPECULATION / SCHEDULED HEARINGS / UNCONFIRMED RUMORS -> side='NEUTRAL', is_rumor=true if unconfirmed, impact_score<=4.\n"
    "6. NOVELTY VS REHASH / RETROSPECTIVES / MONTHLY REPORTS (CRITICAL — CHECK RECENT NEWS MEMORY & CurrentUTC): "
    "You are given RECENT NEWS MEMORY (last 72h already known to the market) and CurrentUTC. "
    "If the incoming headline/body is a rehash, magazine/newspaper feature column, summary of a prior-day hearing/testimony "
    "(e.g. 'following 11-hour closed-door questioning', 'in a summary of Tuesday's interview', 'declined to reaffirm'), "
    "historical background ('date back to 2024', 'under the Biden administration'), or a monthly/weekly research recap "
    "(e.g. 'November 2026', 'monthly research', past-tense mention of an old event like 'CEO left and came back') "
    "-> is_novel_catalyst=false, side='NEUTRAL', impact_score<=4! "
    "HOWEVER, if a BRAND-NEW confirmed official escalation or major new quantitative shock occurs that is NOT already in RECENT NEWS MEMORY "
    "(e.g., DOJ formally issues NEW subpoenas; official regulator/Comptroller confirms a formal probe to Congress for the first time; "
    "stablecoin supply suddenly crashes 38% alongside a new probe; brand-new export ban or SEC lawsuit) -> is_novel_catalyst=true!\n"
    "Return STRICT JSON ONLY:\n"
    '{"side":"LONG"|"SHORT"|"NEUTRAL","confidence_ratio":0.0,"impact_score":1,"is_rumor":false,"is_price_recap":false,"entity_match":true,"is_novel_catalyst":true,"reason":"short_max_8_words"}'
)


def _derive_models_url(chat_url: str) -> str:
    clean = chat_url.strip().rstrip("/")
    marker = "/chat/completions"
    if clean.endswith(marker):
        return clean[: -len(marker)] + "/models"
    return clean


class FastApiLlmClassifier(BaseNewsClassifier):
    """
    Скоростной Tier-1 LLM-классификатор поверх постоянной async aiohttp-сессии:
    - IPv4 + TCP_NODELAY + keepalive_timeout=60s + фоновый GET /models прогрев (0 токенов, $0);
    - жёсткая карта активов и программные барьеры entity_match / is_price_recap.
    """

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
        self.logger = UnifiedLogger("FastApiLlm")
        self._session: Optional[aiohttp.ClientSession] = None
        self._warmup_task: Optional[asyncio.Task[None]] = None
        self._stop_warmup = asyncio.Event()
        self.last_call_mono: float = 0.0
        self.warmup_count: int = 0
        if self._transport is None and not self.cfg.fast_api_url:
            raise ValueError("classifier.fast_api_url must be set when engine='fast_api'")

    def _headers(self) -> Dict[str, str]:
        return {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                connector=make_nodelay_connector(limit=8, keepalive_timeout=60.0),
                timeout=aiohttp.ClientTimeout(total=self.cfg.fast_api_timeout_sec),
            )
        return self._session

    async def warmup_once(self, force: bool = False) -> bool:
        if not self.cfg.fast_api_keepalive_enabled:
            return False
        if self._transport is None and is_placeholder_secret(self.api_key):
            return False
        if not self.cfg.fast_api_url:
            return False
        idle_sec = time.monotonic() - self.last_call_mono
        if not force and self.last_call_mono > 0.0 and idle_sec < self.cfg.fast_api_idle_warmup_sec:
            return False

        models_url = _derive_models_url(str(self.cfg.fast_api_url))
        t0 = time.perf_counter()
        try:
            if self._transport is not None:
                res = self._transport(models_url, self._headers(), {"_warmup": True}, self.cfg.fast_api_timeout_sec)
                if inspect.isawaitable(res):
                    await res
            else:
                session = await self._get_session()
                async with session.get(models_url, headers={"Authorization": f"Bearer {self.api_key}"}) as resp:
                    apply_tcp_nodelay(resp)
                    await resp.read()
            self.last_call_mono = time.monotonic()
            self.warmup_count += 1
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            if self.warmup_count == 1:
                self.logger.info(
                    f"[LLM_WARMUP] Groq TLS session warm ({elapsed_ms:.1f}ms, interval={self.cfg.fast_api_keepalive_interval_sec:.0f}s)"
                )
            else:
                self.logger.debug(f"[LLM_WARMUP] Keep-alive OK ({elapsed_ms:.1f}ms, #{self.warmup_count})")
            return True
        except Exception as exc:
            self.logger.warning(f"[LLM_WARMUP] Keep-alive failed ({type(exc).__name__}: {exc})")
            return False

    async def start_warmup(self) -> None:
        if not self.cfg.fast_api_keepalive_enabled:
            return
        if self._transport is None and is_placeholder_secret(self.api_key):
            return
        if self._warmup_task is not None and not self._warmup_task.done():
            return
        self._stop_warmup.clear()
        await self.warmup_once(force=True)
        self._warmup_task = asyncio.create_task(self._warmup_loop(), name="groq_llm_warmup")

    async def _warmup_loop(self) -> None:
        interval = max(5.0, float(self.cfg.fast_api_keepalive_interval_sec))
        while not self._stop_warmup.is_set():
            try:
                await asyncio.wait_for(self._stop_warmup.wait(), timeout=interval)
                break
            except asyncio.TimeoutError:
                await self.warmup_once(force=False)
            except asyncio.CancelledError:
                break

    async def aclose(self) -> None:
        self._stop_warmup.set()
        if self._warmup_task is not None and not self._warmup_task.done():
            self._warmup_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._warmup_task
        self._warmup_task = None
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    def _build_payload(self, match: PrefilterMatch, symbol: str) -> Dict[str, Any]:
        ev = match.event
        now_ms = self._now_ms_fn()
        now_utc_s = datetime.datetime.fromtimestamp(now_ms / 1000.0, tz=datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        age_sec = max(0.0, (now_ms - int(ev.source_ts_ms)) / 1000.0)
        terms = ", ".join(match.terms_for(symbol)[:6]) or "none"
        sec_info = f"{ev.sec_form_type}({','.join(ev.sec_items)})" if ev.sec_form_type else "none"
        body_clean = " ".join((ev.body or "").split())
        title_clean = " ".join((ev.title or "").split())
        body_part = f"\nBody: {body_clean[:1000]}" if (body_clean and body_clean.lower() != title_clean.lower()) else ""
        mem_part = f"\n{match.memory_context}\n" if (match.memory_context and match.memory_context.strip()) else "\n"
        user_msg = (
            f"CurrentUTC: {now_utc_s} | Symbol: {symbol}\n"
            f"Source: {ev.source}" + (f" ({ev.author})" if ev.author else "") + f" | AgeSec: {age_sec:.1f}\n"
            f"MatchedTerms: {terms} | SEC8K: {sec_info}"
            f"{mem_part}"
            f"Title: {title_clean[:300]}{body_part}"
        )
        model_name = self.cfg.fast_api_model or "openai/gpt-oss-120b"
        model_low = model_name.lower()
        is_reasoning = ("gpt-oss" in model_low) or ("qwen3" in model_low)
        payload: Dict[str, Any] = {
            "model": model_name,
            "temperature": 0.0,
            "max_completion_tokens": 768 if is_reasoning else 256,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": _INSTITUTIONAL_SYSTEM_PROMPT},
                {"role": "user", "content": user_msg},
            ],
        }
        if "gpt-oss" in model_low:
            payload["reasoning_effort"] = "low"
        return payload

    async def _post_chat_async(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        url = str(self.cfg.fast_api_url or "")
        headers = self._headers()
        self.last_call_mono = time.monotonic()
        if self._transport is not None:
            res = self._transport(url, headers, payload, self.cfg.fast_api_timeout_sec)
            if inspect.isawaitable(res):
                res = await res
            return res if isinstance(res, dict) else {}

        session = await self._get_session()
        async with session.post(url, headers=headers, json=payload) as resp:
            apply_tcp_nodelay(resp)
            if resp.status >= 400:
                txt = await resp.text()
                raise RuntimeError(f"FastAPI LLM HTTP {resp.status}: {txt[:240]}")
            data = await resp.json()
            return data if isinstance(data, dict) else {}

    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        sym_u = symbol.upper().strip()
        if self._transport is None and is_placeholder_secret(self.api_key):
            return ClassificationVerdict(
                symbol=sym_u,
                side="NEUTRAL",
                confidence_ratio=0.0,
                impact_score=1,
                is_rumor=False,
                engine=self.engine_name,
                classify_ts_ms=self._now_ms_fn(),
                reason="missing_api_key",
            )
        payload = self._build_payload(match, sym_u)
        raw = await self._post_chat_async(payload)
        choices = raw.get("choices")
        content = ""
        if isinstance(choices, list) and choices and isinstance(choices[0], dict):
            msg = choices[0].get("message")
            if isinstance(msg, dict):
                content = str(msg.get("content") or "")
        content = content.strip()
        if content.startswith("```"):
            lines = [ln for ln in content.splitlines() if not ln.strip().startswith("```")]
            content = "\n".join(lines).strip()
        parsed = loads_json(content) if content else {}
        side_raw = str(parsed.get("side") or "NEUTRAL").upper().strip()
        side: VerdictSide = side_raw if side_raw in ("LONG", "SHORT", "NEUTRAL") else "NEUTRAL"  # type: ignore[assignment]
        conf = max(0.0, min(1.0, float(parsed.get("confidence_ratio", 0.5))))
        impact = max(1, min(10, int(parsed.get("impact_score", 5))))
        is_rumor = bool(parsed.get("is_rumor", False))
        is_price_recap = bool(parsed.get("is_price_recap", False))
        entity_match = bool(parsed.get("entity_match", True))
        is_novel_catalyst = bool(parsed.get("is_novel_catalyst", True))
        reason = str(parsed.get("reason") or "fast_api_json")

        # Жёсткие программные барьеры поверх ответа модели (управляются из паспорта!)
        if self.cfg.fast_api_enforce_entity_match and not entity_match and side != "NEUTRAL":
            side = "NEUTRAL"
            impact = min(impact, 2)
            reason = f"wrong_entity:{reason}"
        elif self.cfg.fast_api_block_price_recap and is_price_recap and side != "NEUTRAL":
            side = "NEUTRAL"
            impact = min(impact, 3)
            reason = f"price_recap:{reason}"
        elif self.cfg.fast_api_block_non_novel and not is_novel_catalyst and side != "NEUTRAL":
            side = "NEUTRAL"
            impact = min(impact, 4)
            reason = f"not_novel:{reason}"

        return ClassificationVerdict(
            symbol=sym_u,
            side=side,
            confidence_ratio=round(conf, 4),
            impact_score=impact,
            is_rumor=is_rumor,
            engine=self.engine_name,
            classify_ts_ms=self._now_ms_fn(),
            reason=reason,
            is_price_recap=is_price_recap,
            entity_match=entity_match,
            is_novel_catalyst=is_novel_catalyst,
        )
