# Path: NewsBot/CLASSIFIER/fast_api_classifier.py
# Role: Прогретый async LLM-классификатор (Groq / OpenAI-compatible) с картой активов и барьерами recap/entity

from __future__ import annotations

import asyncio
import contextlib
import datetime
import inspect
import os
import re
import time
from typing import Any, Callable, Dict, Optional, Tuple

import aiohttp

from API.BINANCE.rest_client import apply_tcp_nodelay, make_nodelay_connector
from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.config_loader import ClassifierConfig
from NewsBot.CORE.fast_json import loads_json
from NewsBot.CORE.models import ClassificationVerdict, PrefilterMatch, VerdictSide
from NewsBot.INGESTION.base_feed import is_placeholder_secret

FastApiTransportFn = Callable[[str, Dict[str, str], Dict[str, Any], float], Any]

_DURATION_RE = re.compile(r"(?:(\d+)m)?([0-9]+(?:\.[0-9]+)?)(ms|s)", re.IGNORECASE)
_RETRY_AFTER_RE = re.compile(r"try\s+again\s+in\s+(?:(\d+)m)?([0-9]+(?:\.[0-9]+)?)(ms|s)", re.IGNORECASE)
_HTTP_FAILOVER_RE = re.compile(r"HTTP\s+(429|503|529|404)\b")


def _parse_duration_sec(raw: Optional[str], default_sec: float = 8.0) -> float:
    if raw:
        m = _DURATION_RE.search(str(raw).strip())
        if m is not None:
            mins = float(m.group(1) or 0.0)
            val = float(m.group(2))
            unit = m.group(3).lower()
            sec = (mins * 60.0) + (val / 1000.0 if unit == "ms" else val)
            return max(0.05, min(120.0, sec))
    return max(0.05, min(120.0, float(default_sec)))


class _FastApiHttpError(RuntimeError):
    """Типизированная HTTP-ошибка FastAPI LLM (подкласс RuntimeError для обратной совместимости)."""

    def __init__(self, status: int, message: str, retry_after_sec: Optional[float] = None):
        super().__init__(message)
        self.status = int(status)
        self.retry_after_sec = retry_after_sec


def _parse_retry_after_sec(
    error_text: str,
    retry_after_header: Optional[str] = None,
    default_sec: float = 10.0,
) -> float:
    m = _RETRY_AFTER_RE.search(error_text or "")
    if m is not None:
        mins = float(m.group(1) or 0.0)
        val = float(m.group(2))
        unit = m.group(3).lower()
        sec = (mins * 60.0) + (val / 1000.0 if unit == "ms" else val)
        return max(0.05, min(120.0, sec))
    if retry_after_header:
        with contextlib.suppress(ValueError):
            hdr_val = float(str(retry_after_header).strip())
            if hdr_val > 0.0:
                return max(0.05, min(120.0, hdr_val))
    return max(0.05, min(120.0, float(default_sec)))


def _default_cooldown_for_status(status: int) -> float:
    if status == 404:
        return 120.0
    return 10.0 if status == 429 else 5.0


def _extract_retryable_error(exc: Exception) -> Optional[Tuple[int, float]]:
    if isinstance(exc, _FastApiHttpError):
        if exc.status in (429, 503, 529, 404):
            default_sec = _default_cooldown_for_status(exc.status)
            wait = exc.retry_after_sec if exc.retry_after_sec is not None else _parse_retry_after_sec(str(exc), default_sec=default_sec)
            return exc.status, wait
        return None
    m = _HTTP_FAILOVER_RE.search(str(exc))
    if m is not None:
        st = int(m.group(1))
        return st, _parse_retry_after_sec(str(exc), default_sec=_default_cooldown_for_status(st))
    return None

_INSTITUTIONAL_SYSTEM_PROMPT = (
    "You are a ruthless institutional intraday breaking-news catalyst classifier for Binance USD-M Futures.\n"
    "Your default verdict is NEUTRAL. False positives lose money to fees and adverse selection.\n"
    "ASSET IDENTITY MAP (STRICT — NEVER CONFUSE RELATED ENTITIES):\n"
    "- TRUMPUSDT: Official $TRUMP meme token ONLY. NOT WLFI, NOT World Liberty Financial, NOT $USD1, NOT MELANIA, NOT DJT stock, NOT general political/tariff/foreign policy news unrelated to $TRUMP.\n"
    "- WLFIUSDT: World Liberty Financial ($WLFI) governance token and its $USD1 stablecoin ecosystem ONLY (incl. OCC/CFTC/SEC bank charter or formal probe actions).\n"
    "- NVDAUSDT: NVIDIA Corp (unexpected CEO exit/reinstatement, formal US BIS/government export bans or lifts, formal DOJ/antitrust charges or fines, surprise earnings/guidance shocks).\n"
    "- TSLAUSDT: Tesla Inc (deliveries, FSD/robotaxi approval or ban, NHTSA recall, Musk role at Tesla, AND any M&A merger talks/deal/termination between Tesla and SpaceX/xAI or TSLA SEC filing; NOT standalone SpaceX rocket launches unrelated to Tesla).\n"
    "- BTCUSDT: Bitcoin (surprise Fed/FOMC rate hike or cut, Spot ETF approval/rejection, sovereign reserve, major exchange hack).\n"
    "- ETHUSDT: Ethereum ($ETH Spot ETF approval/rejection, major SEC action, critical protocol/L2 outage or hack, mega corporate ETH treasury shock).\n"
    "- SOLUSDT: Solana ($SOL Spot ETF approval/rejection, major SEC action, mainnet outage/halt, major institutional treasury/ecosystem shock).\n"
    "- DOGEUSDT: Dogecoin ($DOGE token — NOT US federal government agency D.O.G.E unless directly mentioning Dogecoin).\n"
    "- MSTRUSDT: Strategy / MicroStrategy (surprise mega BTC purchases >= $500M, unexpected BTC sales, surprise equity/convertible debt shock, SEC enforcement, OR major Wall Street analyst price-target cut >= 25%).\n"
    "- COINUSDT: Coinbase Global (SEC/CFTC/DOJ enforcement/dismissal, US regulatory crypto-perps/futures rulings impacting Coinbase, hacks, earnings shock, major listings/delistings).\n\n"
    "IMPACT SCORE CALIBRATION (STRICT 1-10):\n"
    "- 1-4 (ALWAYS NEUTRAL): noise, blog/article recaps, routine/scheduled events, corporate PR/compliance hires, political talk/cabinet gossip ('GOP hunger to remove Lutnick', 'Lutnick is WH contact'), or lawmakers calling for/expanding an inquiry WITHOUT an enacted ban, subpoena, indictment, or fine.\n"
    "- 5-7: real news with mild/mixed/already-priced-in impact (< 2% expected move) OR Day 2+ follow-ups on existing scrutiny.\n"
    "- 8-10 (TRADEABLE): immediate, unexpected, confirmed Tier-1 shock likely to move Futures > 2-5% quickly: e.g. Tesla-SpaceX M&A deal/termination (SEC filing), named Congressional committee / OCC / CFTC / DOJ formal charter delay or enforcement/subpoena/charges ('SCOOP: Democrats demand OCC/CFTC probe & delay charter'), Wall Street PT slash >= 25%, surprise Fed rate move/ETF decision.\n\n"
    "STRICT ANTI-TRAP RULES:\n"
    "1. ENTITY MATCH: If the news is primarily about a DIFFERENT asset or a government politician/cabinet official (Lutnick/Senators) with NO operational corporate shock to Symbol -> side='NEUTRAL', entity_match=false, impact_score<=2.\n"
    "2. NO PRICE-ACTION RECAPS OR CONTRARY PRICED-IN REACTIONS: Headlines reporting already-happened price moves "
    "(e.g. 'sets fresh all-time low', 'plunged 50%', 'sinks further', 'extends losses', 'recovers from depeg/crash') WITHOUT a brand-new official catalyst -> "
    "side='NEUTRAL', is_price_recap=true, impact_score<=3. CRITICAL: if Body mentions market ALREADY rallied/moved opposite after the filing (e.g. 'shares rose 1.5% in post-market' on delayed 10-Q relief) -> side='NEUTRAL', is_price_recap=true! NEVER trade a trailing secondary clause inside a price-recap headline!\n"
    "3. NO ROUTINE DISCLOSURES: Strategy (MSTR) buys BTC almost weekly — routine purchases under $500M are priced-in -> side='NEUTRAL', impact_score<=4.\n"
    "4. CORPORATE PR / COMPLIANCE != GOVERNMENT SANCTIONS: Internal 'national security' overhauls, retaining hardware ownership, GPU tracking PR, or hiring a Chief Compliance Officer -> side='NEUTRAL', impact_score<=4. Only actual US government/BIS/DOJ/OCC/CFTC bans, charges, subpoenas, or fines are bearish Tier-1 shocks!\n"
    "5. RUMOR VS SCOOP: Named journalist SCOOP/EXCLUSIVE reporting on-the-record actions (Congressional committee letters to OCC/CFTC, SEC filings, court lawsuits) is NOT a rumor -> is_rumor=false! Reserve is_rumor=true STRICTLY for anonymous unverified speculation ('reportedly mulling', unnamed chatter, parody).\n"
    "6. NOVELTY VS REHASH / POLITICAL INQUIRY CHATTER: "
    "If incoming news is a retrospective, summary of prior-day testimony ('following 11-hour closed-door questioning', 'after he resigned', 'date back to 2024', 'November 2026'), "
    "OR Congress 'expanding investigation / asking SEC to probe / FY2027 defense bill could limit' WITHOUT an enacted statute, DOJ indictment, subpoena, or monetary fine -> "
    "is_novel_catalyst=false, side='NEUTRAL', impact_score<=4! "
    "ONLY concrete new first-time official escalations (M&A breakup filing, first-time OCC/CFTC probe letter, DOJ subpoena/charges, surprise Fed move, >= 25% PT slash) get is_novel_catalyst=true.\n"
    "7. EVALUATE ONLY NEW TITLE + BODY: NEVER trade based on items inside RECENT NEWS MEMORY below — those items ALREADY happened hours ago and are ONLY for checking whether the new Title repeats old news!\n"
    "Return STRICT JSON ONLY:\n"
    '{"side":"LONG"|"SHORT"|"NEUTRAL","confidence_ratio":0.0,"impact_score":1,"is_rumor":false,"is_price_recap":false,"entity_match":true,"is_novel_catalyst":true,"reason":"factual_essence_max_8_words"}'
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
        mono_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], Any] = asyncio.sleep,
    ):
        self.cfg = cfg
        self.api_key: str = api_key if api_key is not None else os.environ.get(cfg.fast_api_key_env, "")
        self._transport = transport
        self._now_ms_fn = now_ms_fn
        self._mono_fn = mono_fn
        self._sleep_fn = sleep_fn
        self.logger = UnifiedLogger("FastApiLlm")
        self._session: Optional[aiohttp.ClientSession] = None
        self._warmup_task: Optional[asyncio.Task[None]] = None
        self._stop_warmup = asyncio.Event()
        self.last_call_mono: float = 0.0
        self.warmup_count: int = 0
        self._model_cooldown_until: Dict[str, float] = {}
        self.rate_limit_retries: int = 0
        self.fallback_model_hits: int = 0
        self.preemptive_switches: int = 0
        self.last_used_model: str = ""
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

    def _cooldown_remaining_sec(self, model_name: Optional[str]) -> float:
        if not model_name:
            return 0.0
        return max(0.0, self._model_cooldown_until.get(model_name, 0.0) - self._mono_fn())

    def _mark_model_cooldown(self, model_name: str, wait_sec: float) -> None:
        self._model_cooldown_until[model_name] = self._mono_fn() + max(0.05, min(120.0, float(wait_sec)))

    async def _sleep_short(self, sec: float) -> None:
        res = self._sleep_fn(max(0.0, float(sec)))
        if inspect.isawaitable(res):
            await res

    def _build_payload(self, match: PrefilterMatch, symbol: str, model_override: Optional[str] = None) -> Dict[str, Any]:
        ev = match.event
        now_ms = self._now_ms_fn()
        now_utc_s = datetime.datetime.fromtimestamp(now_ms / 1000.0, tz=datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        age_sec = max(0.0, (now_ms - int(ev.source_ts_ms)) / 1000.0)
        terms = ", ".join(match.terms_for(symbol)[:6]) or "none"
        sec_info = f"{ev.sec_form_type}({','.join(ev.sec_items)})" if ev.sec_form_type else "none"
        body_clean = " ".join((ev.body or "").split())
        title_clean = " ".join((ev.title or "").split())
        body_part = f"\nNewBody: {body_clean[:1000]}" if (body_clean and body_clean.lower() != title_clean.lower()) else ""
        mem_part = f"\n\n{match.memory_context}" if (match.memory_context and match.memory_context.strip()) else ""
        user_msg = (
            f"CurrentUTC: {now_utc_s} | Symbol: {symbol}\n"
            f"Source: {ev.source}" + (f" ({ev.author})" if ev.author else "") + f" | AgeSec: {age_sec:.1f}\n"
            f"MatchedTerms: {terms} | SEC8K: {sec_info}\n"
            f"NewTitle: {title_clean[:300]}{body_part}{mem_part}"
        )
        model_name = (model_override or self.cfg.fast_api_model or "openai/gpt-oss-120b").strip()
        model_low = model_name.lower()
        is_reasoning = "gpt-oss" in model_low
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
        if is_reasoning:
            payload["reasoning_effort"] = "low"
        return payload

    def _update_tpm_preemption(self, model_name: str, resp_headers: Any) -> None:
        if not model_name or not resp_headers:
            if model_name:
                self._model_cooldown_until.pop(model_name, None)
            return
        hdr_low = {str(k).lower(): str(v) for k, v in resp_headers.items()}
        rem_req_s = hdr_low.get("x-ratelimit-remaining-requests")
        if rem_req_s is not None:
            with contextlib.suppress(ValueError):
                if int(rem_req_s) <= 0:
                    wait_req = _parse_duration_sec(hdr_low.get("x-ratelimit-reset-requests"), default_sec=30.0)
                    self._mark_model_cooldown(model_name, wait_req)
                    self.preemptive_switches += 1
                    self.logger.warning(
                        f"[LLM_TPM_PREEMPT] model={model_name} rem_req=0 -> preemptive cooldown {wait_req:.1f}s"
                    )
                    return

        rem_tok_s = hdr_low.get("x-ratelimit-remaining-tokens")
        if rem_tok_s is not None:
            with contextlib.suppress(ValueError):
                rem_tok = int(rem_tok_s)
                limit_tok = int(hdr_low.get("x-ratelimit-limit-tokens") or "0")
                reserve = 2200 if ("gpt-oss" in model_name.lower()) else 1700
                if rem_tok < reserve:
                    reset_sec = _parse_duration_sec(hdr_low.get("x-ratelimit-reset-tokens"), default_sec=10.0)
                    if limit_tok > 0:
                        refill_sec = max(1.0, ((reserve - rem_tok) / float(limit_tok)) * 60.0 + 0.5)
                        preempt_sec = min(reset_sec, refill_sec)
                    else:
                        preempt_sec = min(reset_sec, 10.0)
                    self._mark_model_cooldown(model_name, preempt_sec)
                    self.preemptive_switches += 1
                    self.logger.warning(
                        f"[LLM_TPM_PREEMPT] model={model_name} rem_tok={rem_tok}/{limit_tok} < {reserve} "
                        f"-> preemptive cooldown {preempt_sec:.1f}s"
                    )
                    return
        self._model_cooldown_until.pop(model_name, None)

    async def _post_chat_async(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        url = str(self.cfg.fast_api_url or "")
        headers = self._headers()
        model_name = str(payload.get("model") or "").strip()
        self.last_call_mono = self._mono_fn()
        if self._transport is not None:
            res = self._transport(url, headers, payload, self.cfg.fast_api_timeout_sec)
            if inspect.isawaitable(res):
                res = await res
            if isinstance(res, dict):
                self._update_tpm_preemption(model_name, res.get("_ratelimit_headers"))
                return res
            self._model_cooldown_until.pop(model_name, None)
            return {}

        session = await self._get_session()
        async with session.post(url, headers=headers, json=payload) as resp:
            apply_tcp_nodelay(resp)
            if resp.status >= 400:
                txt = await resp.text()
                default_sec = _default_cooldown_for_status(resp.status)
                retry_sec = _parse_retry_after_sec(txt, resp.headers.get("Retry-After"), default_sec=default_sec)
                raise _FastApiHttpError(resp.status, f"FastAPI LLM HTTP {resp.status}: {txt[:240]}", retry_after_sec=retry_sec)
            self._update_tpm_preemption(model_name, resp.headers)
            data = await resp.json()
            return data if isinstance(data, dict) else {}

    async def _call_model_with_short_retry(
        self,
        match: PrefilterMatch,
        sym_u: str,
        model_name: str,
        max_wait_sec: float,
    ) -> Dict[str, Any]:
        payload = self._build_payload(match, sym_u, model_override=model_name)
        try:
            return await self._post_chat_async(payload)
        except Exception as exc:
            retryable = _extract_retryable_error(exc)
            if retryable is None:
                raise
            status, wait_sec = retryable
            self._mark_model_cooldown(model_name, wait_sec)
            if status == 429 and wait_sec <= max_wait_sec:
                self.logger.warning(
                    f"[LLM_429_RETRY] sym={sym_u} model={model_name} http={status} wait={wait_sec:.2f}s <= {max_wait_sec:.2f}s"
                )
                await self._sleep_short(wait_sec + 0.05)
                self.rate_limit_retries += 1
                try:
                    return await self._post_chat_async(payload)
                except Exception as exc2:
                    retryable2 = _extract_retryable_error(exc2)
                    if retryable2 is not None:
                        self._mark_model_cooldown(model_name, retryable2[1])
                    raise
            raise

    def _model_chain(self) -> Tuple[str, ...]:
        primary = (self.cfg.fast_api_model or "openai/gpt-oss-120b").strip()
        chain = [primary]
        for fb in self.cfg.fast_api_fallback_models:
            clean = str(fb).strip()
            if clean and clean not in chain:
                chain.append(clean)
        return tuple(chain)

    async def _post_with_resilience(self, match: PrefilterMatch, sym_u: str) -> Tuple[Dict[str, Any], str, bool]:
        chain = self._model_chain()
        primary = chain[0]
        max_wait = max(0.0, float(self.cfg.fast_api_429_max_wait_sec))

        ready = [m for m in chain if self._cooldown_remaining_sec(m) <= 0.0]
        if not ready:
            best_m = min(chain, key=self._cooldown_remaining_sec)
            best_rem = self._cooldown_remaining_sec(best_m)
            if best_rem <= max_wait:
                self.logger.warning(
                    f"[LLM_429_WAIT] sym={sym_u} all {len(chain)} models cooling down; waiting {best_rem:.2f}s for {best_m}"
                )
                await self._sleep_short(best_rem + 0.05)
                self.rate_limit_retries += 1
                ready = [best_m]
            else:
                raise _FastApiHttpError(
                    429,
                    f"FastAPI LLM HTTP 429: all {len(chain)} models in cooldown (min={best_rem:.1f}s for {best_m})",
                    retry_after_sec=best_rem,
                )

        if ready[0] != primary:
            p_rem = self._cooldown_remaining_sec(primary)
            self.logger.warning(
                f"[LLM_429_ROUTE] sym={sym_u} primary={primary} cooldown={p_rem:.1f}s -> direct fallback={ready[0]}"
            )

        for idx, model_name in enumerate(ready):
            is_fb = model_name != primary
            try:
                raw = await self._call_model_with_short_retry(match, sym_u, model_name, max_wait)
                if is_fb:
                    self.fallback_model_hits += 1
                return raw, model_name, is_fb
            except Exception as exc:
                retryable = _extract_retryable_error(exc)
                has_next = (idx + 1) < len(ready)
                if retryable is None or not has_next:
                    raise
                status, wait_sec = retryable
                next_model = ready[idx + 1]
                self.logger.warning(
                    f"[LLM_429_FALLBACK] sym={sym_u} from={model_name} http={status} wait={wait_sec:.2f}s -> failover={next_model}"
                )
        raise RuntimeError("FastAPI LLM resilience chain exhausted")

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
        raw, used_model, used_fallback = await self._post_with_resilience(match, sym_u)
        self.last_used_model = used_model
        engine_label = f"{self.engine_name}_fb" if used_fallback else self.engine_name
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
            engine=engine_label,
            classify_ts_ms=self._now_ms_fn(),
            reason=reason,
            is_price_recap=is_price_recap,
            entity_match=entity_match,
            is_novel_catalyst=is_novel_catalyst,
        )
