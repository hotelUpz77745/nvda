# Path: NewsBot/SERVICES/delisting_detector.py
# Role: Двуконтурный авто-детектор делистинга Binance USD-M Futures (exchangeInfo + CMS, из CLAVA)

from __future__ import annotations

import asyncio
import contextlib
import re
import time
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Callable, Dict, List, Mapping, Optional, Set

from NewsBot.c_log import UnifiedLogger


def _safe_int(value: Any) -> Optional[int]:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


@dataclass(frozen=True, slots=True)
class DelistingDetectorConfig:
    enabled: bool
    poll_interval_sec: float
    hard_close_sec: float
    delivery_horizon_sec: float
    ms_per_sec: int
    sec_per_hour: float
    notify_telegram: bool
    quote_asset: str
    exchange_active_statuses: frozenset[str]
    news_catalog_id: int
    news_page_no: int
    news_page_size: int
    news_http_timeout_sec: float
    news_keywords: tuple[str, ...]
    news_ticker_regex: str
    news_ticker_stopwords: frozenset[str]

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "DelistingDetectorConfig":
        return cls(
            enabled=bool(raw["enabled"]),
            poll_interval_sec=float(raw["poll_interval_sec"]),
            hard_close_sec=float(raw["hard_close_sec"]),
            delivery_horizon_sec=float(raw["delivery_horizon_sec"]),
            ms_per_sec=int(raw["ms_per_sec"]),
            sec_per_hour=float(raw["sec_per_hour"]),
            notify_telegram=bool(raw["notify_telegram"]),
            quote_asset=str(raw["quote_asset"]).upper().strip(),
            exchange_active_statuses=frozenset(str(s).upper().strip() for s in raw["exchange_active_statuses"]),
            news_catalog_id=int(raw["news_catalog_id"]),
            news_page_no=int(raw["news_page_no"]),
            news_page_size=int(raw["news_page_size"]),
            news_http_timeout_sec=float(raw["news_http_timeout_sec"]),
            news_keywords=tuple(str(k).lower().strip() for k in raw["news_keywords"]),
            news_ticker_regex=str(raw["news_ticker_regex"]),
            news_ticker_stopwords=frozenset(str(w).upper().strip() for w in raw["news_ticker_stopwords"]),
        )


@dataclass(frozen=True, slots=True)
class DelistingSignal:
    symbol: str
    reason: str
    status: str
    delist_time_sec: float


class NewsDelistingDetector:
    """Двуконтурный монитор делистинга Binance USD-M Futures (DI для exchangeInfo и CMS)."""

    def __init__(
        self,
        cfg: DelistingDetectorConfig,
        runtime: Any,
        instruments_fetcher: Callable[[], List[Dict[str, Any]]],
        cms_client: Any,
        now_fn: Callable[[], float] = time.time,
    ):
        self.logger = UnifiedLogger("DelistingDetector")
        self.cfg = cfg
        self.runtime = runtime
        self._instruments_fetcher = instruments_fetcher
        self._cms_client = cms_client
        self._now_fn = now_fn
        self._ticker_re = re.compile(cfg.news_ticker_regex)

        self._task: Optional[asyncio.Task[None]] = None
        self._warned: Set[str] = set()
        self._closed: Set[str] = set()
        self._parsed_article_codes: Set[str] = set()
        self._news_delisted_symbols: Set[str] = set()
        self._blocked_snapshot: Mapping[str, DelistingSignal] = MappingProxyType({})
        self._last_check_ts: Optional[float] = None

    def get_delisting_block(self, symbol: str) -> Optional[DelistingSignal]:
        """Атомарное lock-free чтение кэша антиделистера (< 0.001 мс, 0 локов, 0 I/O)."""
        return self._blocked_snapshot.get(symbol.upper().strip())

    def get_blocked_symbols_snapshot(self) -> Mapping[str, DelistingSignal]:
        """Возвращает иммутабельный снимок всех монет под риском делистинга."""
        return self._blocked_snapshot

    async def warmup_once(self, timeout_sec: float = 12.0) -> Mapping[str, DelistingSignal]:
        """Первичный разовый прогрев кэша антиделистера строго ДО запуска главной торговой лупы и фидов."""
        if not self.cfg.enabled:
            return self._blocked_snapshot
        try:
            await asyncio.wait_for(self.check_once(), timeout=timeout_sec)
            blocked = sorted(self._blocked_snapshot.keys())
            pool_cnt = len(self.runtime.get_active_pool_symbols())
            self.logger.info(
                f"[WARMUP] Delisting cache ready: blocked={len(blocked)}/{pool_cnt} symbols={blocked}"
            )
        except Exception as exc:
            self.logger.warning(f"[WARMUP] Delisting initial check incomplete ({type(exc).__name__}: {exc})")
        return self._blocked_snapshot

    def _fmt_eta(self, sec: Optional[float]) -> str:
        if sec is None:
            return "неизвестно (новостной сигнал)"
        return f"≈{max(sec, 0.0) / self.cfg.sec_per_hour:.2f}ч"

    async def start(self) -> None:
        if not self.cfg.enabled:
            return
        if self._task is not None and not self._task.done():
            return
        self._task = asyncio.create_task(self._loop(), name="news_delisting_detector")

    async def stop(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        self._task = None

    async def _loop(self) -> None:
        while True:
            try:
                await self.check_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.error(f"[DELISTING] Loop error: {exc}")
            await asyncio.sleep(self.cfg.poll_interval_sec)

    async def _collect_signals(self) -> Dict[str, DelistingSignal]:
        ours: Set[str] = {str(s).upper().strip() for s in self.runtime.get_active_pool_symbols()}
        if not ours:
            return {}
        now_sec = self._now_fn()
        signals: Dict[str, DelistingSignal] = {}

        try:
            instruments = await asyncio.to_thread(self._instruments_fetcher)
        except Exception as exc:
            self.logger.warning(f"[DELISTING] Contour 1 error: {exc}")
            instruments = []

        if isinstance(instruments, list):
            for item in instruments:
                if not isinstance(item, dict):
                    continue
                sym = str(item.get("symbol", "")).upper().strip()
                if sym not in ours:
                    continue
                status = str(item.get("status", "")).upper().strip()
                if status and status not in self.cfg.exchange_active_statuses:
                    signals[sym] = DelistingSignal(sym, "STATUS_CHANGE", status, now_sec)
                    continue
                delivery_ms = _safe_int(item.get("deliveryDate"))
                if delivery_ms is None:
                    continue
                delivery_sec = delivery_ms / float(self.cfg.ms_per_sec)
                if now_sec < delivery_sec <= (now_sec + self.cfg.delivery_horizon_sec):
                    signals[sym] = DelistingSignal(sym, "DELIST_SCHEDULED", status, delivery_sec)

        for sym in await self._fetch_news_delistings():
            if sym in ours:
                signals[sym] = DelistingSignal(sym, "NEWS_DELIST", "", now_sec)
        return signals

    async def _fetch_news_delistings(self) -> Set[str]:
        if self._cms_client is None:
            return set()
        try:
            articles = await asyncio.to_thread(
                self._cms_client.get_cms_articles,
                self.cfg.news_catalog_id,
                self.cfg.news_page_no,
                self.cfg.news_page_size,
                self.cfg.news_http_timeout_sec,
            )
            if not articles:
                return set(self._news_delisted_symbols)
            for art in articles:
                if not isinstance(art, dict):
                    continue
                code = art.get("code")
                if not code or code in self._parsed_article_codes:
                    continue
                cat_title = str(art.get("title") or "")
                if cat_title and not any(kw in cat_title.lower() for kw in self.cfg.news_keywords):
                    self._parsed_article_codes.add(str(code))
                    continue
                payload = await asyncio.to_thread(
                    self._cms_client.get_cms_article_detail, str(code), self.cfg.news_http_timeout_sec
                )
                if not payload:
                    continue
                title = str(payload.get("title") or cat_title)
                body = str(payload.get("body") or "")
                self._parsed_article_codes.add(str(code))
                if not any(kw in title.lower() for kw in self.cfg.news_keywords):
                    continue
                quote = self.cfg.quote_asset
                for token in self._ticker_re.findall(f"{title} {body}"):
                    tok_u = token.upper()
                    if tok_u in self.cfg.news_ticker_stopwords:
                        continue
                    base = tok_u[: -len(quote)] if tok_u.endswith(quote) else tok_u
                    if base:
                        self._news_delisted_symbols.add(f"{base}{quote}")
        except Exception as exc:
            self.logger.warning(f"[DELISTING] Contour 2 error: {exc}")
        return set(self._news_delisted_symbols)

    async def check_once(self) -> Dict[str, str]:
        if not self.cfg.enabled:
            return {}
        actions: Dict[str, str] = {}
        signals = await self._collect_signals()
        now_sec = self._now_fn()

        # Copy-on-Write: собираем новый словарь всех рисковых монет и выполняем 1 атомарную замену ссылки
        next_blocked: Dict[str, DelistingSignal] = dict(self._blocked_snapshot)
        for sym, sig in signals.items():
            next_blocked[sym.upper().strip()] = sig
        for sym in self._closed:
            next_blocked.setdefault(sym, DelistingSignal(sym, "DELIST_CLOSED", "", now_sec))
        self._blocked_snapshot = MappingProxyType(next_blocked)
        self._last_check_ts = now_sec

        for sym, sig in signals.items():
            if sig.reason == "NEWS_DELIST":
                if await self._escalate(sig, None):
                    actions[sym] = "HARD_CLOSE"
                continue
            time_left = sig.delist_time_sec - now_sec
            if sig.reason == "STATUS_CHANGE" or time_left <= self.cfg.hard_close_sec:
                if await self._escalate(sig, time_left):
                    actions[sym] = "HARD_CLOSE"
            else:
                if await self._warn(sig, time_left):
                    actions[sym] = "WARN"
        return actions

    async def _warn(self, sig: DelistingSignal, time_left_sec: float) -> bool:
        sym = sig.symbol.upper()
        if sym in self._warned or sym in self._closed:
            return False
        self._warned.add(sym)
        if self.cfg.notify_telegram and hasattr(self.runtime, "_dispatch_tg_alert"):
            self.runtime._dispatch_tg_alert(
                f"⚠️ <b>[DELISTING WARNING] {sym}</b> ({sig.reason}, ETA {self._fmt_eta(time_left_sec)})"
            )
        return True

    async def _escalate(self, sig: DelistingSignal, time_left_sec: Optional[float]) -> bool:
        sym = sig.symbol.upper()
        if sym in self._closed:
            return False
        self._closed.add(sym)
        self._warned.discard(sym)
        res = self.runtime.emergency_delist_symbol(sym, reason="DELISTING")
        if self.cfg.notify_telegram and hasattr(self.runtime, "_dispatch_tg_alert"):
            self.runtime._dispatch_tg_alert(
                f"🚨 <b>[DELISTING HARD CLOSE] {sym}</b> ({sig.reason}, ETA {self._fmt_eta(time_left_sec)})\n"
                f"Закрыто позиций: <code>{res.get('closed_positions', 0)}</code>"
            )
        return True
