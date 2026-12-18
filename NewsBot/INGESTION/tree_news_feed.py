# Path: NewsBot/INGESTION/tree_news_feed.py
# Role: WebSocket-адаптер Tree News (Tree of Alpha) с IPv4, TCP_NODELAY и backoff-реконнектом

from __future__ import annotations

import asyncio
import contextlib
import os
import random
import re
import socket
import time
from dataclasses import dataclass
from typing import Any, Dict, Iterable, Optional, Tuple

import aiohttp

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.fast_json import loads_json
from NewsBot.CORE.models import NewsEvent
from NewsBot.INGESTION.base_feed import BaseNewsFeed, NewsCallbackFn, is_placeholder_secret

_TWITTER_HANDLE_TITLE_RE = re.compile(r"^.{1,80}\(@[A-Za-z0-9_]{1,32}\)$")
_HTML_BR_RE = re.compile(r"<br\s*/?>", re.IGNORECASE)
_HTML_TAG_RE = re.compile(r"<[^>]+>")


@dataclass(frozen=True, slots=True)
class TreeNewsConfig:
    enabled: bool
    ws_url: str
    api_key_env: str
    ping_sec: float
    reconnect_min_sec: float
    reconnect_max_sec: float
    allow_anonymous_free: bool = False
    ignore_sources: Tuple[str, ...] = ("blogs",)

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "TreeNewsConfig":
        raw_ign = raw["ignore_sources"]
        return cls(
            enabled=bool(raw["enabled"]),
            ws_url=str(raw["ws_url"]).strip(),
            api_key_env=str(raw["api_key_env"]).strip(),
            ping_sec=float(raw["ping_sec"]),
            reconnect_min_sec=float(raw["reconnect_min_sec"]),
            reconnect_max_sec=float(raw["reconnect_max_sec"]),
            allow_anonymous_free=bool(raw["allow_anonymous_free"]),
            ignore_sources=tuple(str(s).strip().lower() for s in raw_ign if str(s).strip()),
        )


class TreeNewsWsFeed(BaseNewsFeed):
    """Адаптер высокоскоростного WS-потока Tree of Alpha с фильтрацией Blogs и извлечением Twitter-заголовков."""

    def __init__(self, cfg: TreeNewsConfig, api_key: Optional[str] = None):
        super().__init__(feed_name="tree_news")
        self.cfg = cfg
        self.api_key: str = api_key if api_key is not None else os.environ.get(cfg.api_key_env, "")
        self.logger = UnifiedLogger("TreeNewsWsFeed")
        self._session: Optional[aiohttp.ClientSession] = None
        self.ignored_source_events: int = 0
        self._rest_seen_ids: set[str] = set()

    @staticmethod
    def _clean_text(raw: str) -> str:
        txt = _HTML_BR_RE.sub("\n", raw or "")
        txt = _HTML_TAG_RE.sub(" ", txt)
        return txt.strip()

    @classmethod
    def _normalize_title_body_author(
        cls, raw_title: str, raw_body: str, raw_author: Optional[str]
    ) -> Tuple[str, str, Optional[str]]:
        title = cls._clean_text(raw_title)
        body = cls._clean_text(raw_body)
        author = raw_author
        # TreeNews для Twitter-постов кладёт имя аккаунта ('The Block (@TheBlockCo)') в title, а текст твита — в body.
        # Переносим handle в author и поднимаем 1-ю строку body в title, чтобы не ломать дедупликатор и скорер!
        if body and (not title or _TWITTER_HANDLE_TITLE_RE.match(title)):
            if title and (not author or author.strip().lower() in ("twitter", "x", "tree_news")):
                author = title
            lines = [" ".join(ln.split()) for ln in body.splitlines() if ln.strip()]
            first_line = lines[0] if lines else " ".join(body.split())
            title = first_line[:240]
            body = " ".join(body.split())
        else:
            title = " ".join(title.split())
            body = " ".join(body.split())
        return title, body, author

    @classmethod
    def parse_payload(
        cls,
        payload: Any,
        recv_ts_ms: Optional[int] = None,
        ignore_sources: Iterable[str] = (),
    ) -> Optional[NewsEvent]:
        if not isinstance(payload, dict):
            return None
        author_raw = str(payload.get("source") or payload.get("author") or "").strip() or None
        if author_raw and ignore_sources:
            ign_set = {str(s).strip().lower() for s in ignore_sources if str(s).strip()}
            if author_raw.lower() in ign_set:
                return None

        raw_title = str(payload.get("title") or "").strip()
        raw_body = str(payload.get("body") or payload.get("en") or "").strip()
        title, body, author = cls._normalize_title_body_author(raw_title, raw_body, author_raw)
        if not title and not body:
            return None
        now_ms = int(recv_ts_ms) if recv_ts_ms is not None else int(time.time() * 1000)
        raw_ts = payload.get("time") or payload.get("ts") or now_ms
        try:
            src_ts_ms = int(raw_ts)
            if src_ts_ms < 10_000_000_000:
                src_ts_ms *= 1000
        except (TypeError, ValueError):
            src_ts_ms = now_ms

        raw_id = str(payload.get("_id") or payload.get("id") or f"tree_{src_ts_ms}")
        url = str(payload.get("url") or payload.get("link") or "").strip() or None

        raw_syms = []
        suggestions = payload.get("suggestions")
        if isinstance(suggestions, list):
            for s in suggestions:
                if isinstance(s, dict) and s.get("coin"):
                    raw_syms.append(f"{str(s['coin']).upper().strip()}USDT")
        stock_sugs = payload.get("stockSuggestions")
        if isinstance(stock_sugs, list):
            for s in stock_sugs:
                if isinstance(s, dict):
                    tk = s.get("ticker") or s.get("symbol") or s.get("stock")
                    if tk:
                        raw_syms.append(f"{str(tk).upper().strip()}USDT")
                elif isinstance(s, str) and s.strip():
                    raw_syms.append(f"{s.upper().strip()}USDT")
        main_stock = payload.get("mainStock")
        if isinstance(main_stock, str) and main_stock.strip():
            raw_syms.append(f"{main_stock.upper().strip()}USDT")
        elif isinstance(main_stock, dict):
            tk = main_stock.get("ticker") or main_stock.get("symbol")
            if tk:
                raw_syms.append(f"{str(tk).upper().strip()}USDT")
        symbols_list = payload.get("symbols")
        if isinstance(symbols_list, list):
            for sym in symbols_list:
                if isinstance(sym, str) and sym.strip():
                    cleaned = sym.upper().strip().replace("_", "").replace("-", "")
                    raw_syms.append(cleaned if cleaned.endswith("USDT") else f"{cleaned}USDT")
        coin = payload.get("coin")
        if isinstance(coin, str) and coin.strip():
            raw_syms.append(f"{coin.upper().strip()}USDT")

        return NewsEvent(
            event_id=raw_id,
            source="tree_news",
            author=author,
            title=title,
            body=body,
            url=url,
            source_ts_ms=src_ts_ms,
            recv_ts_ms=now_ms,
            raw_symbols=tuple(dict.fromkeys(raw_syms)),
        )

    async def _poll_rest_outage_once(self, on_event: NewsCallbackFn) -> None:
        if self._session is None or self._stop.is_set():
            return
        with contextlib.suppress(Exception):
            async with self._session.get(
                "https://news.treeofalpha.com/api/news?limit=15",
                timeout=aiohttp.ClientTimeout(total=4.0),
            ) as resp:
                if resp.status != 200:
                    return
                rows = await resp.json(content_type=None)
            if not isinstance(rows, list):
                return
            recv_ms = int(time.time() * 1000)
            for row in rows:
                ev = self.parse_payload(row, recv_ts_ms=recv_ms, ignore_sources=self.cfg.ignore_sources)
                if ev is None or ev.event_id in self._rest_seen_ids:
                    continue
                if len(self._rest_seen_ids) > 500:
                    self._rest_seen_ids.clear()
                self._rest_seen_ids.add(ev.event_id)
                if (recv_ms - ev.source_ts_ms) <= 30_000:
                    self.events_emitted += 1
                    await on_event(ev)

    async def run(self, on_event: NewsCallbackFn) -> None:
        if not self.cfg.enabled:
            return
        has_real_key = not is_placeholder_secret(self.api_key)
        if not has_real_key and not self.cfg.allow_anonymous_free:
            self.logger.warning(
                f"[TREE_NEWS] Ключ {self.cfg.api_key_env} не задан (заглушка). Подключение пропущено."
            )
            return

        connector = aiohttp.TCPConnector(family=socket.AF_INET, ttl_dns_cache=300)
        self._session = aiohttp.ClientSession(connector=connector)
        backoff = self.cfg.reconnect_min_sec
        outage_misses = 0

        try:
            while not self._stop.is_set():
                try:
                    async with self._session.ws_connect(
                        self.cfg.ws_url,
                        autoping=True,
                        heartbeat=self.cfg.ping_sec,
                        receive_timeout=self.cfg.ping_sec * 3.0,
                        max_msg_size=0,
                    ) as ws:
                        if has_real_key:
                            await ws.send_str(f"login {self.api_key}")
                            mode_label = "authenticated"
                        else:
                            mode_label = "FREE public WS (no API key)"
                        connected_at = time.monotonic()
                        self._connected = True
                        outage_misses = 0
                        self.logger.info(f"[TREE_NEWS] Connected to {self.cfg.ws_url} ({mode_label})")
                        async for msg in ws:
                            if self._stop.is_set():
                                break
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                recv_ms = int(time.time() * 1000)
                                try:
                                    payload = loads_json(msg.data)
                                except Exception:
                                    continue
                                ev = self.parse_payload(
                                    payload,
                                    recv_ts_ms=recv_ms,
                                    ignore_sources=self.cfg.ignore_sources,
                                )
                                if ev is not None:
                                    self._rest_seen_ids.add(ev.event_id)
                                    self.events_emitted += 1
                                    await on_event(ev)
                                elif isinstance(payload, dict) and self.cfg.ignore_sources:
                                    src_lbl = str(payload.get("source") or payload.get("author") or "").strip().lower()
                                    if src_lbl in self.cfg.ignore_sources:
                                        self.ignored_source_events += 1
                            elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED):
                                self.logger.warning(f"[TREE_NEWS] WS closed ({msg.type.name}, code={ws.close_code})")
                                break
                        if (time.monotonic() - connected_at) >= 15.0:
                            backoff = self.cfg.reconnect_min_sec
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    self._connected = False
                    outage_misses += 1
                    self.logger.warning(f"[TREE_NEWS] Reconnecting in {backoff:.1f}s: {exc}")
                    if outage_misses >= 2:
                        await self._poll_rest_outage_once(on_event)
                    jitter = backoff * (0.7 + random.random() * 0.6)
                    with contextlib.suppress(asyncio.CancelledError):
                        await asyncio.sleep(min(self.cfg.reconnect_max_sec, jitter))
                    backoff = min(self.cfg.reconnect_max_sec, backoff * 1.7)
        finally:
            await self.aclose()

    async def aclose(self) -> None:
        await super().aclose()
        if self._session is not None and not self._session.closed:
            with contextlib.suppress(Exception):
                await self._session.close()
        self._session = None
