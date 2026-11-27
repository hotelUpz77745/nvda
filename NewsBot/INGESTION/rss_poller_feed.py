# Path: NewsBot/INGESTION/rss_poller_feed.py
# Role: Бесплатный асинхронный мульти-поллер живых RSS/Atom лент (PR Newswire, CNBC, CoinDesk, Cointelegraph, Decrypt, Google News)

from __future__ import annotations

import asyncio
import contextlib
import email.utils
import html
import re
import socket
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

import aiohttp

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.models import NewsEvent
from NewsBot.INGESTION.base_feed import BaseNewsFeed, NewsCallbackFn

_HTML_TAG_RE = re.compile(r"<[^>]+>")


@dataclass(frozen=True, slots=True)
class RssFeedEndpoint:
    name: str
    url: str


@dataclass(frozen=True, slots=True)
class RssPollerConfig:
    enabled: bool
    poll_interval_sec: float
    http_timeout_sec: float
    max_items_per_feed: int
    feeds: Tuple[RssFeedEndpoint, ...]

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "RssPollerConfig":
        raw_feeds = raw["feeds"]
        endpoints: List[RssFeedEndpoint] = []
        for item in raw_feeds:
            if not isinstance(item, dict):
                continue
            name = str(item["name"]).strip().lower()
            url = str(item["url"]).strip()
            if name and url:
                endpoints.append(RssFeedEndpoint(name=name, url=url))
        return cls(
            enabled=bool(raw["enabled"]),
            poll_interval_sec=float(raw["poll_interval_sec"]),
            http_timeout_sec=float(raw["http_timeout_sec"]),
            max_items_per_feed=int(raw["max_items_per_feed"]),
            feeds=tuple(endpoints),
        )


def _clean_text(raw: str) -> str:
    return re.sub(r"\s+", " ", html.unescape(_HTML_TAG_RE.sub(" ", raw or ""))).strip()


def _parse_pubdate_ms(raw: str, fallback_ms: int) -> int:
    text = (raw or "").strip()
    if not text:
        return fallback_ms
    try:
        dt = email.utils.parsedate_to_datetime(text)
        return int(dt.timestamp() * 1000)
    except Exception:
        pass
    try:
        import datetime

        dt_iso = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
        return int(dt_iso.timestamp() * 1000)
    except Exception:
        return fallback_ms


class FreeRssMultiPollerFeed(BaseNewsFeed):
    """
    Параллельный поллер бесплатных RSS/Atom источников новостей с прогревом на старте:
    - На 1-м проходе запоминает существующие ID/ссылки (чтобы не торговать вчерашние статьи при запуске);
    - Поддерживает HTTP ETag / If-Modified-Since для минимальной нагрузки на сеть и сервер;
    - Эмитит события с source='rss_<name>' (автоматически защищены 24ч RSS Story-Cooldown).
    """

    def __init__(
        self,
        cfg: RssPollerConfig,
        xml_fetcher: Optional[Callable[[str], Optional[str]]] = None,
    ):
        super().__init__(feed_name="rss_poller")
        self.cfg = cfg
        self._xml_fetcher = xml_fetcher
        self.logger = UnifiedLogger("FreeRssPollerFeed")
        self._session: Optional[aiohttp.ClientSession] = None
        self._seen_keys: Set[str] = set()
        self._etags: Dict[str, str] = {}
        self._last_modified: Dict[str, str] = {}

    @staticmethod
    def parse_rss_xml(
        xml_text: str,
        feed_name: str,
        max_items: int = 20,
        recv_ts_ms: Optional[int] = None,
    ) -> List[NewsEvent]:
        now_ms = int(recv_ts_ms) if recv_ts_ms is not None else int(time.time() * 1000)
        events: List[NewsEvent] = []
        try:
            root = ET.fromstring(xml_text)
        except ET.ParseError:
            return events

        source_tag = f"rss_{feed_name.strip().lower()}"
        items = root.findall(".//item")
        if items:
            for item in items[: max(1, int(max_items))]:
                title = _clean_text(item.findtext("title") or "")
                desc = _clean_text(item.findtext("description") or "")
                link = (item.findtext("link") or "").strip() or None
                guid = (item.findtext("guid") or link or title).strip()
                pub = (item.findtext("pubDate") or "").strip()
                if not title:
                    continue
                src_ms = _parse_pubdate_ms(pub, now_ms)
                events.append(
                    NewsEvent(
                        event_id=f"{source_tag}:{guid[:120]}",
                        source=source_tag,
                        author=feed_name.upper(),
                        title=title,
                        body=desc[:300] if desc and desc.lower() != title.lower() else "",
                        url=link,
                        source_ts_ms=src_ms,
                        recv_ts_ms=now_ms,
                    )
                )
            return events

        # Atom fallback (<entry>)
        ns = {"a": "http://www.w3.org/2005/Atom"}
        for entry in root.findall("a:entry", ns)[: max(1, int(max_items))]:
            title = _clean_text(entry.findtext("a:title", default="", namespaces=ns) or "")
            summary = _clean_text(entry.findtext("a:summary", default="", namespaces=ns) or "")
            eid = (entry.findtext("a:id", default="", namespaces=ns) or title).strip()
            updated = (entry.findtext("a:updated", default="", namespaces=ns) or "").strip()
            link_el = entry.find("a:link", ns)
            link = link_el.attrib.get("href", "").strip() if link_el is not None else None
            if not title:
                continue
            src_ms = _parse_pubdate_ms(updated, now_ms)
            events.append(
                NewsEvent(
                    event_id=f"{source_tag}:{eid[:120]}",
                    source=source_tag,
                    author=feed_name.upper(),
                    title=title,
                    body=summary[:300] if summary and summary.lower() != title.lower() else "",
                    url=link or None,
                    source_ts_ms=src_ms,
                    recv_ts_ms=now_ms,
                )
            )
        return events

    async def _fetch_feed_xml(self, ep: RssFeedEndpoint) -> Optional[str]:
        if self._xml_fetcher is not None:
            return await asyncio.to_thread(self._xml_fetcher, ep.url)
        assert self._session is not None
        headers: Dict[str, str] = {
            "User-Agent": "Mozilla/5.0 (compatible; NewsImpulsePaper/1.0)",
            "Accept": "application/rss+xml, application/xml, text/xml;q=0.9, */*;q=0.8",
        }
        if ep.url in self._etags:
            headers["If-None-Match"] = self._etags[ep.url]
        if ep.url in self._last_modified:
            headers["If-Modified-Since"] = self._last_modified[ep.url]

        async with self._session.get(
            ep.url,
            headers=headers,
            timeout=aiohttp.ClientTimeout(total=self.cfg.http_timeout_sec),
        ) as resp:
            if resp.status == 304:
                return None
            if resp.status != 200:
                self.logger.debug(f"[RSS_POLLER][{ep.name}] HTTP {resp.status}")
                return None
            etag = resp.headers.get("ETag")
            if etag:
                self._etags[ep.url] = etag
            lm = resp.headers.get("Last-Modified")
            if lm:
                self._last_modified[ep.url] = lm
            return await resp.text()

    async def _poll_single(self, ep: RssFeedEndpoint, on_event: NewsCallbackFn, warmup: bool) -> bool:
        try:
            xml_text = await self._fetch_feed_xml(ep)
            if not xml_text:
                return True
            events = self.parse_rss_xml(xml_text, ep.name, max_items=self.cfg.max_items_per_feed)
            for ev in reversed(events):
                if ev.event_id in self._seen_keys:
                    continue
                self._seen_keys.add(ev.event_id)
                if warmup and self._xml_fetcher is None:
                    continue
                self.events_emitted += 1
                await on_event(ev)
            return True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.logger.debug(f"[RSS_POLLER][{ep.name}] Poll error: {exc}")
            return False

    async def run(self, on_event: NewsCallbackFn) -> None:
        if not self.cfg.enabled or not self.cfg.feeds:
            return
        connector = aiohttp.TCPConnector(family=socket.AF_INET, ttl_dns_cache=300)
        self._session = aiohttp.ClientSession(connector=connector)
        warmup = True
        try:
            while not self._stop.is_set():
                results = await asyncio.gather(
                    *(self._poll_single(ep, on_event, warmup=warmup) for ep in self.cfg.feeds),
                    return_exceptions=True,
                )
                ok_count = sum(1 for r in results if r is True)
                self._connected = ok_count > 0
                if warmup:
                    self.logger.info(
                        f"[RSS_POLLER] Warmup done: {ok_count}/{len(self.cfg.feeds)} feeds online, "
                        f"seeded={len(self._seen_keys)} items, interval={self.cfg.poll_interval_sec:.0f}s"
                    )
                    warmup = False
                # Ограничиваем размер множества просмотренных ID
                if len(self._seen_keys) > 5000:
                    self._seen_keys = set(list(self._seen_keys)[-2500:])
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.sleep(self.cfg.poll_interval_sec)
        finally:
            await self.aclose()

    async def aclose(self) -> None:
        await super().aclose()
        if self._session is not None and not self._session.closed:
            with contextlib.suppress(Exception):
                await self._session.close()
        self._session = None
