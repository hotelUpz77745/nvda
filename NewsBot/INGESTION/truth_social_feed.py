# Path: NewsBot/INGESTION/truth_social_feed.py
# Role: DIY Mastodon JSON поллер Truth Social (для прямого мониторинга постов Трампа)

from __future__ import annotations

import asyncio
import contextlib
import datetime
import html
import re
import socket
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple

import aiohttp

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.models import NewsEvent
from NewsBot.INGESTION.base_feed import BaseNewsFeed, NewsCallbackFn

_HTML_TAG_RE = re.compile(r"<[^>]+>")


@dataclass(frozen=True, slots=True)
class TruthSocialConfig:
    enabled: bool
    base_url: str
    account_ids: Tuple[str, ...]
    poll_interval_sec: float
    http_timeout_sec: float

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "TruthSocialConfig":
        return cls(
            enabled=bool(raw["enabled"]),
            base_url=str(raw["base_url"]).rstrip("/"),
            account_ids=tuple(str(a).strip() for a in raw["account_ids"] if str(a).strip()),
            poll_interval_sec=float(raw["poll_interval_sec"]),
            http_timeout_sec=float(raw["http_timeout_sec"]),
        )


def strip_html_text(raw_html: str) -> str:
    return re.sub(r"\s+", " ", html.unescape(_HTML_TAG_RE.sub(" ", raw_html or ""))).strip()


class TruthSocialPollerFeed(BaseNewsFeed):
    """Опрашивает публичный Mastodon API Truth Social /api/v1/accounts/{id}/statuses."""

    def __init__(
        self,
        cfg: TruthSocialConfig,
        statuses_fetcher: Optional[Callable[[str, Optional[str]], List[Dict[str, Any]]]] = None,
    ):
        super().__init__(feed_name="truth_social")
        self.cfg = cfg
        self._statuses_fetcher = statuses_fetcher
        self.logger = UnifiedLogger("TruthSocialFeed")
        self._session: Optional[aiohttp.ClientSession] = None
        self._last_id_by_account: Dict[str, str] = {}

    @staticmethod
    def parse_status(status: Dict[str, Any], recv_ts_ms: Optional[int] = None) -> Optional[NewsEvent]:
        if not isinstance(status, dict):
            return None
        text = strip_html_text(str(status.get("content") or ""))
        if not text:
            return None
        now_ms = int(recv_ts_ms) if recv_ts_ms is not None else int(time.time() * 1000)
        created = str(status.get("created_at") or "")
        try:
            src_ts_ms = int(datetime.datetime.fromisoformat(created.replace("Z", "+00:00")).timestamp() * 1000)
        except ValueError:
            src_ts_ms = now_ms
        acc = status.get("account") if isinstance(status.get("account"), dict) else {}
        author = str(acc.get("acct") or acc.get("username") or "TruthSocial")
        return NewsEvent(
            event_id=str(status.get("id") or f"ts_{src_ts_ms}"),
            source="truth_social",
            author=author,
            title=text[:140],
            body=text,
            url=str(status.get("url") or "").strip() or None,
            source_ts_ms=src_ts_ms,
            recv_ts_ms=now_ms,
        )

    async def _poll_account(self, account_id: str, on_event: NewsCallbackFn, warmup: bool) -> None:
        since_id = self._last_id_by_account.get(account_id)
        if self._statuses_fetcher is not None:
            rows = await asyncio.to_thread(self._statuses_fetcher, account_id, since_id)
        else:
            assert self._session is not None
            url = f"{self.cfg.base_url}/api/v1/accounts/{account_id}/statuses"
            params: Dict[str, Any] = {"limit": 10, "exclude_replies": "true"}
            if since_id is not None:
                params["since_id"] = since_id
            async with self._session.get(
                url,
                params=params,
                headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"},
                timeout=aiohttp.ClientTimeout(total=self.cfg.http_timeout_sec),
            ) as resp:
                if resp.status != 200:
                    return
                data = await resp.json()
                rows = data if isinstance(data, list) else []

        if not rows:
            return
        newest_id = str(rows[0].get("id") or "")
        if newest_id:
            self._last_id_by_account[account_id] = newest_id
        if warmup and self._statuses_fetcher is None:
            return
        for row in reversed(rows):
            ev = self.parse_status(row)
            if ev is not None:
                self.events_emitted += 1
                await on_event(ev)

    async def run(self, on_event: NewsCallbackFn) -> None:
        if not self.cfg.enabled or not self.cfg.account_ids:
            return
        connector = aiohttp.TCPConnector(family=socket.AF_INET, ttl_dns_cache=300)
        self._session = aiohttp.ClientSession(connector=connector)
        warmup = True
        try:
            while not self._stop.is_set():
                try:
                    for acc_id in self.cfg.account_ids:
                        if self._stop.is_set():
                            break
                        await self._poll_account(acc_id, on_event, warmup=warmup)
                    self._connected = True
                    warmup = False
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    self._connected = False
                    self.logger.warning(f"[TRUTH_SOCIAL] Poll error: {exc}")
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
