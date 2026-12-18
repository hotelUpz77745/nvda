# Path: NewsBot/INGESTION/synoptic_feed.py
# Role: WebSocket-адаптер Synoptic (единый стрим соцсетей, пресс-релизов и новостных лент)

from __future__ import annotations

import asyncio
import contextlib
import datetime
import html
import os
import random
import re
import socket
import time
from dataclasses import dataclass
from typing import Any, Dict, Optional, Tuple

import aiohttp

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.fast_json import loads_json
from NewsBot.CORE.models import NewsEvent
from NewsBot.INGESTION.base_feed import BaseNewsFeed, NewsCallbackFn, is_placeholder_secret

_BR_RE = re.compile(r"<br\s*/?>", re.IGNORECASE)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_SPACES_RE = re.compile(r"[ \t]+")


def _clean_synoptic_title_body(raw_title: str, raw_body: str) -> Tuple[str, str]:
    """Очищает HTML (<br>, entities) и при пустом title извлекает 1-ю строку body в title (для VADER/CSV/TG)."""
    def _clean_block(s: str) -> str:
        t = html.unescape(_BR_RE.sub("\n", s or ""))
        t = _HTML_TAG_RE.sub(" ", t)
        return "\n".join(_SPACES_RE.sub(" ", ln).strip() for ln in t.splitlines() if ln.strip())

    title_c = _clean_block(raw_title).replace("\n", " ").strip()
    body_c = _clean_block(raw_body)
    if not title_c and body_c:
        lines = body_c.splitlines()
        title_c = lines[0][:240].strip()
        rest = " ".join(lines[1:]).strip()
        body_c = rest[:4000] if rest else ""
    else:
        body_c = body_c.replace("\n", " ").strip()[:4000]
    return title_c[:240], body_c


@dataclass(frozen=True, slots=True)
class SynopticConfig:
    enabled: bool
    ws_url: str
    api_key_env: str
    ping_sec: float
    reconnect_min_sec: float
    reconnect_max_sec: float
    stream_ids: Tuple[str, ...] = ()
    ignore_title_prefixes: Tuple[str, ...] = ()

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "SynopticConfig":
        raw_ids = raw["stream_ids"]
        s_ids = tuple(str(x).strip() for x in raw_ids if str(x).strip()) if isinstance(raw_ids, list) else ()
        raw_ign = raw["ignore_title_prefixes"]
        ign_p = tuple(str(x).strip().upper() for x in raw_ign if str(x).strip()) if isinstance(raw_ign, list) else ()
        return cls(
            enabled=bool(raw["enabled"]),
            ws_url=str(raw["ws_url"]).strip(),
            api_key_env=str(raw["api_key_env"]).strip(),
            ping_sec=float(raw["ping_sec"]),
            reconnect_min_sec=float(raw["reconnect_min_sec"]),
            reconnect_max_sec=float(raw["reconnect_max_sec"]),
            stream_ids=s_ids,
            ignore_title_prefixes=ign_p,
        )


def _parse_iso_or_ms(value: Any, fallback_ms: int) -> int:
    if value is None:
        return fallback_ms
    if isinstance(value, (int, float)):
        v = int(value)
        return v * 1000 if v < 10_000_000_000 else v
    if isinstance(value, str):
        s = value.strip()
        if s.isdigit():
            v = int(s)
            return v * 1000 if v < 10_000_000_000 else v
        try:
            dt = datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))
            return int(dt.timestamp() * 1000)
        except ValueError:
            return fallback_ms
    return fallback_ms


class SynopticWsFeed(BaseNewsFeed):
    """Адаптер WebSocket-потока Synoptic (поддерживает превью и платные тиры)."""

    def __init__(self, cfg: SynopticConfig, api_key: Optional[str] = None):
        super().__init__(feed_name="synoptic")
        self.cfg = cfg
        self.api_key: str = api_key if api_key is not None else os.environ.get(cfg.api_key_env, "")
        self.logger = UnifiedLogger("SynopticWsFeed")
        self._session: Optional[aiohttp.ClientSession] = None

    @staticmethod
    def parse_payload(
        payload: Any,
        recv_ts_ms: Optional[int] = None,
        ignore_title_prefixes: Tuple[str, ...] = (),
    ) -> Optional[NewsEvent]:
        if not isinstance(payload, dict):
            return None
        data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
        raw_title = str(data.get("title") or data.get("headline") or "").strip()
        raw_body = str(data.get("text") or data.get("body") or data.get("content") or "").strip()
        title, body = _clean_synoptic_title_body(raw_title, raw_body)
        if not title and not body:
            return None
        if ignore_title_prefixes:
            title_u = title.upper()
            if any(title_u.startswith(pref) for pref in ignore_title_prefixes):
                return None
        now_ms = int(recv_ts_ms) if recv_ts_ms is not None else int(time.time() * 1000)
        src_ts_ms = _parse_iso_or_ms(
            data.get("publishedAt") or data.get("timestamp") or data.get("createdAt"),
            fallback_ms=now_ms,
        )
        ev_id = str(data.get("id") or data.get("eventId") or f"syn_{src_ts_ms}")
        url = str(data.get("url") or data.get("link") or "").strip() or None
        author = str(data.get("author") or data.get("streamName") or data.get("source") or "").strip() or None
        tickers = data.get("tickers")
        raw_syms = tuple(
            f"{str(t).upper().strip().replace('USDT', '')}USDT"
            for t in (tickers if isinstance(tickers, list) else [])
            if isinstance(t, str) and t.strip()
        )
        return NewsEvent(
            event_id=ev_id,
            source="synoptic",
            author=author,
            title=title,
            body=body,
            url=url,
            source_ts_ms=src_ts_ms,
            recv_ts_ms=now_ms,
            raw_symbols=raw_syms,
        )

    async def run(self, on_event: NewsCallbackFn) -> None:
        if not self.cfg.enabled:
            return
        if is_placeholder_secret(self.api_key):
            self.logger.warning(
                f"[SYNOPTIC] Ключ {self.cfg.api_key_env} не задан (заглушка). Подключение пропущено."
            )
            return

        connector = aiohttp.TCPConnector(family=socket.AF_INET, ttl_dns_cache=300)
        self._session = aiohttp.ClientSession(connector=connector)
        backoff = self.cfg.reconnect_min_sec
        sep = "&" if "?" in self.cfg.ws_url else "?"
        url = f"{self.cfg.ws_url}{sep}apiKey={self.api_key}"
        if self.cfg.stream_ids:
            url += "&streamIds=" + ",".join(self.cfg.stream_ids)

        try:
            while not self._stop.is_set():
                no_streams_notice = False
                try:
                    async with self._session.ws_connect(
                        url,
                        headers={"x-api-key": self.api_key},
                        autoping=True,
                        heartbeat=self.cfg.ping_sec,
                        max_msg_size=0,
                    ) as ws:
                        connected_at = time.monotonic()
                        saw_payload = False
                        self._connected = True
                        self.logger.info(
                            f"[SYNOPTIC] Connected to WS stream (streams={len(self.cfg.stream_ids) or 'account_default'})"
                        )
                        async for msg in ws:
                            if self._stop.is_set():
                                break
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                saw_payload = True
                                recv_ms = int(time.time() * 1000)
                                try:
                                    payload = loads_json(msg.data)
                                except Exception:
                                    continue
                                if isinstance(payload, dict) and payload.get("event") in ("ack", "sub_ack", "info"):
                                    info_msg = str((payload.get("data") or {}).get("message") or "")
                                    if payload.get("event") == "sub_ack":
                                        self.logger.info(f"[SYNOPTIC] {info_msg}")
                                    elif "no readable streams" in info_msg.lower():
                                        no_streams_notice = True
                                        self.logger.warning(
                                            "[SYNOPTIC] Нет доступных подписок на стримы в аккаунте Synoptic "
                                            "(подпишитесь на нужные free-стримы на synoptic.com/p/marketplace/streams). Повтор через 60с."
                                        )
                                    continue
                                ev = self.parse_payload(
                                    payload,
                                    recv_ts_ms=recv_ms,
                                    ignore_title_prefixes=self.cfg.ignore_title_prefixes,
                                )
                                if ev is not None:
                                    self.events_emitted += 1
                                    await on_event(ev)
                            elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED):
                                self.logger.warning(
                                    f"[SYNOPTIC] WS closed ({msg.type.name}, code={ws.close_code}, extra={str(msg.extra or '')[:80]})"
                                )
                                break
                        if (time.monotonic() - connected_at) >= 15.0 or saw_payload:
                            backoff = self.cfg.reconnect_min_sec
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    self._connected = False
                    self.logger.warning(f"[SYNOPTIC] Reconnecting in {backoff:.1f}s: {exc}")
                self._connected = False
                if self._stop.is_set():
                    break
                delay = 60.0 if no_streams_notice else min(self.cfg.reconnect_max_sec, backoff * (0.7 + random.random() * 0.6))
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.sleep(delay)
                if not no_streams_notice:
                    backoff = min(self.cfg.reconnect_max_sec, backoff * 1.7)
        finally:
            await self.aclose()

    async def aclose(self) -> None:
        await super().aclose()
        if self._session is not None and not self._session.closed:
            with contextlib.suppress(Exception):
                await self._session.close()
        self._session = None
