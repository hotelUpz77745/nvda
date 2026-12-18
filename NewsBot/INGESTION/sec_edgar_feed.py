# Path: NewsBot/INGESTION/sec_edgar_feed.py
# Role: Первоисточник SEC Form 8-K (бесплатный прямой EDGAR Atom или платный WS sec-api.io)

from __future__ import annotations

import asyncio
import contextlib
import datetime
import html
import os
import re
import socket
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

import aiohttp

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.fast_json import loads_json
from NewsBot.CORE.models import NewsEvent
from NewsBot.INGESTION.base_feed import BaseNewsFeed, NewsCallbackFn, is_placeholder_secret

_ITEM_RE = re.compile(r"\bItem\s+(\d+\.\d{2})\b", re.IGNORECASE)
_FORM_PREFIX_RE = re.compile(r"^\s*([A-Z0-9][A-Z0-9\-\/ ]{0,12}?)\s+-\s+", re.IGNORECASE)
_IX_HEADER_RE = re.compile(r"<ix:header>.*?</ix:header>", re.IGNORECASE | re.DOTALL)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_ATOM_NS = {"atom": "http://www.w3.org/2005/Atom"}
_TRACKED_SUBMISSION_FORMS = frozenset({"8-K", "8-K/A", "10-Q", "10-Q/A", "425", "SC 13D", "SC 13D/A"})


@dataclass(frozen=True, slots=True)
class SecEdgarConfig:
    enabled: bool
    ws_mode: bool
    ws_url: str
    api_key_env: str
    edgar_atom_url: str
    user_agent_env: str
    poll_interval_sec: float
    http_timeout_sec: float

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "SecEdgarConfig":
        return cls(
            enabled=bool(raw["enabled"]),
            ws_mode=bool(raw["ws_mode"]),
            ws_url=str(raw["ws_url"]).strip(),
            api_key_env=str(raw["api_key_env"]).strip(),
            edgar_atom_url=str(raw["edgar_atom_url"]).strip(),
            user_agent_env=str(raw["user_agent_env"]).strip(),
            poll_interval_sec=float(raw["poll_interval_sec"]),
            http_timeout_sec=float(raw["http_timeout_sec"]),
        )


def _parse_iso_ms(raw: str, fallback_ms: int) -> int:
    try:
        dt = datetime.datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
        return int(dt.timestamp() * 1000)
    except ValueError:
        return fallback_ms


class SecEdgarFeed(BaseNewsFeed):
    """
    Прямой первоисточник корпоративных событий SEC Form 8-K:
    - ws_mode=False: бесплатный официальный SEC EDGAR Atom feed (требует только User-Agent);
    - ws_mode=True: платный real-time WebSocket wss://stream.sec-api.io.
    """

    def __init__(
        self,
        cfg: SecEdgarConfig,
        cik_to_symbol: Optional[Dict[str, str]] = None,
        api_key: Optional[str] = None,
        user_agent: Optional[str] = None,
        atom_fetcher: Optional[Callable[[], str]] = None,
    ):
        super().__init__(feed_name="sec_edgar")
        self.cfg = cfg
        self.cik_to_symbol: Dict[str, str] = {
            str(k).zfill(10): str(v).upper().strip() for k, v in (cik_to_symbol or {}).items()
        }
        self.api_key: str = api_key if api_key is not None else os.environ.get(cfg.api_key_env, "")
        self.user_agent: str = (
            user_agent
            if user_agent is not None
            else os.environ.get(cfg.user_agent_env, "NewsImpulseBot/1.0 contact@example.com")
        )
        self._atom_fetcher = atom_fetcher
        self.logger = UnifiedLogger("SecEdgarFeed")
        self._session: Optional[aiohttp.ClientSession] = None
        self._seen_entry_ids: Set[str] = set()
        self._consecutive_poll_errors: int = 0

    def parse_atom_xml(self, xml_text: str, recv_ts_ms: Optional[int] = None) -> List[NewsEvent]:
        """Разбирает SEC EDGAR Atom XML в список NewsEvent с безопасной защитой от пустых/HTML ответов."""
        clean_xml = (xml_text or "").strip()
        if not clean_xml or "<feed" not in clean_xml.lower():
            return []
        now_ms = int(recv_ts_ms) if recv_ts_ms is not None else int(time.time() * 1000)
        events: List[NewsEvent] = []
        try:
            root = ET.fromstring(clean_xml)
        except ET.ParseError:
            return []

        for entry in root.findall("atom:entry", _ATOM_NS):
            entry_id = (entry.findtext("atom:id", default="", namespaces=_ATOM_NS) or "").strip()
            title = (entry.findtext("atom:title", default="", namespaces=_ATOM_NS) or "").strip()
            summary = (entry.findtext("atom:summary", default="", namespaces=_ATOM_NS) or "").strip()
            updated = (entry.findtext("atom:updated", default="", namespaces=_ATOM_NS) or "").strip()
            link_el = entry.find("atom:link", _ATOM_NS)
            url = link_el.attrib.get("href", "").strip() if link_el is not None else None

            if not title and not summary:
                continue

            combined = f"{title} {summary}"
            items = tuple(dict.fromkeys(_ITEM_RE.findall(combined)))
            matched_syms: List[str] = []
            for cik, sym in self.cik_to_symbol.items():
                cik_short = cik.lstrip("0")
                if cik in combined or (cik_short and f"({cik})" in combined) or (url and cik_short in url):
                    matched_syms.append(sym)

            m_form = _FORM_PREFIX_RE.match(title)
            form_type = m_form.group(1).strip().upper() if m_form else ("8-K" if "8-K" in title.upper() else None)
            events.append(
                NewsEvent(
                    event_id=entry_id or f"edgar_{now_ms}_{len(events)}",
                    source="sec_edgar",
                    author="SEC EDGAR",
                    title=title,
                    body=summary,
                    url=url or None,
                    source_ts_ms=_parse_iso_ms(updated, now_ms),
                    recv_ts_ms=now_ms,
                    sec_form_type=form_type,
                    sec_items=items,
                    raw_symbols=tuple(dict.fromkeys(matched_syms)),
                )
            )
        return events

    @staticmethod
    def extract_filing_excerpt(raw_html: str, max_chars: int = 1200) -> str:
        """Извлекает читаемый текст SEC-документа (без iXBRL-шапки), с фокусом на первый блок Item X.XX."""
        stripped_ix = _IX_HEADER_RE.sub(" ", raw_html or "")
        txt = html.unescape(_HTML_TAG_RE.sub(" ", stripped_ix))
        txt = re.sub(r"\s+", " ", txt).strip()
        if not txt:
            return ""
        m_item = _ITEM_RE.search(txt)
        if m_item is not None:
            return txt[m_item.start() : m_item.start() + max_chars].strip()
        return txt[:max_chars].strip()

    def parse_submissions_json(
        self,
        symbol: str,
        cik10: str,
        payload: Dict[str, Any],
        recv_ts_ms: Optional[int] = None,
    ) -> List[NewsEvent]:
        """Разбирает быстрый JSON Akamai CDN data.sec.gov/submissions/CIK{cik}.json."""
        now_ms = int(recv_ts_ms) if recv_ts_ms is not None else int(time.time() * 1000)
        company = str(payload.get("name") or symbol).strip()
        recent = (payload.get("filings") or {}).get("recent") or {}
        forms = recent.get("form") or []
        accs = recent.get("accessionNumber") or []
        acc_dts = recent.get("acceptanceDateTime") or []
        fdates = recent.get("filingDate") or []
        items_col = recent.get("items") or []
        prim_docs = recent.get("primaryDocument") or []
        prim_descs = recent.get("primaryDocDescription") or []

        out: List[NewsEvent] = []
        limit = min(8, len(forms))
        cik_num = int(cik10)
        sym_u = symbol.upper().strip()
        for idx in range(limit):
            form = str(forms[idx] or "").strip().upper()
            if form not in _TRACKED_SUBMISSION_FORMS:
                continue
            acc = str(accs[idx] or f"{cik10}_{idx}").strip()
            acc_nodash = acc.replace("-", "")
            doc_name = str(prim_docs[idx] if idx < len(prim_docs) else "").strip()
            doc_url = (
                f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_nodash}/{doc_name}"
                if doc_name
                else f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_nodash}/{acc}-index.htm"
            )
            raw_items = items_col[idx] if idx < len(items_col) else []
            items: Tuple[str, ...] = (
                tuple(str(it).strip() for it in raw_items if str(it).strip())
                if isinstance(raw_items, list)
                else ()
            )
            ts_raw = str((acc_dts[idx] if idx < len(acc_dts) else "") or (fdates[idx] if idx < len(fdates) else "")).strip()
            src_ts_ms = _parse_iso_ms(f"{ts_raw}T00:00:00+00:00" if len(ts_raw) == 10 else ts_raw, now_ms)
            desc = str(prim_descs[idx] if idx < len(prim_descs) else form).strip()
            items_s = f" Items: {', '.join(items)}" if items else ""
            title = f"SEC {form} - {company} ({sym_u}){items_s}"
            out.append(
                NewsEvent(
                    event_id=f"edgar_sub:{acc}",
                    source="sec_edgar",
                    author="SEC EDGAR",
                    title=title,
                    body=desc,
                    url=doc_url,
                    source_ts_ms=src_ts_ms,
                    recv_ts_ms=now_ms,
                    sec_form_type=form,
                    sec_items=items,
                    raw_symbols=(sym_u,),
                )
            )
        return out

    async def _poll_submissions_cik(
        self, cik10: str, sym: str, headers: Dict[str, str], warmup_only: bool
    ) -> List[NewsEvent]:
        assert self._session is not None
        url = f"https://data.sec.gov/submissions/CIK{cik10}.json"
        json_hdrs = {"User-Agent": headers["User-Agent"], "Accept": "application/json"}
        async with self._session.get(
            url, headers=json_hdrs, timeout=aiohttp.ClientTimeout(total=self.cfg.http_timeout_sec)
        ) as resp:
            if resp.status != 200:
                return []
            payload = await resp.json(content_type=None)
        if not isinstance(payload, dict):
            return []
        fresh: List[NewsEvent] = []
        for ev in self.parse_submissions_json(sym, cik10, payload):
            if ev.event_id in self._seen_entry_ids:
                continue
            self._seen_entry_ids.add(ev.event_id)
            if warmup_only:
                continue
            if ev.url and ev.url.endswith(".htm"):
                with contextlib.suppress(Exception):
                    async with self._session.get(
                        ev.url,
                        headers={"User-Agent": headers["User-Agent"]},
                        timeout=aiohttp.ClientTimeout(total=min(5.0, self.cfg.http_timeout_sec)),
                    ) as doc_resp:
                        if doc_resp.status == 200:
                            chunk = await doc_resp.content.read(131072)
                            excerpt = self.extract_filing_excerpt(chunk.decode("utf-8", errors="replace"))
                            if excerpt:
                                ev = NewsEvent(
                                    event_id=ev.event_id,
                                    source=ev.source,
                                    author=ev.author,
                                    title=ev.title,
                                    body=excerpt,
                                    url=ev.url,
                                    source_ts_ms=ev.source_ts_ms,
                                    recv_ts_ms=ev.recv_ts_ms,
                                    sec_form_type=ev.sec_form_type,
                                    sec_items=ev.sec_items,
                                    raw_symbols=ev.raw_symbols,
                                )
            fresh.append(ev)
        return fresh

    def parse_sec_api_ws_payload(self, payload: Any, recv_ts_ms: Optional[int] = None) -> List[NewsEvent]:
        """Разбирает JSON-массив/объект от wss://stream.sec-api.io."""
        now_ms = int(recv_ts_ms) if recv_ts_ms is not None else int(time.time() * 1000)
        rows = payload if isinstance(payload, list) else ([payload] if isinstance(payload, dict) else [])
        out: List[NewsEvent] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            form = str(row.get("formType") or "").strip().upper()
            company = str(row.get("companyName") or "").strip()
            ticker = str(row.get("ticker") or "").strip().upper()
            cik = str(row.get("cik") or "").strip().zfill(10) if row.get("cik") else ""
            raw_items = row.get("items")
            items: Tuple[str, ...] = ()
            if isinstance(raw_items, list):
                parsed = []
                for it in raw_items:
                    m = re.search(r"(\d+\.\d{2})", str(it))
                    if m:
                        parsed.append(m.group(1))
                items = tuple(dict.fromkeys(parsed))
            desc = str(row.get("description") or "").strip()
            title = f"SEC {form}: {company} ({ticker}) Items: {', '.join(items)}".strip()
            url = str(row.get("linkToFilingDetails") or row.get("linkToTxt") or "").strip() or None
            filed_at = str(row.get("filedAt") or "")
            raw_syms = []
            if cik in self.cik_to_symbol:
                raw_syms.append(self.cik_to_symbol[cik])
            elif ticker:
                raw_syms.append(f"{ticker}USDT")

            out.append(
                NewsEvent(
                    event_id=str(row.get("accessionNo") or row.get("id") or f"secws_{now_ms}"),
                    source="sec_edgar",
                    author="SEC-API WS",
                    title=title,
                    body=desc,
                    url=url,
                    source_ts_ms=_parse_iso_ms(filed_at, now_ms),
                    recv_ts_ms=now_ms,
                    sec_form_type=form or None,
                    sec_items=items,
                    raw_symbols=tuple(dict.fromkeys(raw_syms)),
                )
            )
        return out

    async def _run_atom_poller(self, on_event: NewsCallbackFn) -> None:
        headers = {
            "User-Agent": self.user_agent,
            "Accept": "application/atom+xml",
            "Accept-Encoding": "gzip, deflate",
        }
        first_pass = True
        cik_items = list(self.cik_to_symbol.items())
        while not self._stop.is_set():
            sleep_sec = float(self.cfg.poll_interval_sec)
            try:
                events: List[NewsEvent] = []
                if self._atom_fetcher is not None:
                    xml_text = await asyncio.to_thread(self._atom_fetcher)
                    events.extend(self.parse_atom_xml(xml_text))
                else:
                    assert self._session is not None
                    if cik_items:
                        batches = await asyncio.gather(
                            *(self._poll_submissions_cik(cik, sym, headers, warmup_only=first_pass) for cik, sym in cik_items),
                            return_exceptions=True,
                        )
                        for res in batches:
                            if isinstance(res, list):
                                events.extend(res)
                    if self.cfg.edgar_atom_url:
                        with contextlib.suppress(Exception):
                            async with self._session.get(
                                self.cfg.edgar_atom_url,
                                headers=headers,
                                timeout=aiohttp.ClientTimeout(total=self.cfg.http_timeout_sec),
                            ) as resp:
                                if resp.status == 200:
                                    atom_txt = await resp.text()
                                    if "<feed" in atom_txt.lower():
                                        events.extend(self.parse_atom_xml(atom_txt))
                self._connected = True
                if self._consecutive_poll_errors > 0:
                    self.logger.info(
                        f"[SEC_EDGAR] Recovered after {self._consecutive_poll_errors} consecutive poll errors"
                    )
                    self._consecutive_poll_errors = 0
                for ev in events:
                    if ev.event_id in self._seen_entry_ids:
                        continue
                    self._seen_entry_ids.add(ev.event_id)
                    # На самом первом снимке прогреваем кэш старых ID, чтобы не торговать вчерашние 8-K
                    if first_pass and self._atom_fetcher is None:
                        continue
                    self.events_emitted += 1
                    await on_event(ev)
                first_pass = False
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self._connected = False
                self._consecutive_poll_errors += 1
                err_desc = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
                sleep_sec = min(120.0, float(self.cfg.poll_interval_sec) * (2 ** min(4, self._consecutive_poll_errors)))
                if self._consecutive_poll_errors in (1, 5) or (self._consecutive_poll_errors % 10 == 0):
                    self.logger.warning(
                        f"[SEC_EDGAR] Poll error (#{self._consecutive_poll_errors}): {err_desc} (next in {sleep_sec:.1f}s)"
                    )
                else:
                    self.logger.debug(
                        f"[SEC_EDGAR] Poll error (#{self._consecutive_poll_errors}): {err_desc}"
                    )
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(sleep_sec)

    async def _run_ws_stream(self, on_event: NewsCallbackFn) -> None:
        if is_placeholder_secret(self.api_key):
            self.logger.warning(
                f"[SEC_EDGAR] ws_mode=true, но ключ {self.cfg.api_key_env} не задан (заглушка)."
            )
            return
        assert self._session is not None
        sep = "&" if "?" in self.cfg.ws_url else "?"
        url = f"{self.cfg.ws_url}{sep}apiKey={self.api_key}"
        while not self._stop.is_set():
            try:
                async with self._session.ws_connect(url, autoping=True, heartbeat=15.0) as ws:
                    self._connected = True
                    self.logger.info("[SEC_EDGAR] Connected to SEC-API WebSocket")
                    async for msg in ws:
                        if self._stop.is_set():
                            break
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            recv_ms = int(time.time() * 1000)
                            for ev in self.parse_sec_api_ws_payload(loads_json(msg.data), recv_ts_ms=recv_ms):
                                self.events_emitted += 1
                                await on_event(ev)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self._connected = False
                self.logger.warning(f"[SEC_EDGAR] WS error: {exc}")
                await asyncio.sleep(2.0)

    async def run(self, on_event: NewsCallbackFn) -> None:
        if not self.cfg.enabled:
            return
        connector = aiohttp.TCPConnector(family=socket.AF_INET, ttl_dns_cache=300)
        self._session = aiohttp.ClientSession(connector=connector)
        try:
            if self.cfg.ws_mode:
                await self._run_ws_stream(on_event)
            else:
                await self._run_atom_poller(on_event)
        finally:
            await self.aclose()

    async def aclose(self) -> None:
        await super().aclose()
        if self._session is not None and not self._session.closed:
            with contextlib.suppress(Exception):
                await self._session.close()
        self._session = None
