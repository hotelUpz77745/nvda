# Path: NewsBot/demo_news_parser.py
# Role: Демонстрационно-тестовый модуль связки "Парсер новостей -> Tier-0 -> Tier-1 Оценка" (логи + Telegram)

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import datetime
import email.utils
import html
import os
import re
import sys
import time
import urllib.parse
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import requests

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from API.env_loader import load_dotenv_file
from NewsBot.CLASSIFIER.classifier_factory import ClassifierFactory
from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.config_loader import NewsStrategyPassport, StrictConfigLoader
from NewsBot.CORE.models import ClassificationVerdict, NewsEvent, PrefilterMatch
from NewsBot.INGESTION.deduplicator import EventDeduplicator
from NewsBot.INGESTION.sec_edgar_feed import SecEdgarConfig, SecEdgarFeed
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper
from NewsBot.PREFILTER.explainer import NewsScoringExplainer, XRayTrace
from NewsBot.TG.tg_adapter import TelegramAdapter, resolve_tg_token_from_env

_HTML_TAG_RE = re.compile(r"<[^>]+>")


def _clean_html(raw: str) -> str:
    return re.sub(r"\s+", " ", html.unescape(_HTML_TAG_RE.sub(" ", raw or ""))).strip()


def _fmt_utc(ts_ms: int) -> str:
    return datetime.datetime.fromtimestamp(ts_ms / 1000.0, tz=datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


@dataclass(frozen=True, slots=True)
class DemoEvalRecord:
    """Подробный результат прохождения одной новости через парсер, Tier-0, Tier-1 и X-Ray разбор."""

    event: NewsEvent
    is_duplicate: bool
    prefilter_match: Optional[PrefilterMatch]
    tier0_ms: float
    verdict: Optional[ClassificationVerdict]
    tier1_ms: float
    final_decision: str
    final_reason: str
    xray: Optional[XRayTrace] = None


class HistoricalNewsFetcher:
    """
    Загрузчик новостей для мгновенного визуального теста (без ожидания реалтайма):
    1. Живой бесплатный Google News RSS за последние N дней по тикерам вочлиста;
    2. Живой бесплатный SEC EDGAR Submissions JSON (Form 8-K) за последние N дней;
    3. Живой снимок SEC EDGAR Atom 8-K прямо сейчас;
    4. Эталонный пакет сценариев (уход/увольнение Хуанга, слухи/опровержение, возвращение в NVIDIA, тарифы Трампа, шум).
    """

    DEFAULT_QUERIES: Tuple[str, ...] = (
        "Nvidia Jensen Huang CEO",
        "Tesla Elon Musk SEC deliveries",
        "Trump tariffs crypto bitcoin",
        "Coinbase SEC lawsuit MicroStrategy Bitcoin",
    )

    def __init__(
        self,
        user_agent: str,
        http_timeout_sec: float = 10.0,
        http_get_fn: Optional[Callable[[str, Dict[str, str], float], str]] = None,
    ):
        self.user_agent = user_agent
        self.http_timeout_sec = float(http_timeout_sec)
        self._http_get_fn = http_get_fn
        self._session = requests.Session()
        self.logger = UnifiedLogger("DemoNewsFetcher")

    def _get_text(self, url: str, headers: Dict[str, str]) -> str:
        if self._http_get_fn is not None:
            return self._http_get_fn(url, headers, self.http_timeout_sec)
        resp = self._session.get(url, headers=headers, timeout=self.http_timeout_sec)
        resp.raise_for_status()
        return resp.text

    def fetch_google_news_rss(
        self,
        queries: Sequence[str],
        days: int = 30,
        max_per_query: int = 4,
    ) -> List[NewsEvent]:
        """Забирает реальные заголовки и тела новостей из Google News RSS за последние N дней."""
        now_ms = int(time.time() * 1000)
        cutoff_ms = now_ms - int(days * 86400 * 1000)
        events: List[NewsEvent] = []

        for q in queries:
            encoded = urllib.parse.quote_plus(f"{q} when:{int(days)}d")
            url = f"https://news.google.com/rss/search?q={encoded}&hl=en-US&gl=US&ceid=US:en"
            try:
                xml_text = self._get_text(url, {"User-Agent": "Mozilla/5.0"})
                root = ET.fromstring(xml_text)
            except Exception as exc:
                self.logger.warning(f"[RSS] Ошибка загрузки '{q}': {exc}")
                continue

            count = 0
            for item in root.findall("./channel/item"):
                if count >= max_per_query:
                    break
                title = _clean_html(item.findtext("title") or "")
                desc = _clean_html(item.findtext("description") or "")
                link = (item.findtext("link") or "").strip() or None
                guid = (item.findtext("guid") or "").strip() or f"gnews_{len(events)}"
                pub_raw = (item.findtext("pubDate") or "").strip()
                source_el = item.find("source")
                author = (source_el.text or "GoogleNews").strip() if source_el is not None else "GoogleNews"

                try:
                    dt = email.utils.parsedate_to_datetime(pub_raw)
                    src_ts_ms = int(dt.timestamp() * 1000)
                except Exception:
                    src_ts_ms = now_ms

                if src_ts_ms < cutoff_ms:
                    continue
                events.append(
                    NewsEvent(
                        event_id=guid,
                        source="google_news_rss",
                        author=author,
                        title=title,
                        body=desc if desc != title else title,
                        url=link,
                        source_ts_ms=src_ts_ms,
                        recv_ts_ms=int(time.time() * 1000),
                    )
                )
                count += 1
        return events

    def fetch_sec_edgar_submissions_8k(
        self,
        cik_to_symbol: Dict[str, str],
        days: int = 45,
        max_per_cik: int = 3,
    ) -> List[NewsEvent]:
        """Забирает реальные исторические Form 8-K по CIK компаний вочлиста из SEC data.sec.gov."""
        now_ms = int(time.time() * 1000)
        cutoff_dt = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=int(days))
        headers = {"User-Agent": self.user_agent, "Accept": "application/json"}
        events: List[NewsEvent] = []

        for cik, sym in cik_to_symbol.items():
            cik10 = str(cik).zfill(10)
            url = f"https://data.sec.gov/submissions/CIK{cik10}.json"
            try:
                raw_text = self._get_text(url, headers)
                data = requests.compat.json.loads(raw_text)
            except Exception as exc:
                self.logger.warning(f"[SEC_SUBMISSIONS] Не удалось загрузить CIK {cik10} ({sym}): {exc}")
                continue

            company = str(data.get("name") or sym)
            recent = data.get("filings", {}).get("recent", {})
            forms = recent.get("form", [])
            dates = recent.get("filingDate", [])
            items_list = recent.get("items", [])
            accs = recent.get("accessionNumber", [])
            descs = recent.get("primaryDocDescription", [])

            added = 0
            for idx, form in enumerate(forms):
                if added >= max_per_cik:
                    break
                if str(form).upper() != "8-K":
                    continue
                fdate_str = str(dates[idx]) if idx < len(dates) else ""
                try:
                    fdt = datetime.datetime.strptime(fdate_str, "%Y-%m-%d").replace(tzinfo=datetime.timezone.utc)
                except ValueError:
                    continue
                if fdt < cutoff_dt:
                    continue
                raw_items = items_list[idx] if idx < len(items_list) else []
                parsed_items = tuple(str(it).strip() for it in raw_items) if isinstance(raw_items, list) else ()
                acc = str(accs[idx]) if idx < len(accs) else f"{cik10}_{idx}"
                desc = str(descs[idx]) if idx < len(descs) else "Form 8-K Current Report"
                acc_nodash = acc.replace("-", "")
                doc_url = f"https://www.sec.gov/Archives/edgar/data/{int(cik10)}/{acc_nodash}/{acc}-index.htm"

                events.append(
                    NewsEvent(
                        event_id=acc,
                        source="sec_edgar_history",
                        author="SEC EDGAR",
                        title=f"8-K - {company} ({cik10}) | Items: {', '.join(parsed_items) or 'N/A'}",
                        body=f"{company} filed Form 8-K on {fdate_str}. Items: {', '.join(parsed_items)}. {desc}",
                        url=doc_url,
                        source_ts_ms=int(fdt.timestamp() * 1000),
                        recv_ts_ms=now_ms,
                        sec_form_type="8-K",
                        sec_items=parsed_items,
                        raw_symbols=(sym,),
                    )
                )
                added += 1
        return events

    def fetch_sec_live_atom(self, sec_cfg: SecEdgarConfig, cik_to_symbol: Dict[str, str], limit: int = 10) -> List[NewsEvent]:
        """Мгновенно забирает текущую живую ленту SEC EDGAR Atom Form 8-K."""
        feed = SecEdgarFeed(sec_cfg, cik_to_symbol=cik_to_symbol, user_agent=self.user_agent)
        xml_text = self._get_text(sec_cfg.edgar_atom_url, {"User-Agent": self.user_agent, "Accept": "application/atom+xml"})
        return feed.parse_atom_xml(xml_text)[:limit]

    @staticmethod
    def build_reference_scenarios() -> List[NewsEvent]:
        """Эталонный контрольный пакет: уход Хуанга, слух/фейк, возвращение Хуанга, санкции, Трамп, шум."""
        now_ms = int(time.time() * 1000)
        day_ms = 86_400_000
        return [
            NewsEvent(
                event_id="scen_nvda_exit_1",
                source="scenario_archive",
                author="SEC 8-K / Reuters",
                title="BREAKING: NVIDIA CEO Jensen Huang resigns immediately amid board dispute",
                body="NVIDIA Corp filed Form 8-K Item 5.02: CEO Jensen Huang steps down effective today; guidance cut expected.",
                url="https://example.com/nvda-huang-resigns",
                source_ts_ms=now_ms - 14 * day_ms,
                recv_ts_ms=now_ms,
                sec_form_type="8-K",
                sec_items=("5.02",),
                raw_symbols=("NVDAUSDT",),
            ),
            NewsEvent(
                event_id="scen_nvda_rumor_2",
                source="scenario_archive",
                author="X / Unverified",
                title="Unconfirmed rumor: Nvidia denies Jensen Huang bankruptcy hoax",
                body="Parody account claims Nvidia is insolvent; sources say this is fake and unconfirmed rumor.",
                url="https://example.com/nvda-rumor",
                source_ts_ms=now_ms - 7 * day_ms,
                recv_ts_ms=now_ms,
            ),
            NewsEvent(
                event_id="scen_nvda_return_3",
                source="scenario_archive",
                author="Bloomberg Terminal",
                title="URGENT: Nvidia board reinstates Jensen Huang as CEO effective immediately",
                body="Nvidia board votes unanimously to bring back Jensen Huang as CEO and raises guidance for Blackwell demand.",
                url="https://example.com/nvda-huang-reinstated",
                source_ts_ms=now_ms - 2 * day_ms,
                recv_ts_ms=now_ms,
                sec_form_type="8-K",
                sec_items=("5.02",),
                raw_symbols=("NVDAUSDT",),
            ),
            NewsEvent(
                event_id="scen_nvda_bis_4",
                source="scenario_archive",
                author="Reuters",
                title="US Commerce Department BIS imposes export ban on Nvidia China chips",
                body="New BIS export restrictions ban H20 shipments to China effective immediately.",
                url="https://example.com/nvda-bis-ban",
                source_ts_ms=now_ms - 5 * day_ms,
                recv_ts_ms=now_ms,
            ),
            NewsEvent(
                event_id="scen_trump_tariff_5",
                source="scenario_archive",
                author="Truth Social",
                title="Donald Trump pauses tariffs for 90 days and announces strategic crypto reserve",
                body="President Trump signed an executive order that pauses tariffs and outlines a strategic reserve for Bitcoin.",
                url="https://example.com/trump-pauses-tariffs",
                source_ts_ms=now_ms - 3 * day_ms,
                recv_ts_ms=now_ms,
            ),
            NewsEvent(
                event_id="scen_coin_sec_6",
                source="scenario_archive",
                author="SEC Press Release",
                title="SEC drops lawsuit against Coinbase in landmark settlement",
                body="The SEC dismisses enforcement lawsuit against Coinbase; CEO Brian Armstrong calls it a major win.",
                url="https://example.com/coin-sec-drops",
                source_ts_ms=now_ms - 4 * day_ms,
                recv_ts_ms=now_ms,
            ),
            NewsEvent(
                event_id="scen_noise_7",
                source="scenario_archive",
                author="TechBlog",
                title="Nvidia releases new gaming driver for Cyberpunk 2077",
                body="Routine software update improves frame rates for desktop graphics cards.",
                url="https://example.com/nvda-driver",
                source_ts_ms=now_ms - 1 * day_ms,
                recv_ts_ms=now_ms,
            ),
        ]


class NewsPipelineDemoRunner:
    """Прогоняет ленту новостей через боевые домены Dedup -> Tier-0 -> Tier-1 с подробным выводом в лог и TG."""

    def __init__(
        self,
        passport: NewsStrategyPassport,
        app_cfg: Dict[str, Any],
        engine_override: Optional[str] = None,
        tg_adapter: Optional[TelegramAdapter] = None,
        log_file: Optional[Path] = None,
    ):
        self.app_cfg = app_cfg
        if engine_override:
            new_clf_cfg = dataclasses.replace(passport.classifier, engine=engine_override.strip().lower())
            passport = dataclasses.replace(passport, classifier=new_clf_cfg)
        self.passport = passport
        self.logger = UnifiedLogger("DemoNewsParser", log_file=log_file)
        self.dedup = EventDeduplicator(
            ring_size=int(app_cfg["news_feeds"]["dedup_ring_size"]),
            ttl_sec=float(app_cfg["news_feeds"]["dedup_ttl_sec"]),
        )
        self.prefilter = EntityWatchlistMapper(
            allowed_symbols=passport.symbols,
            entities=passport.watchlist_entities,
            prefilter_cfg=passport.prefilter,
        )
        self.classifier = ClassifierFactory.create(passport.classifier)
        self.explainer = NewsScoringExplainer(passport, self.prefilter, self.classifier)
        self.tg_adapter = tg_adapter

    async def evaluate_events(
        self,
        events: Sequence[NewsEvent],
        send_tg: bool = False,
        tg_include_all_tier0: bool = False,
    ) -> List[DemoEvalRecord]:
        records: List[DemoEvalRecord] = []
        cl_cfg = self.passport.classifier
        self.logger.info("=" * 84)
        self.logger.info(f"РЕЖИМ ОЦЕНКИ: {self.explainer._engine_badge()}")
        self.logger.info(
            f"ПОРОГИ: min_confidence_ratio={cl_cfg.min_confidence_ratio:.2f} | "
            f"min_impact_score={cl_cfg.min_impact_score}/10 | "
            f"proximity<={self.passport.prefilter.proximity_max_chars} chars | "
            f"negation_win<={self.passport.prefilter.negation_window_chars} chars"
        )
        self.logger.info("=" * 84)

        for idx, ev in enumerate(events, 1):
            if self.dedup.is_duplicate(ev):
                rec = DemoEvalRecord(ev, True, None, 0.0, None, 0.0, "DUPLICATE", "DROPPED_BY_DEDUP", None)
                records.append(rec)
                self._log_record(idx, rec)
                continue

            t0 = time.perf_counter()
            match = self.prefilter.evaluate(ev)
            t0_ms = (time.perf_counter() - t0) * 1000.0

            if match is None:
                xray = self.explainer.explain(ev, None, None)
                rec = DemoEvalRecord(ev, False, None, t0_ms, None, 0.0, "SKIP_TIER0", "NO_ENTITY_OR_NEGATED", xray)
                records.append(rec)
                self._log_record(idx, rec)
                continue

            primary_sym = match.matched_symbols[0]
            t1 = time.perf_counter()
            verdict = await self.classifier.classify(match, primary_sym)
            t1_ms = (time.perf_counter() - t1) * 1000.0

            if verdict.side == "NEUTRAL":
                decision, reason = "SKIP_NEUTRAL", verdict.reason
            elif cl_cfg.block_if_rumor and verdict.is_rumor:
                decision, reason = "SKIP_RUMOR", "IS_RUMOR"
            elif verdict.confidence_ratio < cl_cfg.min_confidence_ratio or verdict.impact_score < cl_cfg.min_impact_score:
                decision = "SKIP_LOW_SCORE"
                reason = f"conf={verdict.confidence_ratio:.2f}<{cl_cfg.min_confidence_ratio:.2f} or impact={verdict.impact_score}<{cl_cfg.min_impact_score}"
            else:
                decision, reason = f"SIGNAL_{verdict.side}", verdict.reason

            xray = self.explainer.explain(ev, match, verdict)
            rec = DemoEvalRecord(ev, False, match, t0_ms, verdict, t1_ms, decision, reason, xray)
            records.append(rec)
            self._log_record(idx, rec)

            should_push = send_tg and (decision.startswith("SIGNAL_") or tg_include_all_tier0)
            if should_push and self.tg_adapter is not None and self.tg_adapter.is_ready:
                await self.tg_adapter.send_alert(self._format_tg_card(rec))

        self._log_summary(records)
        return records

    def _log_record(self, idx: int, rec: DemoEvalRecord) -> None:
        ev = rec.event
        body_preview = ev.body[:280] + ("..." if len(ev.body) > 280 else "")
        sep = "-" * 84
        self.logger.info(sep)
        self.logger.info(f"[#{idx}] SOURCE={ev.source} ({ev.author}) | DATE={_fmt_utc(ev.source_ts_ms)}")
        self.logger.info(f"  ЗАГОЛОВОК : {ev.title}")
        self.logger.info(f"  ТЕЛО      : {body_preview}")
        if rec.is_duplicate:
            self.logger.info("  ШАГ 1 DEDUP : ДУБЛИКАТ (уже встречался) -> ОТБРОШЕНО")
            return
        xr = rec.xray
        assert xr is not None
        self.logger.info(
            f"  ШАГ 2 TIER-0 (Ахо-Корасик, {rec.tier0_ms:.2f} ms):\n"
            f"     • Алиасы тикеров : {list(xr.alias_hits_desc) or 'НЕ НАЙДЕНЫ'}\n"
            f"     • Триггер-слова  : {list(xr.trigger_hits_desc) or 'НЕ НАЙДЕНЫ'}\n"
            f"     • Proximity dist : {xr.min_proximity_chars} chars (лимит <= {self.passport.prefilter.proximity_max_chars})\n"
            f"     • Стоп-отрицания : {list(xr.negation_hits_desc) or 'нет'} | Hard-фраза: {xr.hard_phrase_desc or 'нет'} | SEC 8-K: {list(ev.sec_items) or 'нет'}"
        )
        if rec.prefilter_match is None:
            self.logger.info(f"  ИТОГ TIER-0 : ОТСЕЯНО ({rec.final_reason})")
            return
        assert rec.verdict is not None
        v = rec.verdict
        self.logger.info(
            f"  ШАГ 3 TIER-1 ({v.engine}, {rec.tier1_ms:.2f} ms):\n"
            f"     • Бычьи маркеры  : {list(xr.bull_hits) or 'нет'}\n"
            f"     • Медвежьи марк. : {list(xr.bear_hits) or 'нет'} | Слухи: {list(xr.rumor_hits) or 'нет'}\n"
            f"     • Формула расчёта: {xr.formula_breakdown}"
        )
        self.logger.info(f"  ИТОГ СИГНАЛА: >>> {rec.final_decision} ({v.symbol}) <<<")
        if rec.final_decision.startswith("SIGNAL_"):
            self.logger.info(f"  ШАГ 4 ПЛАН  : {xr.trade_preview}")

    def _log_summary(self, records: Sequence[DemoEvalRecord]) -> None:
        total = len(records)
        dups = sum(1 for r in records if r.is_duplicate)
        t0_pass = sum(1 for r in records if r.prefilter_match is not None)
        signals = [r for r in records if r.final_decision.startswith("SIGNAL_")]
        avg_t0 = (sum(r.tier0_ms for r in records if not r.is_duplicate) / max(1, total - dups))
        avg_t1 = (sum(r.tier1_ms for r in records if r.verdict is not None) / max(1, t0_pass))
        self.logger.info("=" * 78)
        self.logger.info(
            f"DEMO SUMMARY | engine={self.passport.classifier.engine} | total={total} | dups={dups} | "
            f"tier0_pass={t0_pass} | SIGNALS={len(signals)} | avg_T0={avg_t0:.3f}ms | avg_T1={avg_t1:.3f}ms"
        )
        for r in signals:
            assert r.verdict is not None
            self.logger.info(
                f"  ★ {r.final_decision:<12} | {r.verdict.symbol:<10} | conf={r.verdict.confidence_ratio:.2f} | "
                f"impact={r.verdict.impact_score}/10 | {r.event.source} | {r.event.title[:80]}"
            )
        self.logger.info("=" * 78)

    @staticmethod
    def _format_tg_card(rec: DemoEvalRecord) -> str:
        ev = rec.event
        v = rec.verdict
        sym = v.symbol if v else "N/A"
        side_str = v.side if v else "N/A"
        conf_str = f"{v.confidence_ratio * 100:.0f}%" if v else "0%"
        imp_str = f"{v.impact_score}/10" if v else "0/10"
        eng = v.engine if v else "tier0"
        return (
            f"🧪 <b>[DEMO PARSER] {rec.final_decision} — {sym}</b>\n"
            f"Источник: <code>{ev.source}</code> ({ev.author}) | <code>{_fmt_utc(ev.source_ts_ms)}</code>\n"
            f"<b>Заголовок:</b> {html.escape(ev.title[:220])}\n"
            f"<b>Тело:</b> {html.escape(ev.body[:320])}\n"
            f"<b>Оценка ({eng}):</b> <code>{side_str}</code> | Conf: <b>{conf_str}</b> | Impact: <b>{imp_str}</b>\n"
            f"Причина: <code>{html.escape(rec.final_reason)}</code> | T0: <code>{rec.tier0_ms:.2f}ms</code> T1: <code>{rec.tier1_ms:.2f}ms</code>"
        )


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Демонстрация связки: Парсер новостей -> Tier-0 -> Tier-1 Оценка")
    p.add_argument(
        "--mode",
        choices=("historical", "scenarios", "sec-live"),
        default="historical",
        help="historical = живые RSS + SEC 8-K за N дней + эталонные кейсы; scenarios = только кейсы; sec-live = живой Atom",
    )
    p.add_argument("--days", type=int, default=30, help="Глубина выгрузки новостей в днях (по умолчанию 30)")
    p.add_argument("--limit", type=int, default=20, help="Максимум новостей к обработке")
    p.add_argument("--no-scenarios", action="store_true", help="В режиме historical не добавлять эталонные сценарии")
    p.add_argument("--engine", default=None, help="Переопределить Tier-1 движок (rule_lexicon|onnx_encoder|slm_logit|fast_api)")
    p.add_argument("--tg", action="store_true", help="Отправить сработавшие сигналы в Telegram (по TG_TOKEN из .env)")
    p.add_argument("--tg-all", action="store_true", help="С флагом --tg слать все новости, прошедшие Tier-0")
    return p.parse_args(argv)


async def run_demo_cli(argv: Optional[Sequence[str]] = None) -> List[DemoEvalRecord]:
    args = _parse_args(argv)
    bot_dir = Path(__file__).resolve().parent
    load_dotenv_file(ROOT_DIR / ".env")
    app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
    passport = StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)

    sec_cfg = SecEdgarConfig.from_dict(app_cfg["news_feeds"]["sec_edgar"])
    user_agent = os.environ.get(sec_cfg.user_agent_env, "NewsImpulseBot/1.0 contact@example.com")
    cik_map = {ent.sec_cik: sym for sym, ent in passport.watchlist_entities.items() if ent.sec_cik}

    fetcher = HistoricalNewsFetcher(user_agent=user_agent)
    events: List[NewsEvent] = []

    if args.mode == "scenarios":
        events.extend(fetcher.build_reference_scenarios())
    elif args.mode == "sec-live":
        events.extend(fetcher.fetch_sec_live_atom(sec_cfg, cik_map, limit=args.limit))
    else:
        if not args.no_scenarios:
            events.extend(fetcher.build_reference_scenarios())
        events.extend(fetcher.fetch_sec_edgar_submissions_8k(cik_map, days=args.days, max_per_cik=2))
        events.extend(fetcher.fetch_google_news_rss(fetcher.DEFAULT_QUERIES, days=args.days, max_per_query=3))

    events = events[: args.limit]
    tg_adapter: Optional[TelegramAdapter] = None
    if args.tg:
        tok = resolve_tg_token_from_env("PROD")
        allowed = [int(u) for u in app_cfg["telegram"]["allowed_users"]]
        tg_adapter = TelegramAdapter(token=tok, chat_ids=allowed)
        if not tg_adapter.is_ready or not allowed:
            UnifiedLogger("DemoNewsParser").warning(
                "[TG] Для отправки в Telegram укажите реальный TG_TOKEN в .env и свой user_id в app.json['telegram']['allowed_users']."
            )

    runner = NewsPipelineDemoRunner(
        passport=passport,
        app_cfg=app_cfg,
        engine_override=args.engine,
        tg_adapter=tg_adapter,
        log_file=bot_dir / "logs" / "demo_parser.log",
    )
    try:
        return await runner.evaluate_events(events, send_tg=bool(args.tg), tg_include_all_tier0=bool(args.tg_all))
    finally:
        if tg_adapter is not None:
            await tg_adapter.aclose()


def main() -> None:
    asyncio.run(run_demo_cli())


if __name__ == "__main__":
    main()
