# Path: tests/test_v5_0_overhaul.py
# Role: Регрессионные тесты v5.0 по всем доказанным находкам forensic-аудита (all.log 03-15 декабря)

from __future__ import annotations

import asyncio
import dataclasses
import datetime
import json
import tempfile
import unittest
from pathlib import Path

from NewsBot.CLASSIFIER.fast_api_classifier import FastApiLlmClassifier
from NewsBot.CLASSIFIER.local_nlp_scorer import LocalFinancialNlpScorer
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import BookTickerTick, ClassificationVerdict, NewsEvent, OpenPosition
from NewsBot.CORE.orchestrator import NewsTradingOrchestrator
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore
from NewsBot.INGESTION.deduplicator import EventDeduplicator
from NewsBot.INGESTION.sec_edgar_feed import SecEdgarConfig, SecEdgarFeed
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.MICROSTRUCTURE.precomputed_orders import PrecomputedOrderCache
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper
from NewsBot.PREFILTER.news_memory_store import NewsMemoryStore, distill_essence_note
from NewsPaper.CORE.paper_broker import PaperExecutionBroker

ROOT = Path(__file__).resolve().parent.parent


class TestV50Overhaul(unittest.TestCase):
    def _load_paper_passport(self):
        app_cfg = StrictConfigLoader.read_json(ROOT / "NewsPaper" / "CFG" / "app.json")
        slot_cfg = app_cfg["active_strategies"]["news_impulse_paper"]
        return StrictConfigLoader.load_strategy_passport(
            ROOT / "NewsBot" / "CFG" / "strategies" / slot_cfg["passport"],
            slot_cfg=slot_cfg,
            slot_id="news_impulse_paper",
        )

    def test_nyt_reprint_blocked_after_executed_trade_and_clean_essence(self) -> None:
        t0 = 1_796_258_211_000  # 2026-12-04 00:36:51 UTC (Trade #1)
        t_nyt = t0 + int(17.2 * 3_600_000)

        h1 = "JUST IN: US government recently revoked Nvidia $NVDA CEO Jensen Huang's security clearance."
        h2 = "Nvidia's CEO Huang's security clearance was revoked after he resigned - NYT $NVDA|FJ"
        self.assertEqual(
            EventDeduplicator.strip_publisher_suffix(h2),
            "Nvidia's CEO Huang's security clearance was revoked after he resigned",
        )

        note1 = distill_essence_note(h1, summary_hint="US revokes Nvidia CEO security clearance")
        self.assertIn("clearance", note1)
        self.assertNotIn("securi", note1.replace("security", ""))

        passport = self._load_paper_passport()
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            clock = [t_nyt]
            mem = NewsMemoryStore(cache_file=td_p / "mem.json", retention_hours=72.0, now_ms_fn=lambda: clock[0])
            ev1 = NewsEvent("ev1", "tg_watcherguru", "@watcherguru", h1, h1, None, t0, t0 + 100)
            mem.record_event(
                ev1, "NVDAUSDT", ("NVDAUSDT",), "EXECUTED",
                side="SHORT", impact_score=9, summary_hint="US revokes Nvidia CEO security clearance", now_ms=t0,
            )

            ev2 = NewsEvent("ev2", "tg_financialjuice", "@financialjuice", h2, "", None, t_nyt - 1000, t_nyt)
            is_exec_dup, _, _ = mem.find_executed_followup(ev2, "NVDAUSDT", now_ms=t_nyt)
            self.assertTrue(is_exec_dup)

            # Принципиально новая эскалация (DOJ subpoena / Q4 earnings) НЕ блокируется!
            ev_new = NewsEvent(
                "ev3", "tg_walterbloomberg", "@wb",
                "$NVDA - US DOJ ISSUES FORMAL SUBPOENA TO NVIDIA AND CEO JENSEN HUANG",
                "", None, t_nyt - 1000, t_nyt,
            )
            self.assertFalse(mem.find_executed_followup(ev_new, "NVDAUSDT", now_ms=t_nyt)[0])

            # Оркестратор сбрасывает L322 до вызова LLM (0 токенов!)
            calls = []
            clf = FastApiLlmClassifier(passport.classifier, api_key="k", transport=lambda *a: calls.append(a) or {}, now_ms_fn=lambda: clock[0])
            specs = SpecManager.from_cache_file(ROOT / "NewsBot" / "CACHE" / "specifications.json", auto_refresh=False)
            store = NewsRuntimeStateStore(td_p / "rt")
            exit_mgr = ImpulseExitManager(passport.exit_management, equity_symbols=passport.microstructure_gate.equity_symbols)
            broker = PaperExecutionBroker(1000.0, 0.0005, 0.0003, "s", exit_mgr, store)
            ms = RollingMarketState(120.0)
            gate = MicrostructureGate(passport.microstructure_gate, ms, now_ms_fn=lambda: clock[0])
            oc = PrecomputedOrderCache(passport.capital, passport.entry_execution, passport.exit_management, specs)
            pf = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter)
            orch = NewsTradingOrchestrator(passport, pf, clf, ms, gate, oc, broker, news_memory=mem, now_ms_fn=lambda: clock[0])

            out = asyncio.run(orch.process_news_event(ev2))
            self.assertEqual(out.status, "DROPPED_MEMORY_DUP")
            self.assertIn("EXECUTED_STORY_FOLLOWUP", out.reason)
            self.assertEqual(len(calls), 0)

            # Даже если L120 был сброшен ночным DROP_OFFHOURS, find_executed_followup блокирует L322 (- NYT) на 0 токенах!
            mem_off = NewsMemoryStore(cache_file=None, retention_hours=72.0, now_ms_fn=lambda: clock[0])
            mem_off.record_event(
                ev1, "NVDAUSDT", ("NVDAUSDT",), "DROP_OFFHOURS",
                side="SHORT", impact_score=9, summary_hint="EQUITY_OFFHOURS", now_ms=t0,
            )
            dup_off, _, sim_off = mem_off.find_executed_followup(ev2, "NVDAUSDT", now_ms=t_nyt)
            self.assertTrue(dup_off)
            self.assertGreaterEqual(sim_off, 80.0)

    def test_editorial_why_allows_axios_body_but_blocks_title(self) -> None:
        passport = self._load_paper_passport()
        nlp = LocalFinancialNlpScorer(passport.classifier.editorial_terms, (), ())
        is_ed_coin, _ = nlp.detect_editorial(
            "HPC Defends Perpetual Futures Against CME's Legal Challenge",
            "Why it matters: CME asked the CFTC to restrict perpetual contracts affecting US exchanges.",
        )
        self.assertFalse(is_ed_coin)
        is_ed_axios, _ = nlp.detect_editorial(
            "AXIOS: SENATE PANEL AUTHORIZES LUTNICK SUBPOENA IF HE SKIPS HEARING",
            "Why it matters: lawmakers are demanding answers in the Nvidia probe.",
        )
        self.assertFalse(is_ed_axios)
        self.assertTrue(nlp.detect_editorial("Why Coinbase stock fell today", "Analysts say...")[0])

    def test_watchlist_blocks_trump_politics_and_catches_missed_catalysts(self) -> None:
        passport = self._load_paper_passport()
        mapper = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter)

        # Политический спам по Трампу отсекается на Tier-0
        for spam_title in (
            "APNEWS: VIETNAM FAST-TRACKS $920M TRUMP TOWER IN HANOI AS US TARIFF TALKS CONTINUE",
            "White House touts $700 million in savings from EU methane delay|FJ",
            "cnbc: Canadian car trips to U.S. in 2026 remain far below pre-Trump period",
        ):
            m_spam = mapper.evaluate(NewsEvent("sp", "synoptic", "S", spam_title, spam_title, None, 1000, 1100))
            self.assertIsNone(m_spam, msg=f"Political spam must drop at Tier-0: {spam_title}")

        # Упущенные катализаторы по TSLA / MSTR / COIN / WLFI / BTC / ETH / SOL проходят Tier-0!
        must_match = [
            ("TSLAUSDT", "Tesla Ends SpaceX Merger Talks After Failing to Agree on Valuation"),
            ("WLFIUSDT", "SCOOP: Democrats Call for World Liberty Probe, Seek Delay in OCC Bank Charter Approval"),
            ("MSTRUSDT", "TD Cowen cut Strategy $MSTR price target to $180 from $260"),
            ("COINUSDT", "HPC Defends Perpetual Futures Against CFTC Legal Challenge Impacting Coinbase"),
            ("BTCUSDT", "Federal Reserve announces surprise 25 bps rate hike amid inflation"),
            ("ETHUSDT", "SEC approves Spot Ethereum ETF options trading on NYSE"),
            ("SOLUSDT", "Solana mainnet suffers unexpected block production halt for 45 minutes"),
        ]
        for exp_sym, txt in must_match:
            m = mapper.evaluate(NewsEvent("ok", "tree_news", "T", txt, txt, None, 1000, 1100))
            self.assertIsNotNone(m, msg=f"Missed catalyst should match Tier-0: {txt}")
            assert m is not None
            self.assertIn(exp_sym, m.matched_symbols)

    def test_equity_offhours_guard_and_equity_breakeven_override(self) -> None:
        passport = self._load_paper_passport()
        t_night = int(datetime.datetime(2026, 12, 4, 0, 36, 51, tzinfo=datetime.timezone.utc).timestamp() * 1000)
        t_day = int(datetime.datetime(2026, 12, 8, 16, 7, 18, tzinfo=datetime.timezone.utc).timestamp() * 1000)

        ms = RollingMarketState(120.0)
        gate = MicrostructureGate(passport.microstructure_gate, ms)
        ev = NewsEvent("e", "tree_news", "T", "Nvidia CEO headline", "", None, t_night, t_night + 10)
        # Ночью (00:36 UTC) imp=9 пресса на NVDA -> BLOCK (нужен SEC 8-K или imp=10); BTC ночью imp=8 -> PASS
        self.assertFalse(gate.check_equity_offhours("NVDAUSDT", ev, impact_score=9, now_ms=t_night)[0])
        self.assertTrue(gate.check_equity_offhours("NVDAUSDT", ev, impact_score=10, now_ms=t_night)[0])
        ev_8k = dataclasses.replace(ev, source="sec_edgar", sec_form_type="8-K")
        self.assertTrue(gate.check_equity_offhours("NVDAUSDT", ev_8k, impact_score=8, now_ms=t_night)[0])
        self.assertTrue(gate.check_equity_offhours("BTCUSDT", ev, impact_score=8, now_ms=t_night)[0])
        # Днём (16:07 UTC) imp=8 на NVDA -> PASS
        self.assertTrue(gate.check_equity_offhours("NVDAUSDT", ev, impact_score=8, now_ms=t_day)[0])

        # Equity breakeven (+0.55%) срабатывает при +0.62% (Trade #3 case), а crypto ждет +1.0%
        exit_mgr = ImpulseExitManager(passport.exit_management, equity_symbols=passport.microstructure_gate.equity_symbols)
        pos_nvda = OpenPosition(
            "NVDAUSDT", "SHORT", 5.0, 129.76, t_day, 132.0, None, 129.76, False, t_day + 2_700_000, 0.32,
            entry_atr=0.50, worst_price=129.76, peak_ts_ms=t_day,
        )
        pos_btc_base = dataclasses.replace(pos_nvda, symbol="BTCUSDT", breakeven_locked=False, stop_loss=132.0, peak_price=129.76, worst_price=129.76)
        pos_nvda, _ = exit_mgr.evaluate(pos_nvda, 128.95, t_day + 60_000)  # +0.624% favorable
        self.assertTrue(pos_nvda.breakeven_locked)
        pos_btc, _ = exit_mgr.evaluate(pos_btc_base, 128.95, t_day + 60_000)
        self.assertFalse(pos_btc.breakeven_locked)

    def test_sec_edgar_resilient_html_guard_and_submissions_json(self) -> None:
        cfg = SecEdgarConfig(True, False, "", "SEC_API_KEY", "", "SEC_EDGAR_USER_AGENT", 10.0, 15.0)
        feed = SecEdgarFeed(cfg, cik_to_symbol={"0001318605": "TSLAUSDT"})
        # Пустой или HTML rate-limit ответ больше не роняет ParseError
        self.assertEqual(feed.parse_atom_xml(""), [])
        self.assertEqual(feed.parse_atom_xml("<html><body>Request Rate Threshold Exceeded</body></html>"), [])

        # JSON data.sec.gov корректно разбирает TSLA 8-K Item 8.01 + текст документа без iXBRL мусора
        sample_sub = {
            "name": "Tesla, Inc.",
            "filings": {
                "recent": {
                    "form": ["4", "8-K"],
                    "accessionNumber": ["0001-26-1", "0001628280-26-077532"],
                    "acceptanceDateTime": ["2026-12-07T18:00:00.000Z", "2026-12-07T11:45:20.000Z"],
                    "filingDate": ["2026-12-07", "2026-12-07"],
                    "items": [[], ["8.01"]],
                    "primaryDocument": ["doc4.xml", "tsla-20261207.htm"],
                    "primaryDocDescription": ["4", "8-K"],
                }
            },
        }
        evs = feed.parse_submissions_json("TSLAUSDT", "0001318605", sample_sub)
        self.assertEqual(len(evs), 1)
        self.assertEqual(evs[0].sec_form_type, "8-K")
        self.assertEqual(evs[0].sec_items, ("8.01",))
        self.assertIn("tsla-20261207.htm", evs[0].url or "")

        raw_html = "<ix:header>HIDDEN</ix:header><p>UNITED STATES</p><p>Item 8.01&#160;Other Events. Tesla terminated SpaceX talks.</p>"
        excerpt = feed.extract_filing_excerpt(raw_html)
        self.assertTrue(excerpt.startswith("Item 8.01"))
        self.assertIn("Tesla terminated SpaceX talks", excerpt)
        self.assertNotIn("HIDDEN", excerpt)

    def test_llm_prompt_v5_contains_calibrated_rules(self) -> None:
        passport = self._load_paper_passport()
        captured = {}
        clf = FastApiLlmClassifier(
            passport.classifier,
            api_key="k",
            transport=lambda _u, _h, p, _t: captured.update(p) or {"choices": [{"message": {"content": '{"side":"NEUTRAL","confidence_ratio":0.0,"impact_score":2,"is_rumor":false,"is_price_recap":false,"entity_match":true,"is_novel_catalyst":true,"reason":"ok"}'}}]},
        )
        ev = NewsEvent("x", "tree_news", "T", "Tesla Ends SpaceX Merger Talks", "", None, 1000, 1010)
        asyncio.run(clf.classify(EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter).evaluate(ev), "TSLAUSDT"))  # type: ignore[arg-type]
        sys_p = captured["messages"][0]["content"]
        self.assertIn("Tesla-SpaceX", sys_p)
        self.assertIn("RUMOR VS SCOOP", sys_p)
        self.assertIn("POLITICAL INQUIRY CHATTER", sys_p)
        self.assertIn("EVALUATE ONLY NEW TITLE + BODY", sys_p)
        self.assertIn("NewTitle:", captured["messages"][1]["content"])


if __name__ == "__main__":
    unittest.main()
