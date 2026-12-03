# Path: tests/test_v4_3_monday_forensics.py
# Role: Регрессионные тесты v4.3 по боевым находкам понедельника (pure fast_api 120b, full body logs, TreeNews Blogs/Twitter dedup, ATR NFT, floating PeakEq + MFE/MAE)

from __future__ import annotations

import asyncio
import csv
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from NewsBot.ANALYTICS.live_analytics import LiveAnalyticsManager
from NewsBot.CLASSIFIER.fast_api_classifier import FastApiLlmClassifier
from NewsBot.CORE.config_loader import (
    BreakevenConfig,
    EarlyNoFollowConfig,
    ExitManagementConfig,
    ImpulseExhaustionConfig,
    StrictConfigLoader,
    TrailingConfig,
)
from NewsBot.CORE.models import BookTickerTick, ClassificationVerdict, NewsEvent, OpenPosition, OrderPlan
from NewsBot.CORE.orchestrator import NewsTradingOrchestrator, _fmt_headline_body
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore
from NewsBot.INGESTION.deduplicator import EventDeduplicator
from NewsBot.INGESTION.tree_news_feed import TreeNewsWsFeed
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.MICROSTRUCTURE.precomputed_orders import PrecomputedOrderCache
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper
from NewsBot.TG.log_export_service import LogExportService
from NewsBot.TG.router import NewsTelegramRouter
from NewsPaper.CORE.paper_broker import PaperExecutionBroker

ROOT = Path(__file__).resolve().parent.parent


class _ErrorClassifier:
    engine_name = "fast_api"

    async def start_warmup(self) -> None:
        return None

    async def aclose(self) -> None:
        return None

    async def classify(self, match, symbol: str) -> ClassificationVerdict:
        raise RuntimeError("Groq HTTP 503 temporary overload")


class TestV43MondayForensics(unittest.TestCase):
    def _load_prod_ai_passport(self):
        app_cfg = StrictConfigLoader.read_json(ROOT / "NewsPaper" / "CFG" / "app.json")
        slot_cfg = app_cfg["active_strategies"]["news_impulse_paper"]
        return StrictConfigLoader.load_strategy_passport(
            ROOT / "NewsBot" / "CFG" / "strategies" / "impulse_prod_ai_v1.json",
            slot_cfg=slot_cfg,
            slot_id="news_impulse_paper",
        )

    def test_fast_api_120b_payload_tokens_full_body_and_calibrated_prompt(self) -> None:
        passport = self._load_prod_ai_passport()
        self.assertEqual(passport.classifier.engine, "fast_api")
        self.assertEqual(passport.classifier.fast_api_model, "openai/gpt-oss-120b")
        self.assertGreaterEqual(passport.classifier.fast_api_timeout_sec, 4.0)
        self.assertEqual(passport.capital.risk_parity_risk_per_trade_usd, 20.0)
        self.assertEqual(passport.capital.risk_parity_min_notional_usd, 100.0)
        self.assertEqual(passport.capital.risk_parity_max_notional_usd, 700.0)

        captured = {}

        def _fake_transport(_url, _headers, payload, _timeout):
            captured["payload"] = payload
            return {
                "choices": [
                    {
                        "message": {
                            "content": '```json\n{"side":"NEUTRAL","confidence_ratio":0.0,"impact_score":3,"is_rumor":false,"is_price_recap":false,"entity_match":true,"reason":"routine_pr_compliance"}\n```'
                        }
                    }
                ]
            }

        clf = FastApiLlmClassifier(passport.classifier, api_key="gsk_test", transport=_fake_transport, now_ms_fn=lambda: 20_000)
        long_body = "Nvidia creates chief compliance officer role reporting to CEO and board. " + ("detail " * 140)
        ev = NewsEvent(
            event_id="nvda_pr_1",
            source="tg_walterbloomberg",
            author="@walterbloomberg",
            title="$NVDA - NVIDIA EXPANDS NATIONAL SECURITY AND EXPORT-CONTROL MEASURES",
            body=long_body,
            url=None,
            source_ts_ms=19_000,
            recv_ts_ms=19_500,
        )
        prefilter = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter)
        match = prefilter.evaluate(ev)
        self.assertIsNotNone(match)
        assert match is not None

        verdict = asyncio.run(clf.classify(match, "NVDAUSDT"))
        self.assertEqual(verdict.side, "NEUTRAL")
        self.assertEqual(verdict.impact_score, 3)

        p = captured["payload"]
        self.assertEqual(p["model"], "openai/gpt-oss-120b")
        self.assertEqual(p["max_completion_tokens"], 768)
        self.assertEqual(p["reasoning_effort"], "low")
        sys_prompt = p["messages"][0]["content"]
        self.assertIn("under $500M", sys_prompt)
        self.assertIn("Chief Compliance Officer", sys_prompt)
        self.assertIn("NEVER trade a trailing secondary clause", sys_prompt)
        user_msg = p["messages"][1]["content"]
        self.assertGreater(len(user_msg), 900)
        self.assertLessEqual(len(user_msg), 1600)

        # Проверяем, что Synoptic и Telegram сохраняют полное тело (>1000 символов) для логов, не режа на 600
        from NewsBot.INGESTION.synoptic_feed import SynopticWsFeed
        from NewsBot.INGESTION.telegram_stream_feed import TelegramStreamFeed

        long_txt = "HEADLINE: TEST FULL BODY\n" + ("word " * 300)
        syn_ev = SynopticWsFeed.parse_payload({"id": "s1", "text": long_txt.replace("\n", "<br>")}, recv_ts_ms=20_000)
        tg_ev = TelegramStreamFeed.parse_message_text(1, "walterbloomberg", long_txt, msg_ts_ms=19_500, recv_ts_ms=20_000)
        self.assertIsNotNone(syn_ev)
        self.assertIsNotNone(tg_ev)
        assert syn_ev is not None and tg_ev is not None
        self.assertGreater(len(syn_ev.body), 1200)
        self.assertGreater(len(tg_ev.body), 1200)

    def test_orchestrator_pure_fast_api_handles_llm_error_and_logs_full_body(self) -> None:
        passport = self._load_prod_ai_passport()
        long_tail = "Strategy purchased 1,195 BTC at avg $59,842, bringing total holdings to 852,500 BTC " + ("X" * 500)
        ev = NewsEvent(
            event_id="full_body_1",
            source="tg_walterbloomberg",
            author="@walterbloomberg",
            title="$MSTR - STRATEGY BUYS 1,195 BITCOIN FOR $71.5 MILLION",
            body=f"$MSTR - STRATEGY BUYS 1,195 BITCOIN FOR $71.5 MILLION {long_tail}",
            url=None,
            source_ts_ms=99_000,
            recv_ts_ms=99_500,
        )
        formatted = _fmt_headline_body(ev)
        self.assertIn("body=", formatted)
        self.assertIn("X" * 100, formatted)
        self.assertGreater(len(formatted), 600)

        with tempfile.TemporaryDirectory() as td:
            specs = SpecManager.from_cache_file(ROOT / "NewsBot" / "CACHE" / "specifications.json", auto_refresh=False)
            store = NewsRuntimeStateStore(Path(td) / "rt")
            exit_mgr = ImpulseExitManager(passport.exit_management)
            broker = PaperExecutionBroker(1000.0, 0.0005, 0.0003, "t_err", exit_mgr, store)
            ms = RollingMarketState(120.0)
            gate = MicrostructureGate(passport.microstructure_gate, ms, now_ms_fn=lambda: 100_000)
            oc = PrecomputedOrderCache(passport.capital, passport.entry_execution, passport.exit_management, specs)
            pf = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter)
            orch = NewsTradingOrchestrator(passport, pf, _ErrorClassifier(), ms, gate, oc, broker, now_ms_fn=lambda: 100_000)
            outcome = asyncio.run(orch.process_news_event(ev))
            self.assertEqual(outcome.status, "DROPPED_CLASSIFIER_ERR")
            self.assertIn("RuntimeError", outcome.reason)

    def test_tree_news_ignores_blogs_and_extracts_twitter_title_without_dedup_collision(self) -> None:
        blog_payload = {
            "_id": "1796033767440U",
            "source": "Blogs",
            "title": "UNCHAINED: World Liberty's WLFI Sets a Fresh All-Time Low Near $0.013 as USD1 Recovers From Its Depeg",
            "body": "",
            "time": 1796033767440,
        }
        self.assertIsNone(TreeNewsWsFeed.parse_payload(blog_payload, recv_ts_ms=1796033772556, ignore_sources=("blogs",)))

        tw1 = {
            "_id": "tw1",
            "title": "Wu Blockchain (@WuBlockchain)",
            "body": "WuBlockchain Weekly Outlook: U.S. payrolls could shift December Fed rate bets.",
            "time": 1796000000000,
        }
        tw2 = {
            "_id": "tw2",
            "title": "Wu Blockchain (@WuBlockchain)",
            "body": "BREAKING: NVIDIA announces $50B sovereign AI chip order with immediate delivery.",
            "time": 1796000600000,
        }
        ev1 = TreeNewsWsFeed.parse_payload(tw1, recv_ts_ms=1796000000120, ignore_sources=("blogs",))
        ev2 = TreeNewsWsFeed.parse_payload(tw2, recv_ts_ms=1796000600120, ignore_sources=("blogs",))
        self.assertIsNotNone(ev1)
        self.assertIsNotNone(ev2)
        assert ev1 is not None and ev2 is not None
        self.assertEqual(ev1.author, "Wu Blockchain (@WuBlockchain)")
        self.assertTrue(ev1.title.startswith("WuBlockchain Weekly Outlook"))
        self.assertTrue(ev2.title.startswith("BREAKING: NVIDIA announces"))

        dedup = EventDeduplicator(ring_size=500, ttl_sec=3600.0, now_fn=lambda: 1000.0)
        self.assertFalse(dedup.is_duplicate(ev1))
        self.assertFalse(dedup.is_duplicate(ev2))

    def test_cross_feed_dedup_catches_late_reprints_but_allows_opposite_action(self) -> None:
        dedup = EventDeduplicator(ring_size=500, ttl_sec=3600.0, now_fn=lambda: 1000.0)
        ev_wg = NewsEvent(
            event_id="tg:wg1",
            source="tg_watcherguru",
            author="@watcherguru",
            title="JUST IN: Michael Saylor's 'Strategy' buys 1,195 Bitcoin worth $71 million.",
            body="",
            url=None,
            source_ts_ms=1_000,
            recv_ts_ms=2_000,
        )
        ev_wb = NewsEvent(
            event_id="tg:wb1",
            source="tg_walterbloomberg",
            author="@walterbloomberg",
            title="$MSTR - STRATEGY BUYS 1,195 BITCOIN FOR $71.5 MILLION",
            body="$MSTR - STRATEGY BUYS 1,195 BITCOIN FOR $71.5 MILLION Strategy purchased 1,195 BTC.",
            url=None,
            source_ts_ms=260_000,
            recv_ts_ms=270_000,
        )
        ev_tb = TreeNewsWsFeed.parse_payload(
            {
                "_id": "tb1",
                "title": "The Block (@TheBlockCo)",
                "body": "THE BLOCK: Michael Saylor's Strategy $MSTR bought another 1,195 BTC for $71.5 million at an average price of $59,842 per bitcoin last week.",
                "time": 330_000,
            },
            recv_ts_ms=330_120,
            ignore_sources=("blogs",),
        )
        ev_opp = NewsEvent(
            event_id="tg:opp1",
            source="tg_walterbloomberg",
            author="@walterbloomberg",
            title="BREAKING: Michael Saylor's Strategy SELLS 1,195 Bitcoin worth $71 million.",
            body="",
            url=None,
            source_ts_ms=400_000,
            recv_ts_ms=400_500,
        )
        self.assertIsNotNone(ev_tb)
        assert ev_tb is not None
        self.assertFalse(dedup.is_duplicate(ev_wg))
        self.assertTrue(dedup.is_duplicate(ev_wb))
        self.assertTrue(dedup.is_duplicate(ev_tb))
        self.assertFalse(dedup.is_duplicate(ev_opp))

    def test_atr_adaptive_no_follow_mid_hold_cut_and_mfe_mae(self) -> None:
        exit_cfg = ExitManagementConfig(
            take_profit_ratio=None,
            breakeven=BreakevenConfig(True, 2.0, 0.03, 0.0025),
            early_no_follow_through=EarlyNoFollowConfig(
                enabled=True,
                check_after_sec=90.0,
                min_favorable_move_ratio=0.003,
                min_favorable_atr_multiplier=0.35,
                mid_hold_check_sec=300.0,
                mid_hold_min_profit_ratio=0.002,
            ),
            impulse_exhaustion=ImpulseExhaustionConfig(False, 90.0, 0.01, False, 15.0, 0.25, 0.01, 0.004),
            trailing=TrailingConfig(True, 2.0, 0.03, 2.5, 0.04),
            max_hold_sec=900.0,
        )
        mgr = ImpulseExitManager(exit_cfg)
        # 1. WLFI (2.14% ATR): 0.35 * 2.14% = 0.75% required at 90s; +0.30% noise must NOT bypass NO_FOLLOW_THROUGH
        pos = OpenPosition(
            symbol="WLFIUSDT",
            side="LONG",
            qty=10000.0,
            entry_price=0.014000,
            entry_ts_ms=1_000_000,
            stop_loss=0.013400,
            take_profit=None,
            peak_price=0.014000,
            trailing_active=False,
            max_hold_deadline_ms=1_900_000,
            entry_fee_usd=0.07,
            peak_ts_ms=1_000_000,
            entry_atr=0.000300,
            worst_price=0.014000,
        )
        pos, r1 = mgr.evaluate(pos, 0.014045, 1_020_000)  # +0.32% noise wiggle
        self.assertIsNone(r1)
        pos, r2 = mgr.evaluate(pos, 0.013900, 1_091_000)  # 91s -> ATR-adaptive NFT cuts!
        self.assertEqual(r2, "NO_FOLLOW_THROUGH")
        self.assertAlmostEqual(pos.worst_price or 0.0, 0.013900, places=6)

        # 2. Mid-hold stale loser: spikes +1.0% at 30s (passes 90s), bleeds to -0.5% at 300s -> cut at 5 min!
        pos2 = OpenPosition(
            symbol="NVDAUSDT",
            side="LONG",
            qty=5.0,
            entry_price=100.0,
            entry_ts_ms=1_000_000,
            stop_loss=98.0,
            take_profit=None,
            peak_price=100.0,
            trailing_active=False,
            max_hold_deadline_ms=1_900_000,
            entry_fee_usd=0.25,
            peak_ts_ms=1_000_000,
            entry_atr=0.6,
            worst_price=100.0,
        )
        pos2, _ = mgr.evaluate(pos2, 101.0, 1_030_000)  # +1.0% peak
        pos2, r90 = mgr.evaluate(pos2, 100.2, 1_095_000)  # passes 90s
        self.assertIsNone(r90)
        pos2, r300 = mgr.evaluate(pos2, 99.5, 1_305_000)  # underwater at 305s -> cut!
        self.assertEqual(r300, "NO_FOLLOW_THROUGH")
        self.assertAlmostEqual(pos2.peak_price, 101.0, places=4)
        self.assertAlmostEqual(pos2.worst_price or 0.0, 99.5, places=4)

    def test_floating_peak_equity_tracked_in_game_loop_and_shown_in_tg_analytics(self) -> None:
        passport = self._load_prod_ai_passport()
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            analytics = LiveAnalyticsManager("slot_fp", "PAPER", 1000.0, td_p / "an", symbols=["NVDAUSDT"])
            store = NewsRuntimeStateStore(td_p / "rt")
            exit_mgr = ImpulseExitManager(passport.exit_management)
            broker = PaperExecutionBroker(1000.0, 0.0005, 0.0, "slot_fp", exit_mgr, store, analytics=analytics)

            broker.on_book_ticker(BookTickerTick("NVDAUSDT", 100.0, 100.0, 100.0, 100.0, 1_000_000))
            plan = OrderPlan(
                symbol="NVDAUSDT",
                side="LONG",
                order_type="MARKET",
                qty=5.0,
                qty_str="5",
                entry_ref_price=100.0,
                limit_price=None,
                limit_price_str=None,
                stop_loss=95.0,
                take_profit=None,
                signal_ts_ms=1_000_000,
                max_hold_sec=900.0,
                source_event_id="ev1",
                source_feed="synoptic",
                hot_path_latency_ms=120.0,
                entry_atr=3.0,
                source_title="NVDA breaking catalyst",
            )
            self.assertTrue(asyncio.run(broker.submit_entry_order(plan)))

            # Simulate floating spike to $102.5 (+$12.50 unrealized -> floating equity ~$1,012.25, below 1.2xATR=3.6% BE)
            broker.on_book_ticker(BookTickerTick("NVDAUSDT", 102.5, 100.0, 102.5, 100.0, 1_010_000))
            changed = analytics.update_live_equity(broker.get_equity_usd())
            self.assertTrue(changed)
            self.assertAlmostEqual(analytics.state["peak_equity_usd"], 1012.25, places=2)
            broker.check_virtual_triggers(now_ms=1_010_000)

            # Price pulls back to $99 and closes -> PeakEq MUST preserve floating $1,012.25!
            broker.on_book_ticker(BookTickerTick("NVDAUSDT", 99.0, 100.0, 99.0, 100.0, 1_020_000))
            analytics.update_live_equity(broker.get_equity_usd())
            broker.check_virtual_triggers(now_ms=1_020_000)
            self.assertTrue(broker.submit_close_market("NVDAUSDT", reason="MANUAL_CLOSE"))

            self.assertAlmostEqual(analytics.state["peak_equity_usd"], 1012.25, places=2)
            self.assertGreater(analytics.state["max_drawdown_usd"], 17.0)

            # Verify CSV ledger contains mfe_pct & mae_pct (20 columns)
            with analytics.ledger_path.open("r", encoding="utf-8", newline="") as fh:
                rows = list(csv.reader(fh))
            self.assertEqual(len(rows[0]), 20)
            self.assertIn("mfe_pct", rows[0])
            self.assertIn("mae_pct", rows[0])
            mfe_idx = rows[0].index("mfe_pct")
            mae_idx = rows[0].index("mae_pct")
            self.assertEqual(rows[1][mfe_idx], "+2.50")
            self.assertEqual(rows[1][mae_idx], "-1.00")

            # Verify summary txt & Telegram Analytics display PeakEq
            summary_txt = analytics.report_path.read_text(encoding="utf-8")
            self.assertIn("PeakEq: $1,012.25", summary_txt)

            fake_slot = SimpleNamespace(
                slot_id="slot_fp",
                passport=passport,
                broker=broker,
                analytics=analytics,
                orchestrator=SimpleNamespace(stats={"events_seen": 1, "tier0_passed": 1, "tier1_signals": 1, "gate_blocked": 0, "orders_filled": 1}, classifier=SimpleNamespace()),
            )
            fake_rt = SimpleNamespace(mode="PAPER", is_paused=False, slots=[fake_slot], market_hub=None, feed_hub=None, armor=None)
            router = NewsTelegramRouter(fake_rt, LogExportService(td_p, td_p))
            tg_analytics = router.format_primary_analytics_text()
            tg_status = router.format_status_text()
            self.assertIn("PeakEq: <code>$1,012.25</code>", tg_analytics)
            self.assertIn("Peak: <code>$1,012.25</code>", tg_status)


if __name__ == "__main__":
    unittest.main()
