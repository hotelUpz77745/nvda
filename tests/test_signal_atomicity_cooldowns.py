# Path: tests/test_signal_atomicity_cooldowns.py
# Role: Юнит-тесты WLFIUSDT vs TRUMPUSDT, барьеров recap/entity, RapidFuzz фикса и 6-слойных Pre-LLM кулдаунов

from __future__ import annotations

import asyncio
import dataclasses
import json
import tempfile
import unittest
from pathlib import Path

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CLASSIFIER.fast_api_classifier import FastApiLlmClassifier
from NewsBot.CLASSIFIER.local_nlp_scorer import LocalFinancialNlpScorer
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import BookTickerTick, ClassificationVerdict, NewsEvent, PrefilterMatch
from NewsBot.CORE.orchestrator import NewsTradingOrchestrator
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.MICROSTRUCTURE.precomputed_orders import PrecomputedOrderCache
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper
from NewsPaper.CORE.paper_broker import PaperExecutionBroker

ROOT_DIR = Path(__file__).resolve().parent.parent


class _MockLlmCounter(BaseNewsClassifier):
    engine_name = "fast_api"

    def __init__(self, verdict_fn):
        self.verdict_fn = verdict_fn
        self.calls = 0

    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        self.calls += 1
        return self.verdict_fn(match, symbol)


class TestSignalAtomicityAndCooldowns(unittest.TestCase):
    def test_wlfi_isolated_from_trump_by_exclude_terms(self) -> None:
        bot_dir = ROOT_DIR / "NewsBot"
        app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
        passport = StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)
        self.assertIn("WLFIUSDT", passport.symbols)

        mapper = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter)
        ev = NewsEvent(
            "wlfi1", "tree_news", "Tree",
            "Trump-backed World Liberty Financial WLFI token hit by USD1 depeg and hack alert",
            "", None, 1_764_000_000_000, 1_764_000_000_050,
        )
        m = mapper.evaluate(ev)
        self.assertIsNotNone(m)
        assert m is not None
        self.assertEqual(m.matched_symbols, ("WLFIUSDT",))
        self.assertNotIn("TRUMPUSDT", m.matched_symbols)

    def test_rapidfuzz_fix_and_price_recap_and_llm_barriers(self) -> None:
        nlp = LocalFinancialNlpScorer(
            editorial_terms=("opinion:",),
            bullish_phrases=("sec drops lawsuit",),
            bearish_phrases=("crypto probe", "export ban"),
            fuzzy_threshold_ratio=0.88,
        )
        # 1. Баг 'crypto project' vs 'crypto probe' больше не срабатывает!
        f_side, f_score, f_phrase = nlp.match_fuzzy_catalyst("Trump crypto project announces new board advisors")
        self.assertIsNone(f_side)
        self.assertIsNone(f_phrase)

        # 2. Past-tense price recap detector ловит 'plunged >50% overnight' и 'extends losses'
        is_recap, _ = nlp.detect_price_recap("WLFI token plunged 52% overnight amid liquidity crunch")
        self.assertTrue(is_recap)
        is_recap2, _ = nlp.detect_price_recap("Bitcoin extends losses after weak Asian session")
        self.assertTrue(is_recap2)
        is_fresh, _ = nlp.detect_price_recap("SEC approves Spot Bitcoin ETF immediately")
        self.assertFalse(is_fresh)

        # 3. Программные барьеры FastApiLlmClassifier принудительно сбрасывают SHORT в NEUTRAL
        bot_dir = ROOT_DIR / "NewsBot"
        app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
        passport = StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)

        def _transport_recap(_url, _h, _p, _t):
            return {
                "choices": [{"message": {"content": json.dumps({
                    "side": "SHORT", "confidence_ratio": 0.90, "impact_score": 8,
                    "is_rumor": False, "is_price_recap": True, "entity_match": True, "reason": "plunged overnight"
                })}}]
            }

        def _transport_wrong_entity(_url, _h, _p, _t):
            return {
                "choices": [{"message": {"content": json.dumps({
                    "side": "SHORT", "confidence_ratio": 0.92, "impact_score": 9,
                    "is_rumor": False, "is_price_recap": False, "entity_match": False, "reason": "about WLFI not TRUMP"
                })}}]
            }

        ev = NewsEvent("llm1", "tree_news", "Tree", "Test headline", "", None, 1000, 1010)
        match = PrefilterMatch(ev, ("TRUMPUSDT",), ("crypto",), None, None, 1011)

        clf_recap = FastApiLlmClassifier(passport.classifier, api_key="k", transport=_transport_recap, now_ms_fn=lambda: 1020)
        v1 = asyncio.run(clf_recap.classify(match, "TRUMPUSDT"))
        self.assertEqual(v1.side, "NEUTRAL")
        self.assertTrue(v1.is_price_recap)
        self.assertIn("price_recap:", v1.reason)

        clf_ent = FastApiLlmClassifier(passport.classifier, api_key="k", transport=_transport_wrong_entity, now_ms_fn=lambda: 1020)
        v2 = asyncio.run(clf_ent.classify(match, "TRUMPUSDT"))
        self.assertEqual(v2.side, "NEUTRAL")
        self.assertFalse(v2.entity_match)
        self.assertIn("wrong_entity:", v2.reason)

    def test_pre_llm_shields_freshness_fast_close_nft_and_neutral_trigger_echo(self) -> None:
        async def _run() -> None:
            bot_dir = ROOT_DIR / "NewsBot"
            app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
            passport = StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)
            passport = dataclasses.replace(
                passport,
                microstructure_gate=dataclasses.replace(passport.microstructure_gate, orderbook_guards_enabled=False),
                exit_management=dataclasses.replace(
                    passport.exit_management,
                    early_no_follow_through=dataclasses.replace(
                        passport.exit_management.early_no_follow_through,
                        check_after_sec=90.0,
                        adverse_cut_loss_ratio=None,
                    ),
                ),
            )
            spec_mgr = SpecManager.from_cache_file(bot_dir / "CACHE" / "specifications.json")

            t0 = 1_764_000_000_000
            clock = [t0]
            with tempfile.TemporaryDirectory() as tmp:
                store = NewsRuntimeStateStore(Path(tmp) / "rt")
                broker = PaperExecutionBroker(1000.0, 0.0005, 0.0002, "cd_test", ImpulseExitManager(passport.exit_management), store)
                mstate = RollingMarketState(120.0)
                gate = MicrostructureGate(passport.microstructure_gate, mstate, now_ms_fn=lambda: clock[0])
                cache = PrecomputedOrderCache(passport.capital, passport.entry_execution, passport.exit_management, spec_mgr)
                prefilter = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter, now_ms_fn=lambda: clock[0])

                def _verdict(match: PrefilterMatch, sym: str) -> ClassificationVerdict:
                    if "executive order" in match.event.title.lower():
                        return ClassificationVerdict(sym, "NEUTRAL", 0.90, 3, False, "fast_api", clock[0], "political_noise")
                    return ClassificationVerdict(sym, "LONG", 0.92, 9, False, "fast_api", clock[0], "catalyst")

                clf = _MockLlmCounter(_verdict)
                orch = NewsTradingOrchestrator(
                    passport=passport, prefilter=prefilter, classifier=clf,
                    market_state=mstate, gate=gate, order_cache=cache, broker=broker, now_ms_fn=lambda: clock[0],
                )
                orch.on_book_ticker(BookTickerTick("TRUMPUSDT", 1.0, 50000.0, 1.001, 50000.0, t0))
                orch.on_book_ticker(BookTickerTick("NVDAUSDT", 140.0, 100.0, 140.05, 100.0, t0))

                # 0. Политический тарифный спам на TRUMPUSDT режется на Tier-0 без вызова LLM!
                ev_tariff_spam = NewsEvent("tr_spam", "tree_news", "Tree", "President Trump announces new tariff package", "", None, t0, t0 + 10)
                o_spam = await orch.process_news_event(ev_tariff_spam)
                self.assertEqual(o_spam.status, "DROPPED_TIER0")
                self.assertEqual(clf.calls, 0)

                # 1. Протухшая новость (> 15с) режется ДО LLM (0 токенов!)
                stale_ev = NewsEvent("st1", "tree_news", "Tree", "Trump signs crypto reserve order", "", None, t0 - 45_000, t0)
                o_stale = await orch.process_news_event(stale_ev)
                self.assertEqual(o_stale.status, "BLOCKED_GATE")
                self.assertIn("STALE_EVENT", o_stale.reason)
                self.assertEqual(clf.calls, 0)

                # 2. Эхо-щит NEUTRAL по (TRUMPUSDT, term='executive order'): 1-я новость идёт в LLM -> NEUTRAL; 2-я через 15с -> 0 токенов!
                ev_t1 = NewsEvent("tr1", "tree_news", "Tree", "President Trump drafts executive order on digital assets", "", None, t0, t0 + 10)
                o_t1 = await orch.process_news_event(ev_t1)
                self.assertEqual(o_t1.status, "DROPPED_NEUTRAL")
                self.assertEqual(clf.calls, 1)

                clock[0] = t0 + 15_000
                ev_t2 = NewsEvent("tr2", "telegram_stream", "@WatcherGuru", "BREAKING: Donald Trump executive order remarks", "", None, clock[0], clock[0] + 10)
                o_t2 = await orch.process_news_event(ev_t2)
                self.assertEqual(o_t2.status, "DROPPED_COOLDOWN")
                self.assertIn("NEUTRAL_TRIGGER_ECHO", o_t2.reason)
                self.assertEqual(clf.calls, 1)  # 0 дополнительных вызовов LLM!

                # 3. НО через 20с по той же монете TRUMPUSDT приходит ДРУГОЙ триггер ('crypto reserve') -> ПРОХОДИТ в LLM и открывает сделку!
                clock[0] = t0 + 20_000
                orch.on_book_ticker(BookTickerTick("TRUMPUSDT", 1.0, 50000.0, 1.001, 50000.0, clock[0]))
                ev_cr = NewsEvent("cr1", "tree_news", "Tree", "President Trump unveils US crypto reserve for TRUMP", "", None, clock[0], clock[0] + 10)
                o_cr = await orch.process_news_event(ev_cr)
                self.assertEqual(o_cr.status, "EXECUTED")
                self.assertEqual(clf.calls, 2)

                # 4. Позиция быстро закрывается по NO_FOLLOW_THROUGH через 90с!
                clock[0] = t0 + 111_000
                orch.on_book_ticker(BookTickerTick("TRUMPUSDT", 1.0, 50000.0, 1.001, 50000.0, clock[0]))
                closed = broker.check_virtual_triggers(now_ms=clock[0])
                self.assertEqual(len(closed), 1)
                self.assertEqual(closed[0].exit_reason, "NO_FOLLOW_THROUGH")
                orch.on_broker_closed_trades(closed, now_ms=clock[0])

                # 5. Через 140с от входа (< 300с post_entry_hard_cooldown) перепечатка под другим соусом режется ДО LLM (0 токенов!)
                clock[0] = t0 + 160_000
                ev_echo_fast = NewsEvent("ec1", "telegram_stream", "@WalterBloomberg", "Trump speaks on strategic reserve crypto initiative", "", None, clock[0], clock[0] + 10)
                o_ec1 = await orch.process_news_event(ev_echo_fast)
                self.assertEqual(o_ec1.status, "DROPPED_COOLDOWN")
                self.assertIn("POST_ENTRY_HARD_COOLDOWN", o_ec1.reason)
                self.assertEqual(clf.calls, 2)

                # 6. Через 400с (> 300с, но < 3600с no_follow_cooldown) та же сторона LONG блокируется в Gate (NO_FOLLOW_COOLDOWN)!
                clock[0] = t0 + 420_000
                orch.on_book_ticker(BookTickerTick("TRUMPUSDT", 1.0, 50000.0, 1.001, 50000.0, clock[0]))
                ev_nf_rep = NewsEvent("ec2", "tree_news", "Tree", "President Trump repeats crypto reserve plan", "", None, clock[0], clock[0] + 10)
                o_ec2 = await orch.process_news_event(ev_nf_rep)
                self.assertEqual(o_ec2.status, "BLOCKED_GATE")
                self.assertIn("NO_FOLLOW_COOLDOWN", o_ec2.reason)

                # 7. Официальный SEC 8-K возрастом 60с (<= 90с sec_edgar_max_event_age_ms) проходит свободно!
                ev_8k = NewsEvent(
                    "sec1", "sec_edgar", "SEC EDGAR", "8-K Nvidia Item 5.02 Jensen Huang reinstated as CEO",
                    "", None, clock[0] - 60_000, clock[0], sec_form_type="8-K", sec_items=("5.02",), raw_symbols=("NVDAUSDT",),
                )
                orch.on_book_ticker(BookTickerTick("NVDAUSDT", 140.0, 100.0, 140.05, 100.0, clock[0]))
                o_8k = await orch.process_news_event(ev_8k)
                self.assertEqual(o_8k.status, "EXECUTED")

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
