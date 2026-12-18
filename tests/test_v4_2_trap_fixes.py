# Path: tests/test_v4_2_trap_fixes.py
# Role: Регрессионные юнит-тесты 4 ловушек v4.2 (Hybrid dead-zone, мульти-тикер фоллбек, Synoptic <br>, TG usernames и hard_rule echo bypass)

from __future__ import annotations

import asyncio
import dataclasses
import tempfile
import types
import unittest
from pathlib import Path
from typing import List

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CLASSIFIER.hybrid_classifier import HybridNewsClassifier
from NewsBot.CLASSIFIER.rule_classifier import RuleLexiconClassifier
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import BookTickerTick, ClassificationVerdict, NewsEvent, PrefilterMatch
from NewsBot.CORE.orchestrator import NewsTradingOrchestrator
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore
from NewsBot.INGESTION.synoptic_feed import SynopticWsFeed
from NewsBot.INGESTION.telegram_stream_feed import _extract_chat_username
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.MICROSTRUCTURE.precomputed_orders import PrecomputedOrderCache
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper
from NewsPaper.CORE.paper_broker import PaperExecutionBroker

ROOT_DIR = Path(__file__).resolve().parent.parent


class _FakeAiClassifier(BaseNewsClassifier):
    engine_name = "fast_api"

    def __init__(self, handler):
        self._handler = handler
        self.calls: List[str] = []

    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        self.calls.append(symbol.upper())
        return self._handler(match, symbol.upper())


class TestV42TrapFixes(unittest.TestCase):
    def _load_passport(self):
        bot_dir = ROOT_DIR / "NewsBot"
        app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
        return StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)

    def test_hybrid_escalates_dead_zone_conf90_imp7_to_ai(self) -> None:
        passport = self._load_passport()
        self.assertEqual(passport.classifier.min_impact_score, 8)
        self.assertEqual(passport.classifier.hybrid_fast_min_confidence_ratio, 0.88)

        # Точный кейс строки 30 лога Токио: 1 лексикон-слово (delisting) + сильный VADER -> rule_lexicon даёт conf=0.90, imp=7!
        ev = NewsEvent(
            "trap1", "tree_news", "Tree",
            "BREAKING: Binance announces emergency delisting of WLFI token due to crisis",
            "", None, 1_764_000_000_000, 1_764_000_000_100,
        )
        mapper = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter)
        match = mapper.evaluate(ev)
        self.assertIsNotNone(match)
        assert match is not None

        rule_clf = RuleLexiconClassifier(passport.classifier)
        fast_v = asyncio.run(rule_clf.classify(match, "WLFIUSDT"))
        self.assertGreaterEqual(fast_v.confidence_ratio, 0.88)
        self.assertEqual(fast_v.impact_score, 7)

        # Раньше Hybrid НЕ эскалировал этот кейс и оркестратор его молча выбрасывал!
        # Теперь Hybrid ОБЯЗАН эскалировать в AI (impact 7 < min_impact_score 8).
        ai_clf = _FakeAiClassifier(
            lambda m, s: ClassificationVerdict(s, "SHORT", 0.94, 9, False, "fast_api", m.event.recv_ts_ms + 5, "binance_delist")
        )
        hybrid = HybridNewsClassifier(passport.classifier, fast_classifier=rule_clf, fallback_classifier=ai_clf)
        final_v = asyncio.run(hybrid.classify(match, "WLFIUSDT"))
        self.assertEqual(hybrid.ai_escalations, 1)
        self.assertEqual(ai_clf.calls, ["WLFIUSDT"])
        self.assertEqual(final_v.side, "SHORT")
        self.assertEqual(final_v.impact_score, 9)

    def test_multi_entity_ranking_prefers_nvda_over_trump_and_orchestrator_falls_back_on_ent_mismatch(self) -> None:
        passport = self._load_passport()
        mapper = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter)

        # Кейс строки 108 лога Токио: "TRUMP" раньше в тексте, чем "Nvidia" -> но NVDAUSDT должен быть первым!
        ev = NewsEvent(
            "trap2", "synoptic", "Synoptic",
            "GOP, TRUMP EXECUTIVE ORDER OVER CHIP EXPORT CONTROLS",
            "President Trump's executive order and alliance with Nvidia CEO Jensen Huang over export restrictions.",
            None, 1_764_000_000_000, 1_764_000_000_100,
        )
        m = mapper.evaluate(ev)
        self.assertIsNotNone(m)
        assert m is not None
        self.assertEqual(m.matched_symbols[0], "NVDAUSDT")
        self.assertIn("TRUMPUSDT", m.matched_symbols)
        # Триггеры разделены по символам!
        self.assertIn("ceo", m.terms_for("NVDAUSDT"))
        self.assertNotIn("ceo", m.terms_for("TRUMPUSDT"))

        # Проверка фоллбека в оркестраторе: если 1-й символ вернул entity_match=False -> переходим ко 2-му и торгуем!
        async def _run_fallback() -> None:
            t0 = 1_764_000_000_000
            bot_dir = ROOT_DIR / "NewsBot"
            spec_mgr = SpecManager.from_cache_file(bot_dir / "CACHE" / "specifications.json")
            p_clean = dataclasses.replace(
                passport,
                microstructure_gate=dataclasses.replace(passport.microstructure_gate, orderbook_guards_enabled=False),
            )
            with tempfile.TemporaryDirectory() as tmp:
                store = NewsRuntimeStateStore(Path(tmp) / "rt")
                broker = PaperExecutionBroker(1000.0, 0.0005, 0.0002, "fb_test", ImpulseExitManager(p_clean.exit_management), store)
                mstate = RollingMarketState(120.0)
                gate = MicrostructureGate(p_clean.microstructure_gate, mstate, now_ms_fn=lambda: t0 + 100)
                cache = PrecomputedOrderCache(p_clean.capital, p_clean.entry_execution, p_clean.exit_management, spec_mgr)

                # Имитируем случай, когда 1-й символ вернул entity_match=False, а 2-й (TRUMPUSDT) — реальный LONG
                def _handler(mm: PrefilterMatch, sym: str) -> ClassificationVerdict:
                    if sym == "NVDAUSDT":
                        return ClassificationVerdict(sym, "NEUTRAL", 0.0, 2, False, "fast_api", t0 + 110, "wrong_entity", entity_match=False)
                    return ClassificationVerdict(sym, "LONG", 0.92, 9, False, "fast_api", t0 + 120, "real_trump_catalyst", entity_match=True)

                ai = _FakeAiClassifier(_handler)
                orch = NewsTradingOrchestrator(
                    passport=p_clean, prefilter=mapper, classifier=ai,
                    market_state=mstate, gate=gate, order_cache=cache, broker=broker, now_ms_fn=lambda: t0 + 100,
                )
                orch.on_book_ticker(BookTickerTick("NVDAUSDT", 140.0, 100.0, 140.05, 100.0, t0))
                orch.on_book_ticker(BookTickerTick("TRUMPUSDT", 1.0, 50000.0, 1.001, 50000.0, t0))

                out = await orch.process_news_event(ev)
                self.assertEqual(ai.calls, ["NVDAUSDT", "TRUMPUSDT"])
                self.assertEqual(out.status, "EXECUTED")
                self.assertEqual(out.symbol, "TRUMPUSDT")

        asyncio.run(_run_fallback())

    def test_synoptic_extracts_title_from_body_and_strips_br(self) -> None:
        raw = {
            "data": {
                "id": "01M8MQJZNNNWB4",
                "title": "",
                "text": "SEMAFOR: HUANG TO TESTIFY BEFORE CONGRESS AMID MOUNTING SCRUTINY<br> Nvidia&rsquo;s powerful Blackwell chips were traced.",
                "publishedAt": "2026-11-29T22:42:37.868Z",
            }
        }
        ev = SynopticWsFeed.parse_payload(raw, recv_ts_ms=1_764_000_000_000)
        self.assertIsNotNone(ev)
        assert ev is not None
        self.assertEqual(ev.title, "SEMAFOR: HUANG TO TESTIFY BEFORE CONGRESS AMID MOUNTING SCRUTINY")
        self.assertNotIn("<br>", ev.body)
        self.assertIn("Nvidia’s powerful Blackwell chips", ev.body)

    def test_telegram_usernames_wlf_isolation_and_hard_rule_echo_bypass(self) -> None:
        # 1. Канал без chat.username, но с chat.usernames[0].username (solidintel / BWEnews) -> НЕ None!
        chat_extra = types.SimpleNamespace(
            id=123456,
            username=None,
            usernames=[types.SimpleNamespace(username="solidintel")],
            title="Solid Intel",
        )
        self.assertEqual(_extract_chat_username(chat_extra), "solidintel")

        # 2. WLF изолирован от TRUMPUSDT и уходит в WLFIUSDT
        passport = self._load_passport()
        mapper = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter)
        ev_wlf = NewsEvent("wlf1", "tree_news", "TASS", "Trump-linked crypto firm WLF faces SEC probe", "", None, 1000, 1010)
        m = mapper.evaluate(ev_wlf)
        self.assertIsNotNone(m)
        assert m is not None
        self.assertEqual(m.matched_symbols, ("WLFIUSDT",))

        # 3. hard_rule_side обходит NEUTRAL_TRIGGER_ECHO
        t0 = 1_764_000_000_000
        gate = MicrostructureGate(passport.microstructure_gate, RollingMarketState(120.0), now_ms_fn=lambda: t0 + 30_000)
        self.assertEqual(passport.microstructure_gate.neutral_trigger_echo_cooldown_sec, 90.0)
        gate.record_neutral_verdict("NVDAUSDT", ("ceo",), now_ms=t0)

        ev_noise = NewsEvent("n1", "tree_news", "T", "Nvidia CEO attends gala", "", None, t0 + 30_000, t0 + 30_010)
        ok_normal, stage, _ = gate.check_pre_llm_cooldowns("NVDAUSDT", ev_noise, ("ceo",), False, None, now_ms=t0 + 30_000, has_hard_rule=False)
        self.assertFalse(ok_normal)
        self.assertEqual(stage, "NEUTRAL_ECHO")

        ok_hard, _, _ = gate.check_pre_llm_cooldowns("NVDAUSDT", ev_noise, ("ceo",), False, None, now_ms=t0 + 30_000, has_hard_rule=True)
        self.assertTrue(ok_hard)


if __name__ == "__main__":
    unittest.main()
