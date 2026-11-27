# Path: tests/test_concept_hardening.py
# Role: Юнит-тесты всех 6 концептуальных защит (Polarity Inversion, Hybrid AI, 15m Insider Anti-FOMO, CorrBurst, Risk-Parity, Auto-IOC)

from __future__ import annotations

import asyncio
import dataclasses
import unittest
from pathlib import Path

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CLASSIFIER.classifier_factory import ClassifierFactory
from NewsBot.CLASSIFIER.hybrid_classifier import HybridNewsClassifier
from NewsBot.CLASSIFIER.rule_classifier import RuleLexiconClassifier
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import (
    AggTradeTick,
    BookTickerTick,
    ClassificationVerdict,
    NewsEvent,
    PrefilterMatch,
)
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.MICROSTRUCTURE.atr_calculator import AtrStopCalculator
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.MICROSTRUCTURE.precomputed_orders import PrecomputedOrderCache
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper

ROOT_DIR = Path(__file__).resolve().parent.parent


class _FakeAiClassifier(BaseNewsClassifier):
    engine_name = "fake_ai"

    def __init__(self, side: str = "SHORT", reason: str = "ai_verified"):
        self.calls = 0
        self._side = side
        self._reason = reason

    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        self.calls += 1
        return ClassificationVerdict(
            symbol=symbol,
            side=self._side,  # type: ignore[arg-type]
            confidence_ratio=0.91,
            impact_score=8,
            is_rumor=False,
            engine=self.engine_name,
            classify_ts_ms=match.prefilter_ts_ms + 5,
            reason=self._reason,
        )


class TestConceptHardening(unittest.TestCase):
    def setUp(self) -> None:
        self.bot_dir = ROOT_DIR / "NewsBot"
        self.app_cfg = StrictConfigLoader.read_json(self.bot_dir / "CFG" / "app.json")
        self.passport = StrictConfigLoader.load_primary_slot_passport(self.bot_dir, self.app_cfg)
        self.spec_mgr = SpecManager.from_cache_file(self.bot_dir / "CACHE" / "specifications.json")
        self.prefilter = EntityWatchlistMapper(
            self.passport.symbols, self.passport.watchlist_entities, self.passport.prefilter
        )

    def test_polarity_inversion_blocks_blind_long_and_flips_to_short(self) -> None:
        clf = RuleLexiconClassifier(self.passport.classifier)

        # 1. Двойное отрицание на hard-фразе ("does not intend to reinstate") -> SHORT, НЕ LONG!
        ev1 = NewsEvent(
            "inv1", "reuters", "Reuters",
            "Nvidia board says it does not intend to reinstate Jensen Huang as CEO",
            "Board refuses to bring back Jensen Huang.", None, 1000, 1010,
        )
        m1 = self.prefilter.evaluate(ev1)
        self.assertIsNotNone(m1)
        assert m1 is not None
        v1 = asyncio.run(clf.classify(m1, "NVDAUSDT"))
        self.assertEqual(v1.side, "SHORT")
        self.assertTrue(v1.reason.startswith("inverted:"))

        # 2. "SEC declines to dismiss Coinbase lawsuit" -> SHORT!
        ev2 = NewsEvent(
            "inv2", "reuters", "Reuters",
            "US SEC declines to dismiss Coinbase lawsuit in federal court",
            "Regulator refuses to drops lawsuit against Coinbase.", None, 2000, 2010,
        )
        m2 = self.prefilter.evaluate(ev2)
        self.assertIsNotNone(m2)
        assert m2 is not None
        v2 = asyncio.run(clf.classify(m2, "COINUSDT"))
        self.assertEqual(v2.side, "SHORT")

        # 3. Смешанный отчёт ("beats estimates, cuts guidance") -> SHORT (прогноз важнее!)
        ev3 = NewsEvent(
            "mix1", "sec", "Reuters",
            "Nvidia beats estimates for Q3 but cuts guidance for next quarter",
            "China chip slowdown drives guidance cut.", None, 3000, 3010,
        )
        m3 = self.prefilter.evaluate(ev3)
        self.assertIsNotNone(m3)
        assert m3 is not None
        v3 = asyncio.run(clf.classify(m3, "NVDAUSDT"))
        self.assertEqual(v3.side, "SHORT")

    def test_hybrid_classifier_fast_path_vs_ai_escalation(self) -> None:
        fake_ai = _FakeAiClassifier(side="SHORT", reason="ai_context_short")
        hybrid = HybridNewsClassifier(
            self.passport.classifier,
            fast_classifier=RuleLexiconClassifier(self.passport.classifier),
            fallback_classifier=fake_ai,
        )

        # Однозначная жёсткая фраза -> Fast Path (ИИ НЕ вызывается!)
        ev_clear = NewsEvent(
            "h1", "tree", "Wire", "BREAKING: NVIDIA board reinstates Jensen Huang as CEO",
            "Reinstated as CEO immediately.", None, 1000, 1010,
        )
        m_clear = self.prefilter.evaluate(ev_clear)
        assert m_clear is not None
        v_clear = asyncio.run(hybrid.classify(m_clear, "NVDAUSDT"))
        self.assertEqual(v_clear.side, "LONG")
        self.assertEqual(fake_ai.calls, 0)

        # Неоднозначная новость (NEUTRAL в rule_lexicon) -> эскалация в ИИ!
        ev_ambig = NewsEvent(
            "h2", "tree", "Wire", "Nvidia CEO comments on Blackwell supply chain transition",
            "Nvidia CEO spoke about future data center demand.", None, 2000, 2010,
        )
        m_ambig = self.prefilter.evaluate(ev_ambig)
        assert m_ambig is not None
        v_ambig = asyncio.run(hybrid.classify(m_ambig, "NVDAUSDT"))
        self.assertEqual(v_ambig.engine, "fake_ai")
        self.assertEqual(fake_ai.calls, 1)

        # Фабрика корректно создаёт hybrid из конфига
        h_cfg = dataclasses.replace(self.passport.classifier, engine="hybrid")
        created = ClassifierFactory.create(h_cfg)
        self.assertIsInstance(created, HybridNewsClassifier)

    def test_15m_insider_anti_fomo_and_correlation_burst_guard(self) -> None:
        ms = RollingMarketState(120.0)
        stop_calc = AtrStopCalculator(self.passport.stop_loss, self.spec_mgr)
        gate = MicrostructureGate(self.passport.microstructure_gate, ms, stop_calc=stop_calc)

        # 1. 15m Insider Anti-FOMO: ATR=2.0, 15m open=136.0, текущая цена 146.0 (+10.0 > 4*2.0=8.0) -> блок!
        stop_calc.set_atr("NVDAUSDT", 2.0)
        stop_calc.set_bar_open("NVDAUSDT", 136.0)
        ms.on_agg_trade(AggTradeTick("NVDAUSDT", 145.5, 5.0, 50_000, False))
        ms.on_agg_trade(AggTradeTick("NVDAUSDT", 146.0, 5.0, 60_000, False))
        ev = NewsEvent("ins1", "rss", "CNBC", "Nvidia reinstates Huang", "", None, 60_000, 60_010)
        dec_ins = gate.evaluate("NVDAUSDT", "LONG", ev, now_ms=60_050)
        self.assertFalse(dec_ins.allowed)
        self.assertIn("ANTI_CHASE_15M_INSIDER", dec_ins.reason)

        # 2. Correlation Burst Guard: макс 2 однонаправленных входа за 120с -> 3-й LONG блокируется, SHORT разрешён
        stop_calc.set_bar_open("NVDAUSDT", 145.0)
        gate.record_entry("TRUMPUSDT", now_ms=60_000, side="LONG")
        gate.record_entry("MSTRUSDT", now_ms=60_010, side="LONG")
        dec_burst = gate.evaluate("NVDAUSDT", "LONG", ev, now_ms=60_050)
        self.assertFalse(dec_burst.allowed)
        self.assertIn("CORR_BURST_LIMIT", dec_burst.reason)

        dec_short = gate.evaluate("NVDAUSDT", "SHORT", ev, now_ms=60_050)
        self.assertTrue(dec_short.allowed)

    def test_atr_risk_parity_sizing_and_auto_ioc_slippage_shield(self) -> None:
        stop_calc = AtrStopCalculator(self.passport.stop_loss, self.spec_mgr)
        # NVDA: цена 150, ATR = 3.0 -> SL dist = 2*ATR = 6.0 (4.0%) -> при риске $5 notional = $5 / 0.04 = $125!
        stop_calc.set_atr("NVDAUSDT", 3.0)
        # DOGE: цена 0.10, ATR = 0.0005 -> SL dist = 0.001 (1.0%) -> при риске $5 notional = $5 / 0.01 = $500!
        stop_calc.set_atr("DOGEUSDT", 0.0005)

        rp_cap = dataclasses.replace(
            self.passport.capital,
            sizing_mode="risk_parity_atr",
            risk_parity_risk_per_trade_usd=5.0,
            risk_parity_min_notional_usd=10.0,
            risk_parity_max_notional_usd=500.0,
        )
        cache = PrecomputedOrderCache(rp_cap, self.passport.entry_execution, self.passport.exit_management, self.spec_mgr, stop_calc)
        cache.update_from_tick(BookTickerTick("NVDAUSDT", 149.95, 100.0, 150.0, 100.0, 10_000), equity_usd=1000.0)
        cache.update_from_tick(BookTickerTick("DOGEUSDT", 0.0999, 100000.0, 0.10, 100000.0, 10_000), equity_usd=1000.0)

        t_nvda = cache.get_ready_template("NVDAUSDT", "LONG", now_ms=10_100, max_quote_age_ms=3000)
        t_doge = cache.get_ready_template("DOGEUSDT", "LONG", now_ms=10_100, max_quote_age_ms=3000)
        assert t_nvda is not None and t_doge is not None
        self.assertAlmostEqual(t_nvda.qty * t_nvda.ref_price, 125.0, delta=3.0)
        self.assertAlmostEqual(t_doge.qty * t_doge.ref_price, 500.0, delta=5.0)
        # На $125 и $500 (< $1,000) остаётся простой MARKET
        self.assertEqual(t_nvda.order_type, "MARKET")

        # Auto-IOC Shield: при сайзе >= $1,000 MARKET автоматически превращается в LIMIT_IOC с price_cap!
        big_cap = dataclasses.replace(self.passport.capital, sizing_mode="fixed", fixed_notional_usd=1500.0)
        big_cache = PrecomputedOrderCache(big_cap, self.passport.entry_execution, self.passport.exit_management, self.spec_mgr, stop_calc)
        big_cache.update_from_tick(BookTickerTick("NVDAUSDT", 149.95, 100.0, 150.0, 100.0, 10_000), equity_usd=5000.0)
        t_big = big_cache.get_ready_template("NVDAUSDT", "LONG", now_ms=10_100, max_quote_age_ms=3000)
        assert t_big is not None
        self.assertEqual(t_big.order_type, "LIMIT_IOC")
        self.assertIsNotNone(t_big.limit_price)


if __name__ == "__main__":
    unittest.main()
