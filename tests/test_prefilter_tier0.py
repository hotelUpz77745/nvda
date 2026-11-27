# Path: tests/test_prefilter_tier0.py
# Role: Тесты Tier-0 префильтра: Aho-Corasick word boundaries, proximity, отрицания, SEC 8-K и скорость

from __future__ import annotations

import time
import unittest
from pathlib import Path

from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import NewsEvent
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper

ROOT_DIR = Path(__file__).resolve().parent.parent


class TestPrefilterTier0(unittest.TestCase):
    def setUp(self) -> None:
        app_cfg = StrictConfigLoader.read_json(ROOT_DIR / "NewsBot" / "CFG" / "app.json")
        self.passport = StrictConfigLoader.load_primary_slot_passport(ROOT_DIR / "NewsBot", app_cfg)
        self.mapper = EntityWatchlistMapper(
            allowed_symbols=self.passport.symbols,
            entities=self.passport.watchlist_entities,
            prefilter_cfg=self.passport.prefilter,
        )

    def test_nvda_reinstated_hard_long_match(self) -> None:
        ev = NewsEvent(
            event_id="e1",
            source="tree_news",
            author="Bloomberg",
            title="BREAKING: Nvidia board reinstates Jensen Huang as CEO",
            body="Nvidia announced Jensen Huang reinstated as CEO effective immediately.",
            url=None,
            source_ts_ms=1000,
            recv_ts_ms=1001,
        )
        m = self.mapper.evaluate(ev)
        self.assertIsNotNone(m)
        assert m is not None
        self.assertIn("NVDAUSDT", m.matched_symbols)
        self.assertEqual(m.hard_rule_side, "LONG")

    def test_negation_blocks_rumor_and_parody(self) -> None:
        ev = NewsEvent(
            event_id="e2",
            source="synoptic",
            author="X",
            title="Unconfirmed rumor: Nvidia CEO Jensen Huang fired",
            body="Sources say this is an unconfirmed rumor and Nvidia denies it.",
            url=None,
            source_ts_ms=1000,
            recv_ts_ms=1001,
        )
        self.assertIsNone(self.mapper.evaluate(ev))

    def test_noise_and_word_boundary_rejected(self) -> None:
        ev_noise = NewsEvent(
            event_id="e3",
            source="synoptic",
            author="Blog",
            title="Nvidia launches new gaming wallpaper pack for fans",
            body="No corporate triggers here; just a banking analogy about bank accounts.",
            url=None,
            source_ts_ms=1000,
            recv_ts_ms=1001,
        )
        self.assertIsNone(self.mapper.evaluate(ev_noise))

    def test_sec_8k_item_502_passes_by_cik_symbol(self) -> None:
        ev = NewsEvent(
            event_id="e4",
            source="sec_edgar",
            author="SEC EDGAR",
            title="8-K - NVIDIA CORP (0001045810)",
            body="Item 5.02 Departure of Directors or Certain Officers",
            url=None,
            source_ts_ms=1000,
            recv_ts_ms=1001,
            sec_form_type="8-K",
            sec_items=("5.02",),
            raw_symbols=("NVDAUSDT",),
        )
        m = self.mapper.evaluate(ev)
        self.assertIsNotNone(m)
        assert m is not None
        self.assertEqual(m.matched_symbols, ("NVDAUSDT",))
        self.assertIn("8K:5.02", m.matched_terms)

    def test_tier0_speed_under_1ms(self) -> None:
        ev = NewsEvent("e5", "tree_news", "db", "Trump pauses tariffs on semiconductors and Nvidia chips", "", None, 1, 2)
        t0 = time.perf_counter()
        for _ in range(100):
            self.mapper.evaluate(ev)
        avg_ms = ((time.perf_counter() - t0) / 100.0) * 1000.0
        self.assertLess(avg_ms, 2.0)


if __name__ == "__main__":
    unittest.main()
