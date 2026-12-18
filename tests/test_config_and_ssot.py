# Path: tests/test_config_and_ssot.py
# Role: Тесты строгой загрузки конфигов (['key']), SSOT-инвариантов и SpecManager

from __future__ import annotations

import copy
import unittest
from pathlib import Path

from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.spec_manager import SpecManager, format_decimal_str

ROOT_DIR = Path(__file__).resolve().parent.parent


class TestConfigAndSSOT(unittest.TestCase):
    def test_load_prod_and_paper_configs_and_primary_passport(self) -> None:
        prod_app = StrictConfigLoader.read_json(ROOT_DIR / "NewsBot" / "CFG" / "app.json")
        paper_app = StrictConfigLoader.read_json(ROOT_DIR / "NewsPaper" / "CFG" / "app.json")

        prod_passport = StrictConfigLoader.load_primary_slot_passport(ROOT_DIR / "NewsBot", prod_app)
        paper_slot = paper_app["active_strategies"]["news_impulse_paper"]
        paper_passport = StrictConfigLoader.load_strategy_passport(
            ROOT_DIR / "NewsBot" / "CFG" / "strategies" / paper_slot["passport"],
            slot_cfg=paper_slot,
            slot_id="news_impulse_paper",
        )

        self.assertEqual(prod_passport.strategy_id, "news_impulse_main")
        self.assertIn("NVDAUSDT", prod_passport.symbols)
        self.assertIn("TSLAUSDT", prod_passport.symbols)
        self.assertIn("TRUMPUSDT", prod_passport.symbols)
        self.assertIn("BTCUSDT", prod_passport.symbols)
        self.assertIn("ETHUSDT", prod_passport.symbols)
        self.assertIn("SOLUSDT", prod_passport.symbols)
        self.assertIn("BTCUSDT", paper_passport.symbols)
        self.assertIn("ETHUSDT", paper_passport.symbols)
        self.assertIn("SOLUSDT", paper_passport.symbols)
        self.assertEqual(prod_passport.entry_execution.order_type, "MARKET")
        self.assertTrue(prod_passport.microstructure_gate.orderbook_guards_enabled)
        self.assertEqual(prod_passport.stop_loss.mode, "atr")
        self.assertAlmostEqual(prod_passport.stop_loss.atr.multiplier, 2.0)
        self.assertAlmostEqual(prod_passport.stop_loss.atr.refresh_sec, 900.0)
        self.assertIsNone(prod_passport.exit_management.take_profit_ratio)
        self.assertEqual(paper_passport.strategy_id, "news_impulse_paper")
        self.assertAlmostEqual(paper_passport.capital.fixed_notional_usd, 20.0)
        self.assertTrue(prod_app["telegram"]["enabled"])
        self.assertTrue(paper_app["telegram"]["enabled"])
        self.assertNotIn("dry_run", prod_app["binance_futures"])
        self.assertEqual(prod_passport.passport_tier, "PROD_AI")
        self.assertEqual(paper_passport.passport_tier, "PROD_AI")
        self.assertEqual(prod_passport.classifier.engine, "fast_api")
        self.assertEqual(paper_passport.classifier.engine, "fast_api")

    def test_ssot_violation_rejected(self) -> None:
        prod_app = StrictConfigLoader.read_json(ROOT_DIR / "NewsBot" / "CFG" / "app.json")
        slot = prod_app["active_strategies"]["news_impulse_main"]
        raw = StrictConfigLoader.read_json(ROOT_DIR / "NewsBot" / "CFG" / "strategies" / "impulse_core_v1.json")
        bad_raw = copy.deepcopy(raw)
        bad_raw["symbols"] = ["NVDAUSDT"]

        with self.assertRaises(ValueError):
            StrictConfigLoader.parse_strategy_passport(bad_raw, slot_cfg=slot, slot_id="news_impulse_main")

    def test_strict_key_access_raises_key_error(self) -> None:
        prod_app = StrictConfigLoader.read_json(ROOT_DIR / "NewsBot" / "CFG" / "app.json")
        slot = prod_app["active_strategies"]["news_impulse_main"]
        raw = StrictConfigLoader.read_json(ROOT_DIR / "NewsBot" / "CFG" / "strategies" / "impulse_core_v1.json")
        bad_raw = copy.deepcopy(raw)
        del bad_raw["microstructure_gate"]["max_spread_ratio"]

        with self.assertRaises(KeyError):
            StrictConfigLoader.parse_strategy_passport(bad_raw, slot_cfg=slot, slot_id="news_impulse_main")

    def test_spec_manager_rounding_and_decimal_format(self) -> None:
        spec_mgr = SpecManager.from_cache_file(ROOT_DIR / "NewsBot" / "CACHE" / "specifications.json")
        self.assertAlmostEqual(spec_mgr.round_price("NVDAUSDT", 166.364), 166.36)
        self.assertAlmostEqual(spec_mgr.round_qty("NVDAUSDT", 1.239), 1.23)
        self.assertEqual(spec_mgr.round_qty("BTCUSDT", 0.0004), 0.0)
        self.assertTrue(spec_mgr.check_min_notional("NVDAUSDT", 1.0, 166.36))
        self.assertEqual(format_decimal_str(0.00001), "0.00001")
        self.assertEqual(format_decimal_str(12.500), "12.5")


if __name__ == "__main__":
    unittest.main()
