# Path: tests/test_microstructure_and_precompute.py
# Role: Тесты доменов MARKET DATA, MicrostructureGate (Анти-FOMO/спред/кулдаун) и PrecomputedOrderCache

from __future__ import annotations

import unittest
from pathlib import Path

from API.BINANCE.ws_market_stream import BinanceMarketStream
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import BookTickerTick, NewsEvent
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.MICROSTRUCTURE.atr_calculator import AtrStopCalculator, compute_atr_from_klines
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.MICROSTRUCTURE.precomputed_orders import PrecomputedOrderCache

ROOT_DIR = Path(__file__).resolve().parent.parent


class TestMicrostructureAndPrecompute(unittest.TestCase):
    def setUp(self) -> None:
        app_cfg = StrictConfigLoader.read_json(ROOT_DIR / "NewsBot" / "CFG" / "app.json")
        self.passport = StrictConfigLoader.load_primary_slot_passport(ROOT_DIR / "NewsBot", app_cfg)
        self.spec_mgr = SpecManager.from_cache_file(ROOT_DIR / "NewsBot" / "CACHE" / "specifications.json")
        self.state = RollingMarketState(rolling_history_sec=self.passport.microstructure_gate.rolling_history_sec)
        self.stop_calc = AtrStopCalculator(self.passport.stop_loss, self.spec_mgr)
        self.gate = MicrostructureGate(self.passport.microstructure_gate, self.state, stop_calc=self.stop_calc)
        self.cache = PrecomputedOrderCache(
            capital_cfg=self.passport.capital,
            entry_cfg=self.passport.entry_execution,
            exit_cfg=self.passport.exit_management,
            spec_manager=self.spec_mgr,
            stop_calc=self.stop_calc,
        )

    def test_ws_market_stream_parses_book_ticker_and_agg_trade(self) -> None:
        b, t = BinanceMarketStream.parse_message(
            {"stream": "nvdausdt@bookticker", "data": {"s": "NVDAUSDT", "b": "166.30", "B": "50.0", "a": "166.40", "A": "60.0", "E": 1000}}
        )
        self.assertIsNotNone(b)
        self.assertIsNone(t)
        assert b is not None
        self.assertAlmostEqual(b.mid_price, 166.35)

        b2, t2 = BinanceMarketStream.parse_message(
            {"stream": "nvdausdt@aggtrade", "data": {"e": "aggTrade", "s": "NVDAUSDT", "p": "166.40", "q": "10.0", "E": 1005, "m": False}}
        )
        self.assertIsNone(b2)
        self.assertIsNotNone(t2)
        assert t2 is not None
        self.assertAlmostEqual(t2.notional_usd, 1664.0)

    def test_gate_passes_clean_entry_and_blocks_anti_chase_and_wide_spread(self) -> None:
        t0 = 1_700_000_000_000
        self.state.on_book_ticker(BookTickerTick("NVDAUSDT", 150.00, 100.0, 150.10, 100.0, t0))
        self.state.on_book_ticker(BookTickerTick("NVDAUSDT", 150.50, 100.0, 150.60, 100.0, t0 + 1000))
        ev = NewsEvent("e1", "tree_news", "db", "Nvidia CEO reinstated", "", None, t0 + 500, t0 + 1000)

        dec_ok = self.gate.evaluate("NVDAUSDT", "LONG", ev, now_ms=t0 + 1050)
        self.assertTrue(dec_ok.allowed, dec_ok.reason)

        # Цена уже улетела на +10% за 2 секунды -> ANTI_CHASE блокировка
        self.state.on_book_ticker(BookTickerTick("NVDAUSDT", 165.00, 100.0, 165.10, 100.0, t0 + 2000))
        dec_chase = self.gate.evaluate("NVDAUSDT", "LONG", ev, now_ms=t0 + 2050)
        self.assertFalse(dec_chase.allowed)
        self.assertIn("ANTI_CHASE", dec_chase.reason)

        # ATR-нормированный Анти-FOMO: ATR=0.50 -> лимит 2.0*ATR=1.00; ход +1.50 за 20с -> ANTI_CHASE_ATR
        self.stop_calc.set_atr("TSLAUSDT", 0.50)
        self.state.on_book_ticker(BookTickerTick("TSLAUSDT", 200.00, 100.0, 200.10, 100.0, t0))
        self.state.on_book_ticker(BookTickerTick("TSLAUSDT", 201.50, 100.0, 201.60, 100.0, t0 + 20_000))
        ev2 = NewsEvent("e2", "tree_news", "db", "Tesla deliveries", "", None, t0 + 19_500, t0 + 20_000)
        dec_atr = self.gate.evaluate("TSLAUSDT", "LONG", ev2, now_ms=t0 + 20_050)
        self.assertFalse(dec_atr.allowed)
        self.assertIn("ANTI_CHASE_ATR", dec_atr.reason)

    def test_gate_cooldown_and_stale_event(self) -> None:
        t0 = 1_700_000_000_000
        self.state.on_book_ticker(BookTickerTick("NVDAUSDT", 150.00, 100.0, 150.10, 100.0, t0))
        stale_age_ms = self.passport.microstructure_gate.max_event_age_ms + 5_000
        ev_old = NewsEvent("e_old", "synoptic", "x", "Old news", "", None, t0 - stale_age_ms, t0)
        dec_old = self.gate.evaluate("NVDAUSDT", "LONG", ev_old, now_ms=t0)
        self.assertFalse(dec_old.allowed)
        self.assertIn("STALE_EVENT", dec_old.reason)

        ev_fresh = NewsEvent("e_new", "tree_news", "db", "Fresh news", "", None, t0 - 100, t0)
        self.gate.record_entry("NVDAUSDT", now_ms=t0)
        dec_cd = self.gate.evaluate("NVDAUSDT", "LONG", ev_fresh, now_ms=t0 + 1000)
        self.assertFalse(dec_cd.allowed)
        self.assertIn("COOLDOWN_ACTIVE", dec_cd.reason)

    def test_precomputed_order_cache_builds_ioc_limit_prices_and_2x_atr_stop(self) -> None:
        t0 = 1_700_000_000_000
        # Задаём ATR = 1.50 -> 2 * ATR = 3.00 от входа
        self.stop_calc.set_atr("NVDAUSDT", 1.50)
        tick = BookTickerTick("NVDAUSDT", 166.30, 50.0, 166.40, 50.0, t0)
        self.cache.update_from_tick(tick, equity_usd=1000.0)

        long_tpl = self.cache.get_ready_template("NVDAUSDT", "LONG", now_ms=t0 + 100, max_quote_age_ms=3000)
        short_tpl = self.cache.get_ready_template("NVDAUSDT", "SHORT", now_ms=t0 + 100, max_quote_age_ms=3000)
        self.assertIsNotNone(long_tpl)
        self.assertIsNotNone(short_tpl)
        assert long_tpl is not None and short_tpl is not None
        self.assertEqual(long_tpl.order_type, "MARKET")
        self.assertIsNone(long_tpl.limit_price)
        self.assertAlmostEqual(long_tpl.entry_atr or 0.0, 1.50)
        # $20 / 166.40 = 0.12
        self.assertAlmostEqual(long_tpl.qty, 0.12)
        self.assertEqual(long_tpl.qty_str, "0.12")
        # 2 * ATR = 3.00 -> LONG SL = 166.40 - 3.00 = 163.40; SHORT SL = 166.30 + 3.00 = 169.30
        self.assertAlmostEqual(long_tpl.stop_loss or 0.0, 163.40)
        self.assertAlmostEqual(short_tpl.stop_loss or 0.0, 169.30)

        # Проверка compute_atr_from_klines на синтетических свечах с TR = 2.0
        klines = [[i * 60000, "100", "101", "99", "100", "10"] for i in range(20)]
        self.assertAlmostEqual(compute_atr_from_klines(klines, 14) or 0.0, 2.0)


if __name__ == "__main__":
    unittest.main()
