# Path: tests/test_news_backtest.py
# Role: Автономные тесты новостного бэктестера NewsInterpreterBacktester (2*ATR SL + 1m свечи)

from __future__ import annotations

import asyncio
import unittest
from pathlib import Path

from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import NewsEvent
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.news_backtest import NewsInterpreterBacktester

ROOT_DIR = Path(__file__).resolve().parent.parent


class TestNewsBacktest(unittest.TestCase):
    def test_backtester_computes_atr_and_simulates_trailing_and_sl_on_1m_bars(self) -> None:
        bot_dir = ROOT_DIR / "NewsBot"
        app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
        passport = StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)
        spec_mgr = SpecManager.from_cache_file(bot_dir / "CACHE" / "specifications.json")

        t0 = 1_764_000_000_000
        ev_long = NewsEvent(
            event_id="bt1",
            source="google_news_rss",
            author="CNBC",
            title="Nvidia board reinstates Jensen Huang as CEO",
            body="Jensen Huang returns as Nvidia CEO and raises guidance.",
            url=None,
            source_ts_ms=t0,
            recv_ts_ms=t0 + 100,
        )
        ev_short_stop = NewsEvent(
            event_id="bt2",
            source="google_news_rss",
            author="Reuters",
            title="US BIS imposes export ban on Nvidia China chips",
            body="US Commerce Department imposes export restrictions on Nvidia.",
            url=None,
            source_ts_ms=t0 + 3_600_000,
            recv_ts_ms=t0 + 3_600_100,
        )

        def _fake_klines(sym: str, interval: str, start_ms: int, end_ms: int, limit: int):
            if interval == "15m":
                # 20 свечей с TR = 1.0 -> ATR = 1.0 -> 2*ATR SL = 2.0 от входа
                return [[i * 900_000, "100", "100.5", "99.5", "100", "100", i * 900_000 + 899_999] for i in range(20)]
            if start_ms == t0:
                # 1m импульс вверх: 100 -> 105 (+5%) -> откат 103.8 -> TRAILING_STOP в плюс!
                return [
                    [t0, "100.0", "102.5", "99.8", "102.2", "500", t0 + 60_000],
                    [t0 + 60_000, "102.2", "105.0", "102.0", "104.8", "700", t0 + 120_000],
                    [t0 + 120_000, "104.8", "104.9", "103.5", "103.6", "600", t0 + 180_000],
                    [t0 + 180_000, "103.6", "104.0", "103.4", "103.8", "400", t0 + 240_000],
                ]
            # Второй сигнал SHORT, но рынок пошёл против нас на +3% -> сработал 2*ATR SL = 102.0
            t1 = t0 + 3_600_000
            return [
                [t1, "100.0", "103.0", "99.8", "102.5", "500", t1 + 60_000],
                [t1 + 60_000, "102.5", "103.2", "102.0", "103.0", "500", t1 + 120_000],
            ]

        bt = NewsInterpreterBacktester(
            passport=passport,
            app_cfg=app_cfg,
            spec_manager=spec_mgr,
            klines_fn=_fake_klines,
        )
        summary = asyncio.run(bt.run([ev_long, ev_short_stop]))
        self.assertEqual(summary.signals_with_binance_data, 2)
        self.assertEqual(summary.results[0].exit_reason, "TRAILING_STOP")
        self.assertAlmostEqual(summary.results[0].atr_value or 0.0, 1.0)
        self.assertGreater(summary.results[0].net_pnl_usd, 0.0)
        self.assertTrue(summary.results[0].direction_hit_15m)

        self.assertEqual(summary.results[1].exit_reason, "STOP_LOSS")
        self.assertLess(summary.results[1].net_pnl_usd, 0.0)
        self.assertFalse(summary.results[1].direction_hit_15m)
        self.assertAlmostEqual(summary.directional_accuracy_pct, 50.0)


if __name__ == "__main__":
    unittest.main()
