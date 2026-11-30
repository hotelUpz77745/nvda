# Path: tests/test_news_backtest.py
# Role: Автономные тесты тикового aggTrades бэктестера и BinanceAggTradesStore (Vision .zip + .json.gz кэш)

from __future__ import annotations

import asyncio
import dataclasses
import tempfile
import unittest
import zipfile
from pathlib import Path

from API.BINANCE.historical_agg_trades import BinanceAggTradesStore
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import NewsEvent
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.news_backtest import NewsInterpreterBacktester

ROOT_DIR = Path(__file__).resolve().parent.parent


class TestNewsBacktest(unittest.TestCase):
    def test_agg_trades_store_vision_zip_and_slice_cache(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cache_dir = Path(tmp)
            vision_dir = cache_dir / "vision"
            vision_dir.mkdir(parents=True, exist_ok=True)
            # 2026-11-23 00:00:00 UTC = 1795392000000
            day_ms = 1_795_392_000_000
            zp = vision_dir / "NVDAUSDT-aggTrades-2026-11-23.zip"
            csv_body = (
                "agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker\n"
                f"1,140.0,5.0,1,1,{day_ms + 1000},false\n"
                f"2,141.5,8.0,2,2,{day_ms + 5000},true\n"
                f"3,142.0,3.0,3,3,{day_ms + 20000},false\n"
            )
            with zipfile.ZipFile(zp, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                zf.writestr("NVDAUSDT-aggTrades-2026-11-23.csv", csv_body)

            store = BinanceAggTradesStore(cache_dir=cache_dir, rest_fetcher=None, auto_download_vision=False)
            rows = store.get_trades_window("NVDAUSDT", day_ms + 2000, day_ms + 10000)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0], (day_ms + 5000, 141.5, 8.0, True))

            # Удаляем zip — повторный запрос должен мгновенно прочитаться из .json.gz кэша окна
            zp.unlink()
            cached = store.get_trades_window("NVDAUSDT", day_ms + 2000, day_ms + 10000)
            self.assertEqual(cached, rows)

    def test_agg_trades_backtester_dedup_cooldown_5layer_exit_and_report(self) -> None:
        bot_dir = ROOT_DIR / "NewsBot"
        app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
        raw_passport = StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)
        passport = dataclasses.replace(
            raw_passport,
            classifier=dataclasses.replace(raw_passport.classifier, engine="rule_lexicon"),
        )
        spec_mgr = SpecManager.from_cache_file(bot_dir / "CACHE" / "specifications.json")

        t0 = 1_764_000_000_000
        ev_cnbc = NewsEvent("bt1", "google_news_rss", "CNBC", "Nvidia Jensen Huang reinstated as CEO by board - CNBC", "", None, t0, t0 + 50)
        # Перепечатка от Axios -> должна отсеяться на Level 1 (EventDeduplicator)
        ev_axios_dup = NewsEvent("bt2", "google_news_rss", "Axios", "Nvidia Jensen Huang Reinstated as CEO by Board - Axios", "", None, t0 + 30_000, t0 + 30_050)
        # Вторая ДРУГАЯ сильная новость по NVDA через 60с (< cooldown 120s) -> должна отсеяться на Level 2 (COOLDOWN)
        ev_cd = NewsEvent("bt3", "google_news_rss", "Reuters", "Nvidia beats estimates and raises guidance for Blackwell chips", "", None, t0 + 60_000, t0 + 60_050)
        # Третья новость спустя 1 час -> SHORT, но рынок пошёл против -> 2*ATR SL
        t_short = t0 + 3_600_000
        ev_short = NewsEvent("bt4", "google_news_rss", "Reuters", "US BIS imposes export ban on Nvidia China chips", "", None, t_short, t_short + 50)

        def _fake_klines(sym: str, interval: str, start_ms: int, end_ms: int, limit: int):
            # 20 свечей 15m с TR = 1.0 -> ATR = 1.0 -> 2*ATR SL = 2.0; trailing act/cb = max(1.0*1.0, fix)
            return [[i * 900_000, "100", "100.5", "99.5", "100", "100", i * 900_000 + 899_999] for i in range(20)]

        def _fake_agg_trades(sym: str, start_ms: int, end_ms: int):
            if start_ms < t0 + 120_000:
                return [
                    (t0 - 10_000, 100.0, 10.0, False),
                    (t0, 100.0, 20.0, False),
                    (t0 + 10_000, 103.5, 50.0, False),   # +3.5% -> BE + trailing active
                    (t0 + 20_000, 106.0, 60.0, False),   # peak 106.0 (+6%)
                    (t0 + 30_000, 101.2, 30.0, True),    # pullback 4.8 > max(2.5*ATR=2.5, 4.24) -> TRAILING_STOP
                    (t0 + 60_000, 104.0, 10.0, False),   # тик для ev_cd (который попадёт под COOLDOWN)
                    (t0 + 900_000, 104.2, 10.0, False),
                ]
            return [
                (t_short - 10_000, 100.0, 10.0, True),
                (t_short, 100.0, 20.0, True),
                (t_short + 15_000, 102.5, 40.0, False),  # против SHORT > SL 102.0 -> STOP_LOSS
                (t_short + 900_000, 103.0, 10.0, False),
            ]

        with tempfile.TemporaryDirectory() as tmp:
            bt = NewsInterpreterBacktester(
                passport=passport,
                app_cfg=app_cfg,
                spec_manager=spec_mgr,
                klines_fn=_fake_klines,
                agg_trades_fn=_fake_agg_trades,
                reports_dir=Path(tmp),
            )
            summary = asyncio.run(bt.run([ev_cnbc, ev_axios_dup, ev_cd, ev_short]))
            self.assertEqual(summary.dropped_duplicates, 1)
            self.assertEqual(summary.blocked_by_cooldown, 1)
            self.assertEqual(summary.executed_trades, 2)
            self.assertEqual(summary.results[0].exit_reason, "TRAILING_STOP")
            self.assertGreater(summary.results[0].net_pnl_usd, 0.0)
            self.assertEqual(summary.results[1].exit_reason, "STOP_LOSS")
            self.assertLess(summary.results[1].net_pnl_usd, 0.0)
            self.assertIsNotNone(summary.report_md_path)
            assert summary.report_md_path is not None and summary.report_json_path is not None
            self.assertTrue(summary.report_md_path.exists())
            self.assertTrue(summary.report_json_path.exists())


if __name__ == "__main__":
    unittest.main()
