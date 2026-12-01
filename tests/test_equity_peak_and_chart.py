# Path: tests/test_equity_peak_and_chart.py
# Role: Юнит-тесты трекинга абсолютного пика баланса (ATH по сделкам бота), EquitySnapshotStore, графика эквити и TG-роутера

from __future__ import annotations

import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from NewsBot.ANALYTICS.equity_trajectory import EquitySnapshotStore
from NewsBot.ANALYTICS.live_analytics import LiveAnalyticsManager
from NewsBot.ANALYTICS.plotter import MATPLOTLIB_AVAILABLE, generate_equity_curve
from NewsBot.CORE.models import ClosedTrade
from NewsBot.TG.keyboards import get_analytics_inline_keyboard
from NewsBot.TG.router import NewsTelegramRouter
from NewsBot.TG.log_export_service import LogExportService


class TestEquityPeakAndChart(unittest.TestCase):
    def test_snapshot_store_throttling_persistence_and_ledger_merge(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cache_file = Path(td) / "equity_snapshots_cache.json"
            store = EquitySnapshotStore(cache_file, interval_sec=300, retention_days=30.0)
            now_ms = int(time.time() * 1000)

            self.assertTrue(store.record_snapshot("slot_1", 1000.0, now_ms=now_ms - 600_000))
            # < 300s -> O(1) RAM skip without overwriting
            self.assertFalse(store.record_snapshot("slot_1", 1015.0, now_ms=now_ms - 500_000))
            # force=True records immediately (closed trade)
            self.assertTrue(store.record_snapshot("slot_1", 1042.5, now_ms=now_ms - 400_000, force=True))
            # >= 300s elapsed -> writes again
            self.assertTrue(store.record_snapshot("slot_1", 1020.0, now_ms=now_ms - 60_000))

            # Reload from disk (simulates restart)
            store2 = EquitySnapshotStore(cache_file, interval_sec=300, retention_days=30.0)
            self.assertEqual(len(store2.get_snapshots("slot_1")), 3)
            self.assertAlmostEqual(store2.get_max_recorded_equity("slot_1") or 0.0, 1042.5, places=4)

            # Merge historical ledger points + live equity
            times, net_profits, balances = store2.extract_series(
                scope_id="slot_1",
                start_balance=1000.0,
                current_equity=1030.0,
                ledger_points=[(now_ms - 900_000, 1010.0)],
            )
            self.assertGreaterEqual(len(times), 4)
            self.assertEqual(len(times), len(balances))
            self.assertEqual(len(times), len(net_profits))
            self.assertAlmostEqual(balances[-1], 1030.0, places=2)
            self.assertAlmostEqual(net_profits[-1], 30.0, places=2)
            self.assertIn(1042.5, balances)

    def test_bot_only_ath_floating_closed_and_legacy_json_migration(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            storage_dir = Path(td)
            now_ms = int(time.time() * 1000)

            mgr = LiveAnalyticsManager("slot_ath", "PAPER", 1000.0, storage_dir, symbols=["NVDAUSDT"])
            # 1. Floating unrealized peak during open trade (strictly from bot position equity)
            mgr.on_live_tick(1065.0, now_ms=now_ms - 300_000, has_open_positions=True)
            self.assertAlmostEqual(mgr.state["peak_equity_usd"], 1065.0, places=2)
            self.assertEqual(mgr.state["peak_equity_ts_ms"], now_ms - 300_000)
            self.assertAlmostEqual(mgr.state["peak_realized_equity_usd"], 1000.0, places=2)

            # 2. Trade closes at +$40 net -> closed peak becomes $1040, absolute ATH stays $1065
            t1 = ClosedTrade(
                symbol="NVDAUSDT",
                side="LONG",
                qty=10.0,
                entry_price=100.0,
                exit_price=104.1,
                stop_loss=95.0,
                take_profit=None,
                entry_ts_ms=now_ms - 360_000,
                exit_ts_ms=now_ms - 240_000,
                gross_pnl_usd=41.0,
                fees_usd=1.0,
                net_pnl_usd=40.0,
                exit_reason="TRAILING_STOP",
                source_feed="synoptic",
                source_event_id="ev1",
            )
            mgr.record_closed_trade(t1, current_equity_usd=1040.0)
            self.assertAlmostEqual(mgr.state["peak_realized_equity_usd"], 1040.0, places=2)
            self.assertAlmostEqual(mgr.state["peak_equity_usd"], 1065.0, places=2)

            # 3. Second trade loses -$55 -> equity drops to $985, both peaks preserved
            t2 = ClosedTrade(
                symbol="NVDAUSDT",
                side="SHORT",
                qty=10.0,
                entry_price=100.0,
                exit_price=105.4,
                stop_loss=105.0,
                take_profit=None,
                entry_ts_ms=now_ms - 180_000,
                exit_ts_ms=now_ms - 120_000,
                gross_pnl_usd=-54.0,
                fees_usd=1.0,
                net_pnl_usd=-55.0,
                exit_reason="VIRTUAL_SL",
                source_feed="tree_news",
                source_event_id="ev2",
            )
            mgr.record_closed_trade(t2, current_equity_usd=985.0)
            self.assertAlmostEqual(mgr.state["peak_equity_usd"], 1065.0, places=2)
            self.assertAlmostEqual(mgr.state["peak_realized_equity_usd"], 1040.0, places=2)
            self.assertAlmostEqual(mgr.state["min_equity_usd"], 985.0, places=2)
            self.assertGreater(mgr.state["max_drawdown_usd"], 79.9)

            # 4. Simulate legacy pre-v4.4 analytics JSON missing peak_realized_equity_usd & peak_equity_ts_ms
            raw = json.loads(mgr.json_path.read_text(encoding="utf-8"))
            raw.pop("peak_realized_equity_usd", None)
            raw.pop("peak_equity_ts_ms", None)
            raw.pop("min_equity_ts_ms", None)
            mgr.json_path.write_text(json.dumps(raw), encoding="utf-8")

            reloaded = LiveAnalyticsManager("slot_ath", "PAPER", 1000.0, storage_dir, symbols=["NVDAUSDT"])
            # Backfills closed peak from CSV ledger ($1040) and preserves absolute ATH ($1065)
            self.assertAlmostEqual(reloaded.state["peak_realized_equity_usd"], 1040.0, places=2)
            self.assertAlmostEqual(reloaded.state["peak_equity_usd"], 1065.0, places=2)
            self.assertIsNotNone(reloaded.state["peak_equity_ts_ms"])

    @unittest.skipUnless(MATPLOTLIB_AVAILABLE, "matplotlib is not installed")
    def test_generate_equity_curve_png_zero_and_multi_trade(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            storage_dir = Path(td)
            now_ms = int(time.time() * 1000)

            # Zero-trade fresh bot chart must still render valid PNG
            fresh = LiveAnalyticsManager("slot_empty", "PAPER", 1000.0, storage_dir, symbols=["NVDAUSDT"])
            png_empty = generate_equity_curve(fresh)
            self.assertIsNotNone(png_empty)
            assert png_empty is not None
            self.assertTrue(png_empty.exists())
            raw_empty = png_empty.read_bytes()
            self.assertTrue(raw_empty.startswith(b"\x89PNG\r\n\x1a\n"))
            self.assertGreater(len(raw_empty), 10_000)

            # Multi-trade + intraday floating ATH chart
            mgr = LiveAnalyticsManager("slot_multi", "PAPER", 1000.0, storage_dir, symbols=["NVDAUSDT"])
            mgr.on_live_tick(1058.5, now_ms=now_ms - 600_000, has_open_positions=True)
            t1 = ClosedTrade(
                symbol="NVDAUSDT",
                side="LONG",
                qty=5.0,
                entry_price=100.0,
                exit_price=108.0,
                stop_loss=95.0,
                take_profit=None,
                entry_ts_ms=now_ms - 700_000,
                exit_ts_ms=now_ms - 400_000,
                gross_pnl_usd=40.0,
                fees_usd=0.5,
                net_pnl_usd=39.5,
                exit_reason="TRAILING_STOP",
                source_feed="synoptic",
                source_event_id="ev_chart_1",
            )
            mgr.record_closed_trade(t1, current_equity_usd=1039.5)
            mgr.on_live_tick(1022.0, now_ms=now_ms - 60_000, has_open_positions=True)

            png_multi = generate_equity_curve(mgr)
            self.assertIsNotNone(png_multi)
            assert png_multi is not None
            self.assertTrue(png_multi.exists())
            raw_multi = png_multi.read_bytes()
            self.assertTrue(raw_multi.startswith(b"\x89PNG\r\n\x1a\n"))
            self.assertGreater(len(raw_multi), 15_000)

    @unittest.skipUnless(MATPLOTLIB_AVAILABLE, "matplotlib is not installed")
    def test_telegram_analytics_card_and_chart_callback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            now_ms = int(time.time() * 1000)
            analytics = LiveAnalyticsManager("slot_tg", "PAPER", 1000.0, td_p / "an", symbols=["NVDAUSDT"])
            analytics.on_live_tick(1077.25, now_ms=now_ms - 120_000, has_open_positions=True)
            analytics.update_live_equity(1032.5, now_ms=now_ms - 10_000)
            analytics.flush()

            fake_broker = SimpleNamespace(
                get_all_open_positions=lambda: {},
                last_prices={},
                get_equity_usd=lambda: 1032.5,
            )
            fake_slot = SimpleNamespace(
                slot_id="slot_tg",
                passport=SimpleNamespace(
                    passport_tier="PAPER",
                    classifier=SimpleNamespace(engine="fast_api"),
                    capital=SimpleNamespace(max_open_positions=3),
                ),
                broker=fake_broker,
                analytics=analytics,
                orchestrator=SimpleNamespace(
                    stats={"events_seen": 5, "tier0_passed": 2, "tier1_signals": 1, "gate_blocked": 0, "orders_filled": 1},
                    classifier=SimpleNamespace(),
                ),
            )
            fake_rt = SimpleNamespace(mode="PAPER", is_paused=False, slots=[fake_slot], market_hub=None, feed_hub=None, armor=None)
            router = NewsTelegramRouter(fake_rt, LogExportService(td_p, td_p))

            # Keyboard includes Equity Chart button
            kb = get_analytics_inline_keyboard()
            cb_datas = [btn.callback_data for row in kb.inline_keyboard for btn in row]
            self.assertIn("nb_an_chart", cb_datas)

            # Text includes ATH, PeakEq, Closed Peak, and Real/Float split
            txt = router.format_primary_analytics_text()
            self.assertIn("ATH | PeakEq: <code>$1,077.25</code>", txt)
            self.assertIn("Пик по закрытым", txt)
            self.assertIn("Float:", txt)

            # Callback generates PNG and calls answer_photo
            wait_msg = SimpleNamespace(delete=AsyncMock())
            msg = SimpleNamespace(
                answer=AsyncMock(return_value=wait_msg),
                answer_photo=AsyncMock(),
            )
            cb = SimpleNamespace(answer=AsyncMock(), message=msg)

            asyncio.run(router.cb_analytics_chart(cb))
            cb.answer.assert_awaited_once()
            wait_msg.delete.assert_awaited_once()
            msg.answer_photo.assert_awaited_once()
            photo_kwargs = msg.answer_photo.call_args.kwargs
            self.assertIn("ATH: <code>$1,077.25</code>", photo_kwargs["caption"])


if __name__ == "__main__":
    unittest.main()
