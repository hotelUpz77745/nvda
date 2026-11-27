# Path: tests/test_armor_and_cold_path.py
# Role: Тесты эксплуатационной брони (Watchdog, Delisting, Cutoff), TG роутера, IPC, ZMQ и NewsAnalytics

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path

from NewsAnalytics.CORE.event_store import TelemetryEventStore
from NewsBot.API.IPC.market_hub import CrossProcessMarketHub
from NewsBot.CORE.models import BookTickerTick, ClosedTrade
from NewsBot.SERVICES.delisting_detector import DelistingDetectorConfig, NewsDelistingDetector
from NewsBot.SERVICES.equity_cutoff_guard import EmergencyEquityCutoffGuard, EquityCutoffConfig
from NewsBot.SERVICES.watchdog_service import NewsWatchdogService, WatchdogConfig
from NewsBot.TELEMETRY.zmq_publisher import TelemetryZmqConfig, ZmqTelemetryPublisher
from NewsBot.main import build_prod_cluster
from NewsPaper.main import build_paper_cluster


class TestArmorAndColdPath(unittest.TestCase):
    def test_build_prod_and_paper_clusters_offline_check(self) -> None:
        prod = build_prod_cluster(configure_logs=False)
        paper = build_paper_cluster(configure_logs=False)
        try:
            self.assertEqual(prod.mode, "PROD")
            self.assertEqual(paper.mode, "PAPER")
            self.assertEqual(len(prod.slots), 1)
            self.assertEqual(len(paper.slots), 1)
            self.assertIn("NVDAUSDT", prod.get_active_pool_symbols())
            self.assertIsNotNone(prod.tg_receiver)
            self.assertIsNotNone(paper.tg_receiver)
            assert prod.tg_receiver is not None
            status_txt = prod.tg_receiver.router_handler.format_status_text()
            self.assertIn("NewsImpulse Control Panel", status_txt)
        finally:
            prod.telemetry_pub.close()
            paper.telemetry_pub.close()

    def test_watchdog_detects_loop_ws_and_feed_silence(self) -> None:
        clock = [100.0]
        alerts = []

        class _FakeRuntime:
            app_cfg = {"app": {"name": "TestBot"}}
            mode = "PAPER"
            is_paused = False
            market_hub = None
            tg_adapter = None
            slots = []

            def _dispatch_tg_alert(self, text: str) -> None:
                alerts.append(text)

        wd = NewsWatchdogService(
            cfg=WatchdogConfig(True, 10.0, 15.0, 20.0, 1.0, 0.0, 600.0, True),
            runtime=_FakeRuntime(),
            now_fn=lambda: clock[0],
        )
        clock[0] = 125.0
        evs = asyncio.run(wd.check_once())
        self.assertTrue(evs.get("loop_frozen"))
        self.assertTrue(evs.get("ws_silent"))
        self.assertTrue(evs.get("feed_silent"))
        self.assertEqual(len(alerts), 3)

    def test_delisting_detector_triggers_hard_close_on_status_change(self) -> None:
        delisted_calls = []

        class _FakeRt:
            def get_active_pool_symbols(self):
                return ["NVDAUSDT", "BTCUSDT"]

            def emergency_delist_symbol(self, sym, reason="DELISTING"):
                delisted_calls.append((sym, reason))
                return {"closed_positions": 1, "removed_from_slots": ["slot1"]}

        cfg = DelistingDetectorConfig(
            enabled=True, poll_interval_sec=60.0, hard_close_sec=14400.0, delivery_horizon_sec=7776000.0,
            ms_per_sec=1000, sec_per_hour=3600.0, notify_telegram=False, quote_asset="USDT",
            exchange_active_statuses=frozenset({"TRADING"}), news_catalog_id=161, news_page_no=1,
            news_page_size=10, news_http_timeout_sec=5.0, news_keywords=("futures",),
            news_ticker_regex=r"\b[A-Z0-9]{2,15}\b", news_ticker_stopwords=frozenset({"USDT"}),
        )
        det = NewsDelistingDetector(
            cfg=cfg,
            runtime=_FakeRt(),
            instruments_fetcher=lambda: [{"symbol": "NVDAUSDT", "status": "SETTLING"}],
            cms_client=None,
        )
        actions = asyncio.run(det.check_once())
        self.assertEqual(actions.get("NVDAUSDT"), "HARD_CLOSE")
        self.assertEqual(delisted_calls, [("NVDAUSDT", "DELISTING")])

    def test_equity_cutoff_trips_and_pauses_runtime(self) -> None:
        closed_syms = []
        paused = [False]

        class _FakeBroker:
            def get_equity_usd(self):
                return 800.0

            def get_all_open_positions(self):
                return {"NVDAUSDT": object()}

            def submit_close_market(self, sym, reason="EQUITY_CUTOFF"):
                closed_syms.append((sym, reason))
                return True

        class _FakeCap:
            start_balance_usd = 1000.0

        class _FakePassport:
            capital = _FakeCap()

        class _FakeSlot:
            slot_id = "s1"
            broker = _FakeBroker()
            passport = _FakePassport()

        class _FakeRt:
            def stop_trading(self, persist_app_cfg=True):
                paused[0] = True

        guard = EmergencyEquityCutoffGuard(
            EquityCutoffConfig(True, 0.15, True, True, False),
            runtime=_FakeRt(),
        )
        trips = guard.evaluate_slots([_FakeSlot()])
        self.assertEqual(len(trips), 1)
        self.assertTrue(paused[0])
        self.assertEqual(closed_syms, [("NVDAUSDT", "EQUITY_CUTOFF")])

    def test_ipc_master_slave_book_ticker_delivery(self) -> None:
        received_slave = []

        async def _fake_upstream(symbols, on_book, on_trade, stop_event):
            await asyncio.sleep(0.05)
            await on_book(BookTickerTick("NVDAUSDT", 166.30, 50.0, 166.40, 50.0, 123456))
            await stop_event.wait()

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                lock = Path(tmp) / "ipc.lock"
                master = CrossProcessMarketHub(["NVDAUSDT"], [], lock, host="127.0.0.1", port=48923, upstream_runner=_fake_upstream)
                slave = CrossProcessMarketHub(["NVDAUSDT"], [], lock, host="127.0.0.1", port=48923, upstream_runner=_fake_upstream)

                async def _m_cb(_t):
                    return

                async def _s_cb(t):
                    received_slave.append(t)

                t_m = asyncio.create_task(master.run(_m_cb))
                await asyncio.wait_for(master.ready.wait(), timeout=2.0)
                t_s = asyncio.create_task(slave.run(_s_cb))
                await asyncio.wait_for(slave.ready.wait(), timeout=2.0)
                await asyncio.sleep(0.15)
                self.assertEqual(master.role, "MASTER")
                self.assertEqual(slave.role, "SLAVE")
                slave.stop()
                master.stop()
                await asyncio.gather(t_m, t_s, return_exceptions=True)

        asyncio.run(_run())
        self.assertGreaterEqual(len(received_slave), 1)
        self.assertEqual(received_slave[0].symbol, "NVDAUSDT")

    def test_cold_path_sqlite_store_and_zmq_pub_nonblocking(self) -> None:
        pub = ZmqTelemetryPublisher(TelemetryZmqConfig(True, "tcp://127.0.0.1:48955", 500))
        try:
            ok = pub.publish("news.execution", {"event_id": "e1", "source": "tree_news", "symbol": "NVDAUSDT"})
            self.assertTrue(ok)
        finally:
            pub.close()

        with tempfile.TemporaryDirectory() as tmp:
            store = TelemetryEventStore(Path(tmp) / "tel.sqlite3")
            store.insert_envelope(
                {
                    "topic": "news.execution",
                    "pub_ts_ms": 2000,
                    "data": {
                        "event_id": "e1",
                        "source": "tree_news",
                        "symbol": "NVDAUSDT",
                        "side": "LONG",
                        "status": "EXECUTED",
                        "latency": {"source_ts_ms": 1000, "recv_ts_ms": 1080, "internal_hot_path_ms": 1.2},
                    },
                }
            )
            board = store.get_source_latency_leaderboard()
            store.close()
            self.assertEqual(len(board), 1)
            self.assertEqual(board[0]["source"], "tree_news")
            self.assertAlmostEqual(board[0]["avg_feed_lag_ms"], 80.0)
            self.assertAlmostEqual(board[0]["avg_hot_path_ms"], 1.2)


if __name__ == "__main__":
    unittest.main()
