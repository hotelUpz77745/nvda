# Path: tests/test_ws_order_and_brokers.py
# Role: Тесты Binance WS API (order.place + fallback на REST), PROD/PAPER брокеров и RuntimeStateStore (None)

from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from API.BINANCE.rest_client import BinanceFuturesConfig, BinanceFuturesRestClient
from API.BINANCE.ws_order_client import BinanceFuturesWsOrderClient
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import BookTickerTick, OrderPlan
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.EXECUTION.binance_broker import BinanceFuturesProdBroker
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore
from NewsPaper.CORE.paper_broker import PaperExecutionBroker

ROOT_DIR = Path(__file__).resolve().parent.parent


class TestWsOrderAndBrokers(unittest.TestCase):
    def setUp(self) -> None:
        self.spec_mgr = SpecManager.from_cache_file(ROOT_DIR / "NewsBot" / "CACHE" / "specifications.json")
        app_cfg = StrictConfigLoader.read_json(ROOT_DIR / "NewsBot" / "CFG" / "app.json")
        passport = StrictConfigLoader.load_primary_slot_passport(ROOT_DIR / "NewsBot", app_cfg)
        self.exit_mgr = ImpulseExitManager(passport.exit_management)
        self.bf_cfg = BinanceFuturesConfig(
            base_url="https://fapi.binance.com",
            ws_fapi_url="wss://ws-fapi.binance.com/ws-fapi/v1",
            use_ws_order_api=True,
            ws_order_timeout_sec=1.0,
            ws_ping_sec=15.0,
            recv_window_ms=5000,
            timeout_sec=5.0,
            time_slack_sec=0.0,
            api_rate_limit_sec=0.0,
            dry_run=False,
            taker_fee_rate=0.0005,
        )

    def test_ws_order_client_builds_signed_ioc_and_prod_falls_back_to_rest(self) -> None:
        ws_calls = []
        rest_calls = []

        async def _ws_fail(req):
            ws_calls.append(req)
            raise RuntimeError("ws temporary glitch")

        def _rest_ok(method, url, headers, params, timeout):
            rest_calls.append((method, url, params))
            return {"executedQty": "1.2", "avgPrice": "166.50", "status": "FILLED"}

        ws_client = BinanceFuturesWsOrderClient(
            self.bf_cfg, "K", "S", api_key="key1", api_secret="sec1", send_fn=_ws_fail
        )
        rest_client = BinanceFuturesRestClient(
            self.bf_cfg, "K", "S", api_key="key1", api_secret="sec1", transport=_rest_ok
        )

        with tempfile.TemporaryDirectory() as tmp:
            store = NewsRuntimeStateStore(Path(tmp))
            broker = BinanceFuturesProdBroker(
                cfg=self.bf_cfg,
                spec_manager=self.spec_mgr,
                rest_client=rest_client,
                ws_order_client=ws_client,
                exit_manager=self.exit_mgr,
                start_balance_usd=1000.0,
                slot_id="slot1",
                runtime_store=store,
            )
            plan = OrderPlan("NVDAUSDT", "LONG", "LIMIT_IOC", 1.2, "1.2", 166.40, 167.73, "167.73", 163.90, None, 1000, 900.0, "ev1", "tree_news", 1.2)
            ok = asyncio.run(broker.submit_entry_order(plan))
            self.assertTrue(ok)
            self.assertEqual(len(ws_calls), 1)
            self.assertEqual(ws_calls[0]["method"], "order.place")
            self.assertEqual(ws_calls[0]["params"]["timeInForce"], "IOC")
            self.assertEqual(len(rest_calls), 1)
            self.assertTrue(broker.has_open_position("NVDAUSDT"))

            # Закрываем позицию и проверяем строгое None (null) в JSON-файле рантайма
            broker.on_price_tick("NVDAUSDT", 170.0)
            self.assertTrue(broker.submit_close_market("NVDAUSDT", reason="MANUAL_CLOSE"))
            saved = json.loads(store.symbol_path("slot1", "NVDAUSDT").read_text(encoding="utf-8"))
            self.assertFalse(saved["in_position"])
            self.assertIsNone(saved["qty"])
            self.assertIsNone(saved["entry_price"])
            self.assertIsNone(saved["side"])

    def test_paper_broker_enforces_ioc_price_cap_and_exits_on_trailing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = NewsRuntimeStateStore(Path(tmp))
            paper = PaperExecutionBroker(
                start_balance_usd=1000.0,
                taker_fee_rate=0.0005,
                slippage_rate=0.001,
                slot_id="paper1",
                exit_manager=self.exit_mgr,
                runtime_store=store,
            )
            paper.restore_and_sync(["NVDAUSDT"])
            paper.on_book_ticker(BookTickerTick("NVDAUSDT", 166.30, 50.0, 166.40, 50.0, 1000))

            # Слишком узкий cap -> IOC реалистично отклоняется
            plan_reject = OrderPlan("NVDAUSDT", "LONG", "LIMIT_IOC", 1.0, "1", 166.40, 166.45, "166.45", 163.90, None, 1000, 900.0, "e1", "mock", 0.5)
            self.assertFalse(asyncio.run(paper.submit_entry_order(plan_reject)))

            # Нормальный cap -> исполняется
            plan_ok = OrderPlan("NVDAUSDT", "LONG", "LIMIT_IOC", 1.0, "1", 166.40, 167.73, "167.73", 163.90, None, 1000, 900.0, "e2", "mock", 0.5)
            self.assertTrue(asyncio.run(paper.submit_entry_order(plan_ok)))
            self.assertTrue(paper.has_open_position("NVDAUSDT"))

            # Спайк +5% и откат > 2.5% -> TRAILING_STOP с профитом
            paper.on_book_ticker(BookTickerTick("NVDAUSDT", 175.00, 50.0, 175.10, 50.0, 5000))
            self.assertEqual(paper.check_virtual_triggers(now_ms=5000), [])
            paper.on_book_ticker(BookTickerTick("NVDAUSDT", 170.00, 50.0, 170.10, 50.0, 6000))
            closed = paper.check_virtual_triggers(now_ms=6000)
            self.assertEqual(len(closed), 1)
            self.assertEqual(closed[0].exit_reason, "TRAILING_STOP")
            self.assertGreater(closed[0].net_pnl_usd, 0.0)


if __name__ == "__main__":
    unittest.main()
