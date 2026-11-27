# Path: tests/test_price_daemon_and_user_stream.py
# Role: Тесты 20мс общего демона цен, ERROR при тишине > 60с, User Data Stream ACCOUNT_UPDATE и Fail-Fast валидации PROD

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from API.BINANCE.rest_client import BinanceFuturesConfig
from API.BINANCE.ws_position_stream import BinanceAccountPositionParser, BinanceFuturesPositionStream
from API.IPC.market_hub import CrossProcessMarketHub
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import BookTickerTick
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.CORE.startup_validator import StartupKeyValidator
from NewsBot.EXECUTION.binance_broker import BinanceFuturesProdBroker
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore, default_symbol_runtime
from NewsBot.MICROSTRUCTURE.atr_calculator import AtrStopCalculator
from NewsBot.SERVICES.stale_tick_fallback import StaleTickFallbackConfig, StaleTickRestFallback

ROOT_DIR = Path(__file__).resolve().parent.parent


class _FakeRest:
    def fetch_account_info(self):
        return {"positions": []}


class TestPriceDaemonAndUserStream(unittest.TestCase):
    def test_20ms_shared_price_daemon_snapshot_and_preload(self) -> None:
        async def _scenario() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                lock_file = Path(tmp) / "m.lock"

                async def _fake_upstream(syms, on_book, on_trade, stop_ev):
                    await on_book(BookTickerTick("NVDAUSDT", 150.0, 10.0, 150.2, 10.0, 1000))
                    await stop_ev.wait()

                hub = CrossProcessMarketHub(
                    local_symbols=["NVDAUSDT"],
                    peer_config_paths=[],
                    lock_file=lock_file,
                    host="127.0.0.1",
                    port=48941,
                    snapshot_interval_ms=20,
                    initial_prices_fetcher=lambda syms: {"NVDAUSDT": 149.5},
                    upstream_runner=_fake_upstream,
                )
                seen = []

                async def _on_b(t):
                    seen.append(t.mid_price)

                task = asyncio.create_task(hub.run(on_book=_on_b))
                await asyncio.wait_for(hub.ready.wait(), timeout=3.0)
                await asyncio.sleep(0.08)
                snap = hub.get_price_snapshot()
                self.assertIn("NVDAUSDT", snap)
                self.assertGreaterEqual(hub.snapshot_seq, 2)
                self.assertAlmostEqual(snap["NVDAUSDT"][0], 150.1, places=2)
                hub.stop()
                await asyncio.wait_for(task, timeout=3.0)

        asyncio.run(_scenario())

    def test_stale_tick_logs_error_after_60s_even_when_rest_fallback_runs(self) -> None:
        clock = [100.0]

        class _FakeBroker:
            def __init__(self):
                self.ticks = []

            def get_all_open_positions(self):
                return {}

            def has_open_position(self, s):
                return False

            def on_price_tick(self, sym, px, ts):
                self.ticks.append((sym, px))

        broker = _FakeBroker()
        slot = type("Slot", (), {"broker": broker, "passport": type("P", (), {"symbols": ("NVDAUSDT",)})()})()
        rt = type("Rt", (), {"slots": [slot]})()

        svc = StaleTickRestFallback(
            cfg=StaleTickFallbackConfig(
                enabled=True,
                stale_threshold_sec=20.0,
                stream_silence_error_sec=60.0,
                poll_interval_sec=5.0,
                open_positions_only=False,
            ),
            runtime=rt,
            prices_fetcher=lambda syms: {s: 151.0 for s in syms},
            now_fn=lambda: clock[0],
        )
        svc.record_tick("NVDAUSDT")

        # Через 25с: REST fallback подтягивает цену, но ERROR ещё нет (< 60с)
        clock[0] = 125.0
        asyncio.run(svc.check_once())
        self.assertEqual(svc.fallback_fetches, 1)
        self.assertEqual(svc.stream_silence_errors, 0)

        # Через 65с: даже несмотря на предыдущий REST fallback, живой стрим молчит >= 60с -> ОБЯЗАТЕЛЬНЫЙ ERROR!
        clock[0] = 165.0
        asyncio.run(svc.check_once())
        self.assertEqual(svc.stream_silence_errors, 1)
        self.assertEqual(svc.fallback_fetches, 2)

    def test_user_data_stream_account_update_clears_runtime_on_manual_close(self) -> None:
        parser = BinanceAccountPositionParser(target_symbols=["NVDAUSDT"])
        ev_open = {"e": "ACCOUNT_UPDATE", "a": {"P": [{"s": "NVDAUSDT", "pa": "2.0", "ep": "150.0", "ps": "LONG"}]}}
        ev_close = {"e": "ACCOUNT_UPDATE", "a": {"P": [{"s": "NVDAUSDT", "pa": "0", "ep": "0", "ps": "LONG"}]}}
        self.assertEqual(parser.parse_event(ev_open), [("NVDAUSDT", "LONG", 2.0, 150.0)])
        self.assertEqual(parser.parse_event(ev_close), [("NVDAUSDT", "LONG", 0.0, 0.0)])

        bot_dir = ROOT_DIR / "NewsBot"
        app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
        passport = StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)
        spec_mgr = SpecManager.from_cache_file(bot_dir / "CACHE" / "specifications.json")
        bf_cfg = BinanceFuturesConfig.from_dict({**app_cfg["binance_futures"], "use_ws_order_api": False})

        with tempfile.TemporaryDirectory() as tmp:
            store = NewsRuntimeStateStore(Path(tmp) / "CFG" / "runtime")
            stop_calc = AtrStopCalculator(passport.stop_loss, spec_mgr)
            stop_calc.set_atr("NVDAUSDT", 2.0)
            alerts = []
            broker = BinanceFuturesProdBroker(
                cfg=bf_cfg,
                spec_manager=spec_mgr,
                rest_client=_FakeRest(),  # type: ignore[arg-type]
                exit_manager=ImpulseExitManager(passport.exit_management),
                stop_calc=stop_calc,
                start_balance_usd=1000.0,
                slot_id="news_impulse_main",
                runtime_store=store,
                on_trade_event=alerts.append,
            )
            pos_stream = BinanceFuturesPositionStream(
                api_key_name="BINANCE_API_KEY",
                target_symbols=["NVDAUSDT"],
                on_position_update=broker.on_account_position_update,
                api_key="test_key",
            )
            asyncio.run(pos_stream.dispatch_payload(ev_open))
            self.assertTrue(broker.has_open_position("NVDAUSDT"))

            # Ручное закрытие на бирже прилетает по ACCOUNT_UPDATE -> мгновенный сброс CFG/runtime в чистый дефолт!
            asyncio.run(pos_stream.dispatch_payload(ev_close))
            self.assertFalse(broker.has_open_position("NVDAUSDT"))
            disk = json.loads(store.symbol_path("news_impulse_main", "NVDAUSDT").read_text(encoding="utf-8"))
            self.assertEqual(disk, default_symbol_runtime("NVDAUSDT", "news_impulse_main"))
            self.assertTrue(any("MANUAL EXTERNAL CLOSE" in a for a in alerts))

    def test_tiered_passports_and_prod_fail_fast_startup_validator(self) -> None:
        bot_dir = ROOT_DIR / "NewsBot"
        app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
        slot_cfg = app_cfg["active_strategies"]["news_impulse_main"]

        for fname, tier in (
            ("impulse_paper_v1.json", "PAPER"),
            ("impulse_prod_min_v1.json", "PROD_MIN"),
            ("impulse_prod_pro_v1.json", "PROD_PRO"),
            ("impulse_prod_ai_v1.json", "PROD_AI"),
        ):
            pp = StrictConfigLoader.load_strategy_passport(
                bot_dir / "CFG" / "strategies" / fname, slot_cfg=slot_cfg, slot_id="news_impulse_main"
            )
            self.assertEqual(pp.passport_tier, tier)
            self.assertTrue(len(pp.required_env_keys) >= 2)

        # PROD Fail-Fast: без TG_TOKEN_PROD или с example.com обязан упасть RuntimeError на старте!
        pp_min = StrictConfigLoader.load_strategy_passport(
            bot_dir / "CFG" / "strategies" / "impulse_prod_min_v1.json", slot_cfg=slot_cfg, slot_id="news_impulse_main"
        )
        slot_stub = type("Slot", (), {"slot_id": "news_impulse_main", "passport": pp_min})()
        with mock.patch.dict(os.environ, {"BINANCE_API_KEY": "real_k", "BINANCE_API_SECRET": "real_s", "TG_TOKEN_PROD": "PUT_TOKEN", "SEC_EDGAR_USER_AGENT": "Bot contact@example.com"}, clear=False):
            with self.assertRaises(RuntimeError):
                StartupKeyValidator.validate_prod_or_raise(app_cfg, [slot_stub])

        with mock.patch.dict(os.environ, {"BINANCE_API_KEY": "real_k", "BINANCE_API_SECRET": "real_s", "TG_TOKEN_PROD": "12345:REAL_TG", "SEC_EDGAR_USER_AGENT": "MyBot/1.0 real@gmail.com"}, clear=False):
            StartupKeyValidator.validate_prod_or_raise(app_cfg, [slot_stub])


if __name__ == "__main__":
    unittest.main()
