# Path: tests/test_restore_and_manual_close.py
# Role: Юнит-тесты ресторации боевого бота из CFG/runtime после перезапуска и чувствительности к ручному закрытию на бирже

from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List

from API.BINANCE.rest_client import BinanceFuturesConfig
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import BookTickerTick, OpenPosition
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.EXECUTION.binance_broker import BinanceFuturesProdBroker
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore, default_symbol_runtime
from NewsBot.MICROSTRUCTURE.atr_calculator import AtrStopCalculator
from NewsBot.SERVICES.position_reconciler import PositionReconcileConfig, PositionReconciliationService

ROOT_DIR = Path(__file__).resolve().parent.parent


class _FakeRestClient:
    def __init__(self, positions: List[Dict[str, Any]], close_error: Exception | None = None):
        self.positions = positions
        self.close_error = close_error

    def fetch_account_info(self) -> Dict[str, Any]:
        return {"positions": list(self.positions)}

    def place_hedge_market_order(self, symbol: str, side: str, position_side: str, qty: float) -> Dict[str, Any]:
        if self.close_error is not None:
            raise self.close_error
        return {"avgPrice": "150.0", "executedQty": str(qty), "status": "FILLED"}


class TestRestoreAndManualClose(unittest.TestCase):
    def setUp(self) -> None:
        self.bot_dir = ROOT_DIR / "NewsBot"
        self.app_cfg = StrictConfigLoader.read_json(self.bot_dir / "CFG" / "app.json")
        self.passport = StrictConfigLoader.load_primary_slot_passport(self.bot_dir, self.app_cfg)
        self.spec_mgr = SpecManager.from_cache_file(self.bot_dir / "CACHE" / "specifications.json")
        self.bf_cfg = BinanceFuturesConfig.from_dict(
            {**self.app_cfg["binance_futures"], "dry_run": False, "use_ws_order_api": False}
        )

    def test_restart_restores_all_fields_and_clears_offline_manual_close_to_default(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = NewsRuntimeStateStore(Path(tmp) / "CFG" / "runtime")
            # До рестарта было 2 позиции в CFG/runtime: NVDAUSDT (осталась на бирже) и TSLAUSDT (закрыта руками оффлайн)
            nvda_pos = OpenPosition(
                symbol="NVDAUSDT", side="LONG", qty=1.5, entry_price=140.0, entry_ts_ms=1_000_000,
                stop_loss=136.0, take_profit=None, peak_price=148.0, trailing_active=True,
                max_hold_deadline_ms=1_900_000, entry_fee_usd=0.105, source_event_id="ev1",
                source_feed="tree_news", peak_ts_ms=1_050_000, breakeven_locked=True,
                peak_volume_usd=250_000.0, entry_atr=2.0,
            )
            tsla_pos = OpenPosition(
                symbol="TSLAUSDT", side="SHORT", qty=0.5, entry_price=360.0, entry_ts_ms=1_000_000,
                stop_loss=365.0, take_profit=None, peak_price=358.0, trailing_active=False,
                max_hold_deadline_ms=1_900_000, entry_fee_usd=0.09,
            )
            store.save_symbol_position("news_impulse_main", "NVDAUSDT", nvda_pos)
            store.save_symbol_position("news_impulse_main", "TSLAUSDT", tsla_pos)

            # На бирже осталась ТОЛЬКО NVDAUSDT (TSLAUSDT закрыли руками пока бот был выключен)
            fake_rest = _FakeRestClient(
                positions=[{"symbol": "NVDAUSDT", "positionAmt": "1.5", "positionSide": "LONG", "entryPrice": "140.0"}]
            )
            alerts: List[str] = []
            stop_calc = AtrStopCalculator(self.passport.stop_loss, self.spec_mgr)
            stop_calc.set_atr("NVDAUSDT", 2.0)

            broker = BinanceFuturesProdBroker(
                cfg=self.bf_cfg,
                spec_manager=self.spec_mgr,
                rest_client=fake_rest,  # type: ignore[arg-type]
                exit_manager=ImpulseExitManager(self.passport.exit_management),
                stop_calc=stop_calc,
                start_balance_usd=1000.0,
                slot_id="news_impulse_main",
                runtime_store=store,
                on_trade_event=alerts.append,
            )
            restored_cnt = broker.restore_and_sync(["NVDAUSDT", "TSLAUSDT"])
            self.assertEqual(restored_cnt, 1)
            self.assertTrue(broker.has_open_position("NVDAUSDT"))
            self.assertFalse(broker.has_open_position("TSLAUSDT"))

            # Проверяем сохранение ВСЕХ 5-слойных полей у восстановленной NVDAUSDT
            r_nvda = broker.get_open_position("NVDAUSDT")
            assert r_nvda is not None
            self.assertEqual(r_nvda.peak_price, 148.0)
            self.assertEqual(r_nvda.peak_ts_ms, 1_050_000)
            self.assertTrue(r_nvda.breakeven_locked)
            self.assertTrue(r_nvda.trailing_active)
            self.assertEqual(r_nvda.entry_atr, 2.0)
            self.assertEqual(r_nvda.max_hold_deadline_ms, 1_900_000)

            # Проверяем, что TSLAUSDT сброшена в чистую дефолтную структуру (in_position=False, все поля=None)
            tsla_disk = json.loads(store.symbol_path("news_impulse_main", "TSLAUSDT").read_text(encoding="utf-8"))
            self.assertEqual(tsla_disk, default_symbol_runtime("TSLAUSDT", "news_impulse_main"))
            self.assertTrue(any("MANUAL EXTERNAL CLOSE" in a and "TSLAUSDT" in a for a in alerts))

    def test_live_reconciliation_detects_manual_close_and_partial_reduce_and_2022_race(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = NewsRuntimeStateStore(Path(tmp) / "CFG" / "runtime")
            fake_rest = _FakeRestClient(
                positions=[{"symbol": "NVDAUSDT", "positionAmt": "2.0", "positionSide": "LONG", "entryPrice": "150.0"}]
            )
            alerts: List[str] = []
            stop_calc = AtrStopCalculator(self.passport.stop_loss, self.spec_mgr)
            stop_calc.set_atr("NVDAUSDT", 2.0)

            broker = BinanceFuturesProdBroker(
                cfg=self.bf_cfg,
                spec_manager=self.spec_mgr,
                rest_client=fake_rest,  # type: ignore[arg-type]
                exit_manager=ImpulseExitManager(self.passport.exit_management),
                stop_calc=stop_calc,
                start_balance_usd=1000.0,
                slot_id="news_impulse_main",
                runtime_store=store,
                on_trade_event=alerts.append,
            )
            broker.on_book_ticker(BookTickerTick("NVDAUSDT", 152.0, 50.0, 152.1, 50.0, 2_000_000))
            broker.restore_and_sync(["NVDAUSDT"])
            self.assertTrue(broker.has_open_position("NVDAUSDT"))

            # 1. Трейдер руками сократил позицию на бирже с 2.0 до 1.0 -> qty синхронизируется
            fake_rest.positions = [{"symbol": "NVDAUSDT", "positionAmt": "1.0", "positionSide": "LONG", "entryPrice": "150.0"}]
            s1 = broker.reconcile_live_positions(["NVDAUSDT"])
            self.assertEqual(s1["qty_synced"], ["NVDAUSDT"])
            pos_mid = broker.get_open_position("NVDAUSDT")
            assert pos_mid is not None
            self.assertAlmostEqual(pos_mid.qty, 1.0)

            # 2. Трейдер руками закрыл позицию на бирже полностью -> PositionReconciliationService чистит до дефолта!
            fake_rest.positions = []
            slot_stub = type("Slot", (), {"slot_id": "news_impulse_main", "broker": broker, "passport": self.passport})()
            svc = PositionReconciliationService(
                PositionReconcileConfig(enabled=True, active_poll_interval_sec=5.0, idle_poll_interval_sec=30.0, notify_telegram=True),
                slots=[slot_stub],
            )
            changes = asyncio.run(svc.reconcile_once())
            self.assertEqual(changes, 1)
            self.assertFalse(broker.has_open_position("NVDAUSDT"))
            nvda_disk = json.loads(store.symbol_path("news_impulse_main", "NVDAUSDT").read_text(encoding="utf-8"))
            self.assertEqual(nvda_disk, default_symbol_runtime("NVDAUSDT", "news_impulse_main"))
            self.assertTrue(any("MANUAL EXTERNAL CLOSE" in a for a in alerts))

            # 3. Гонка -2022 ReduceOnly при попытке закрыть уже закрытую руками позицию -> чистый сброс без падения
            fake_rest.positions = [{"symbol": "NVDAUSDT", "positionAmt": "1.0", "positionSide": "LONG", "entryPrice": "150.0"}]
            broker.reconcile_live_positions(["NVDAUSDT"])
            self.assertTrue(broker.has_open_position("NVDAUSDT"))
            fake_rest.close_error = RuntimeError('Binance API HTTP 400: {"code":-2022,"msg":"ReduceOnly Order is rejected."}')
            ok = broker.submit_close_market("NVDAUSDT", reason="STOP_LOSS")
            self.assertTrue(ok)
            self.assertFalse(broker.has_open_position("NVDAUSDT"))
            nvda_disk2 = json.loads(store.symbol_path("news_impulse_main", "NVDAUSDT").read_text(encoding="utf-8"))
            self.assertEqual(nvda_disk2, default_symbol_runtime("NVDAUSDT", "news_impulse_main"))


if __name__ == "__main__":
    unittest.main()
