# Path: tests/test_delisting_lockfree.py
# Role: Юнит-тесты атомарного lock-free кэша антиделистера (warmup_once + блокировка ДО LLM и ДО ордера)

from __future__ import annotations

import asyncio
import dataclasses
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import BookTickerTick, ClassificationVerdict, NewsEvent, PrefilterMatch
from NewsBot.CORE.orchestrator import NewsTradingOrchestrator
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.MICROSTRUCTURE.precomputed_orders import PrecomputedOrderCache
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper
from NewsBot.SERVICES.delisting_detector import DelistingDetectorConfig, NewsDelistingDetector
from NewsPaper.CORE.paper_broker import PaperExecutionBroker

ROOT_DIR = Path(__file__).resolve().parent.parent


class _CountingClassifier(BaseNewsClassifier):
    engine_name = "counting"

    def __init__(self):
        self.calls = 0

    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        self.calls += 1
        return ClassificationVerdict(symbol.upper(), "LONG", 0.95, 9, False, "counting", match.event.recv_ts_ms, "ok")


class _DummyRuntime:
    def __init__(self, symbols: List[str]):
        self._symbols = symbols
        self.emergency_calls: List[str] = []

    def get_active_pool_symbols(self) -> List[str]:
        return list(self._symbols)

    def emergency_delist_symbol(self, symbol: str, reason: str = "DELISTING") -> Dict[str, Any]:
        self.emergency_calls.append(symbol)
        return {"symbol": symbol, "closed_positions": 0, "removed_from_slots": []}


class TestDelistingLockFree(unittest.TestCase):
    def test_warmup_once_populates_immutable_snapshot_and_blocks_before_llm(self) -> None:
        async def _run() -> None:
            bot_dir = ROOT_DIR / "NewsBot"
            app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
            passport = StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)
            dl_cfg = DelistingDetectorConfig.from_dict(app_cfg["delisting_detector"])

            now_sec = 1_764_000_000.0
            rt = _DummyRuntime(["WLFIUSDT", "NVDAUSDT"])
            # WLFIUSDT запланирован к делистингу через 2 дня (внутри delivery_horizon_sec = 90 дней, но > hard_close_sec = 4ч)
            instruments = [
                {"symbol": "WLFIUSDT", "status": "TRADING", "deliveryDate": int((now_sec + 48 * 3600) * 1000)},
                {"symbol": "NVDAUSDT", "status": "TRADING", "deliveryDate": int((now_sec + 365 * 86400) * 1000)},
            ]
            detector = NewsDelistingDetector(
                cfg=dl_cfg,
                runtime=rt,
                instruments_fetcher=lambda: instruments,
                cms_client=None,
                now_fn=lambda: now_sec,
            )

            snap = await detector.warmup_once()
            self.assertIn("WLFIUSDT", snap)
            self.assertNotIn("NVDAUSDT", snap)
            # Снапшот иммутабельный (MappingProxyType -> не допускает гонок записи)
            with self.assertRaises(TypeError):
                snap["NVDAUSDT"] = None  # type: ignore[index]

            with tempfile.TemporaryDirectory() as tmp:
                spec_mgr = SpecManager.from_cache_file(bot_dir / "CACHE" / "specifications.json")
                store = NewsRuntimeStateStore(Path(tmp) / "rt")
                broker = PaperExecutionBroker(
                    1000.0, 0.0005, 0.0002, "dl_test", ImpulseExitManager(passport.exit_management), store
                )
                mstate = RollingMarketState(120.0)
                t0 = int(now_sec * 1000)
                gate = MicrostructureGate(
                    dataclasses.replace(passport.microstructure_gate, orderbook_guards_enabled=False),
                    mstate,
                    now_ms_fn=lambda: t0,
                )
                cache = PrecomputedOrderCache(passport.capital, passport.entry_execution, passport.exit_management, spec_mgr)
                prefilter = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter, now_ms_fn=lambda: t0)
                clf = _CountingClassifier()
                orch = NewsTradingOrchestrator(
                    passport=passport,
                    prefilter=prefilter,
                    classifier=clf,
                    market_state=mstate,
                    gate=gate,
                    order_cache=cache,
                    broker=broker,
                    delisting_lookup=detector.get_delisting_block,
                    now_ms_fn=lambda: t0,
                )
                orch.on_book_ticker(BookTickerTick("WLFIUSDT", 0.02, 100000.0, 0.0201, 100000.0, t0))
                orch.on_book_ticker(BookTickerTick("NVDAUSDT", 140.0, 100.0, 140.05, 100.0, t0))

                # 1. Сигнал по WLFIUSDT (в кэше делистинга) рубится ДО LLM (clf.calls == 0)!
                ev_wlfi = NewsEvent("dl1", "tree_news", "Tree", "WLFI Binance partnership announced", "", None, t0, t0 + 10)
                out_wlfi = await orch.process_news_event(ev_wlfi)
                self.assertEqual(out_wlfi.status, "BLOCKED_DELISTING")
                self.assertEqual(clf.calls, 0)

                # 2. Сигнал по NVDAUSDT (чистая монета) проходит свободно!
                ev_nvda = NewsEvent("dl2", "tree_news", "Tree", "Nvidia Jensen Huang reinstated as CEO", "", None, t0, t0 + 10)
                out_nvda = await orch.process_news_event(ev_nvda)
                self.assertEqual(out_nvda.status, "EXECUTED")
                self.assertEqual(clf.calls, 1)

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
