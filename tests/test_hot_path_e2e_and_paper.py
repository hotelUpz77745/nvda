# Path: tests/test_hot_path_e2e_and_paper.py
# Role: Сквозной E2E-тест Hot Path от входящей новости до исполнения и выхода в NewsPaper

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path

from NewsBot.CLASSIFIER.classifier_factory import ClassifierFactory
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import BookTickerTick, NewsEvent
from NewsBot.CORE.orchestrator import NewsTradingOrchestrator
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore
from NewsBot.MICROSTRUCTURE.atr_calculator import AtrStopCalculator
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.MICROSTRUCTURE.precomputed_orders import PrecomputedOrderCache
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper
from NewsPaper.CORE.paper_broker import PaperExecutionBroker

ROOT_DIR = Path(__file__).resolve().parent.parent


class TestHotPathE2EAndPaper(unittest.TestCase):
    def test_full_nvda_huang_impulse_pipeline(self) -> None:
        paper_app = StrictConfigLoader.read_json(ROOT_DIR / "NewsPaper" / "CFG" / "app.json")
        slot_cfg = paper_app["active_strategies"]["news_impulse_paper"]
        passport = StrictConfigLoader.load_strategy_passport(
            ROOT_DIR / "NewsBot" / "CFG" / "strategies" / slot_cfg["passport"],
            slot_cfg=slot_cfg,
            slot_id="news_impulse_paper",
        )
        spec_mgr = SpecManager.from_cache_file(ROOT_DIR / "NewsBot" / "CACHE" / "specifications.json")
        now = [1_764_201_600_000]
        telemetry_events = []

        class _FakePub:
            def publish(self, topic, payload):
                telemetry_events.append((topic, payload))

        with tempfile.TemporaryDirectory() as tmp:
            store = NewsRuntimeStateStore(Path(tmp))
            exit_mgr = ImpulseExitManager(passport.exit_management)
            broker = PaperExecutionBroker(
                start_balance_usd=passport.capital.start_balance_usd,
                taker_fee_rate=float(paper_app["paper_execution"]["taker_fee_rate"]),
                slippage_rate=float(paper_app["paper_execution"]["slippage_rate"]),
                slot_id=passport.strategy_id,
                exit_manager=exit_mgr,
                runtime_store=store,
            )
            broker.restore_and_sync(passport.symbols)

            market_state = RollingMarketState(passport.microstructure_gate.rolling_history_sec)
            gate = MicrostructureGate(passport.microstructure_gate, market_state, now_ms_fn=lambda: now[0])
            stop_calc = AtrStopCalculator(passport.stop_loss, spec_mgr)
            stop_calc.set_atr("NVDAUSDT", 1.20)
            order_cache = PrecomputedOrderCache(
                passport.capital,
                passport.entry_execution,
                passport.exit_management,
                spec_mgr,
                stop_calc=stop_calc,
            )
            prefilter = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter, now_ms_fn=lambda: now[0])
            classifier = ClassifierFactory.create(passport.classifier)

            orch = NewsTradingOrchestrator(
                passport=passport,
                prefilter=prefilter,
                classifier=classifier,
                market_state=market_state,
                gate=gate,
                order_cache=order_cache,
                broker=broker,
                telemetry_publisher=_FakePub(),
                now_ms_fn=lambda: now[0],
            )

            # 1. Прогреваем живой стакан NVDAUSDT
            orch.on_book_ticker(BookTickerTick("NVDAUSDT", 134.95, 100.0, 135.00, 100.0, now[0] - 1000))
            orch.on_book_ticker(BookTickerTick("NVDAUSDT", 135.10, 100.0, 135.15, 100.0, now[0]))

            # 2. Прилетает новость о возвращении Дженсена Хуанга
            ev = NewsEvent(
                event_id="nvda_huang_1",
                source="tree_news",
                author="Bloomberg",
                title="BREAKING: Nvidia reinstates Jensen Huang as CEO",
                body="Board votes unanimously to bring back Jensen Huang immediately.",
                url="https://bloomberg.com/nvda-huang",
                source_ts_ms=now[0] - 120,
                recv_ts_ms=now[0] - 5,
            )
            outcome = asyncio.run(orch.process_news_event(ev))
            self.assertEqual(outcome.status, "EXECUTED")
            self.assertEqual(outcome.symbol, "NVDAUSDT")
            self.assertEqual(outcome.side, "LONG")
            self.assertTrue(broker.has_open_position("NVDAUSDT"))
            self.assertTrue(any(t == "news.execution" for t, _ in telemetry_events))

            # 3. Импульс +23% до 166.36 -> откат -> фиксация профита трейлингом
            now[0] += 30_000
            orch.on_book_ticker(BookTickerTick("NVDAUSDT", 166.30, 100.0, 166.40, 100.0, now[0]))
            self.assertEqual(broker.check_virtual_triggers(now_ms=now[0]), [])

            now[0] += 10_000
            orch.on_book_ticker(BookTickerTick("NVDAUSDT", 159.00, 100.0, 159.10, 100.0, now[0]))
            closed = broker.check_virtual_triggers(now_ms=now[0])
            self.assertEqual(len(closed), 1)
            self.assertEqual(closed[0].exit_reason, "TRAILING_STOP")
            # При сайзе $20 (+17.5% движения) чистый профит > $3.0
            self.assertGreater(closed[0].net_pnl_usd, 3.0)


if __name__ == "__main__":
    unittest.main()
