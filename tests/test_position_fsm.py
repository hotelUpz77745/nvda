# Path: tests/test_position_fsm.py
# Role: Юнит-тесты Position FSM (in_pending_position / in_position, нулевые дедлоки, параллельный HEDGE-переворот)

from __future__ import annotations

import asyncio
import dataclasses
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from API.BINANCE.rest_client import BinanceFuturesConfig, BinanceFuturesRestClient
from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import (
    BookTickerTick,
    ClassificationVerdict,
    NewsEvent,
    OrderPlan,
    PrefilterMatch,
    SideType,
)
from NewsBot.CORE.orchestrator import NewsTradingOrchestrator
from NewsBot.CORE.position_fsm import PositionFsmManager
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.EXECUTION.binance_broker import BinanceFuturesProdBroker
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.MICROSTRUCTURE.precomputed_orders import PrecomputedOrderCache
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper
from NewsPaper.CORE.paper_broker import PaperExecutionBroker

ROOT_DIR = Path(__file__).resolve().parent.parent


class _StubClassifier(BaseNewsClassifier):
    engine_name = "stub"

    def __init__(self, side_fn):
        self._side_fn = side_fn
        self.calls = 0

    async def classify(self, match: PrefilterMatch, symbol: str) -> ClassificationVerdict:
        self.calls += 1
        side = self._side_fn(match.event)
        return ClassificationVerdict(
            symbol=symbol.upper(),
            side=side,
            confidence_ratio=0.92,
            impact_score=9,
            is_rumor=False,
            engine="stub",
            classify_ts_ms=match.event.recv_ts_ms + 5,
            reason="stub_verdict",
        )


class _SlowPaperBroker(PaperExecutionBroker):
    """Бумажный брокер с искусственной задержкой I/O для проверки конкурентных дублей и отсутствия дедлоков."""

    def __init__(self, delay_by_sym: Dict[str, float], **kwargs):
        super().__init__(**kwargs)
        self.delay_by_sym = delay_by_sym
        self.entry_attempts: List[Tuple[str, SideType]] = []
        self.should_fail_open = False
        self.should_raise_open = False

    async def submit_entry_order(self, plan: OrderPlan) -> bool:
        self.entry_attempts.append((plan.symbol, plan.side))
        delay = self.delay_by_sym.get(plan.symbol.upper(), 0.0)
        if delay > 0.0:
            await asyncio.sleep(delay)
        if self.should_raise_open:
            raise RuntimeError("simulated_exchange_network_error")
        if self.should_fail_open:
            return False
        return await super().submit_entry_order(plan)


class TestPositionFsm(unittest.TestCase):
    def _build_env(self, tmp_dir: Path, clock_box: List[int], delay_by_sym: Optional[Dict[str, float]] = None, side_fn=None):
        bot_dir = ROOT_DIR / "NewsBot"
        app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
        passport = StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)
        passport = dataclasses.replace(
            passport,
            microstructure_gate=dataclasses.replace(
                passport.microstructure_gate,
                orderbook_guards_enabled=False,
                in_position_llm_cooldown_sec=300.0,
                opposite_flip_min_hold_sec=300.0,
                post_entry_hard_cooldown_sec=300.0,
            ),
        )
        spec_mgr = SpecManager.from_cache_file(bot_dir / "CACHE" / "specifications.json")
        store = NewsRuntimeStateStore(tmp_dir / "runtime")
        exit_mgr = ImpulseExitManager(passport.exit_management)
        broker = _SlowPaperBroker(
            delay_by_sym=delay_by_sym or {},
            start_balance_usd=1000.0,
            taker_fee_rate=0.0005,
            slippage_rate=0.0002,
            slot_id="fsm_test",
            exit_manager=exit_mgr,
            runtime_store=store,
        )
        mstate = RollingMarketState(120.0)
        gate = MicrostructureGate(passport.microstructure_gate, mstate, now_ms_fn=lambda: clock_box[0])
        cache = PrecomputedOrderCache(passport.capital, passport.entry_execution, passport.exit_management, spec_mgr)
        prefilter = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter, now_ms_fn=lambda: clock_box[0])
        clf = _StubClassifier(side_fn or (lambda ev: "LONG" if "listing" in ev.title.lower() or "reinstated" in ev.title.lower() else "SHORT"))
        fsm = PositionFsmManager(slot_id="fsm_test", pending_timeout_sec=15.0, now_ms_fn=lambda: clock_box[0])
        orch = NewsTradingOrchestrator(
            passport=passport,
            prefilter=prefilter,
            classifier=clf,
            market_state=mstate,
            gate=gate,
            order_cache=cache,
            broker=broker,
            fsm=fsm,
            now_ms_fn=lambda: clock_box[0],
        )
        return orch, broker, fsm, clf

    def test_concurrent_duplicate_signals_blocked_by_in_pending_position(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                t0 = 1_764_000_000_000
                clock = [t0]
                orch, broker, fsm, _ = self._build_env(Path(tmp), clock, delay_by_sym={"WLFIUSDT": 0.05})
                orch.on_book_ticker(BookTickerTick("WLFIUSDT", 0.02000, 500000.0, 0.02001, 500000.0, t0))

                events = [
                    NewsEvent(f"dup_{i}", "tree_news", "Tree", f"WLFI Binance listing announced now #{i}", "", None, t0, t0 + 10)
                    for i in range(5)
                ]
                outcomes = await asyncio.gather(*(orch.process_news_event(ev) for ev in events))
                executed = [o for o in outcomes if o.status == "EXECUTED"]
                self.assertEqual(len(executed), 1)
                self.assertEqual(len(broker.entry_attempts), 1)
                st = fsm.get_state("WLFIUSDT")
                self.assertTrue(st.in_position)
                self.assertFalse(st.in_pending_position)
                self.assertEqual(st.stage, "IN_POSITION")
                self.assertEqual(st.active_side, "LONG")

        asyncio.run(_run())

    def test_no_deadlock_slow_symbol_never_blocks_other_symbol(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                t0 = 1_764_000_000_000
                clock = [t0]
                orch, _broker, fsm, _ = self._build_env(
                    Path(tmp), clock, delay_by_sym={"NVDAUSDT": 0.12, "WLFIUSDT": 0.0}
                )
                orch.on_book_ticker(BookTickerTick("NVDAUSDT", 140.0, 100.0, 140.05, 100.0, t0))
                orch.on_book_ticker(BookTickerTick("WLFIUSDT", 0.02000, 500000.0, 0.02001, 500000.0, t0))

                ev_nvda = NewsEvent("slow1", "tree_news", "Tree", "Nvidia Jensen Huang reinstated as CEO", "", None, t0, t0 + 10)
                ev_wlfi = NewsEvent("fast1", "tree_news", "Tree", "WLFI Binance listing confirmed", "", None, t0, t0 + 10)

                done_order: List[str] = []

                async def _tracked(ev: NewsEvent):
                    out = await orch.process_news_event(ev)
                    done_order.append(out.symbol or "")
                    return out

                o1, o2 = await asyncio.gather(_tracked(ev_nvda), _tracked(ev_wlfi))
                self.assertEqual(o1.status, "EXECUTED")
                self.assertEqual(o2.status, "EXECUTED")
                # WLFIUSDT завершился первым, пока NVDAUSDT ждал 120мс I/O -> лока на других символах нет!
                self.assertEqual(done_order[0], "WLFIUSDT")
                self.assertEqual(fsm.occupied_slots_count(), 2)

        asyncio.run(_run())

    def test_open_reject_and_exception_rollback_fsm_to_flat(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                t0 = 1_764_000_000_000
                clock = [t0]
                orch, broker, fsm, _ = self._build_env(Path(tmp), clock)
                orch.on_book_ticker(BookTickerTick("WLFIUSDT", 0.02000, 500000.0, 0.02001, 500000.0, t0))

                broker.should_fail_open = True
                ev1 = NewsEvent("rej1", "tree_news", "Tree", "WLFI Binance listing confirmed", "", None, t0, t0 + 10)
                o1 = await orch.process_news_event(ev1)
                self.assertEqual(o1.status, "ORDER_NOT_FILLED")
                self.assertFalse(fsm.is_pending("WLFIUSDT"))
                self.assertFalse(fsm.is_in_position("WLFIUSDT"))
                self.assertEqual(fsm.get_state("WLFIUSDT").stage, "FLAT")

                broker.should_fail_open = False
                broker.should_raise_open = True
                ev2 = NewsEvent("err1", "tree_news", "Tree", "WLFI Coinbase listing confirmed", "", None, t0 + 1000, t0 + 1010)
                with self.assertRaises(RuntimeError):
                    await orch.process_news_event(ev2)
                self.assertFalse(fsm.is_pending("WLFIUSDT"))
                self.assertFalse(fsm.is_in_position("WLFIUSDT"))
                self.assertEqual(fsm.get_state("WLFIUSDT").stage, "FLAT")

        asyncio.run(_run())

    def test_parallel_hedge_flip_paper_respects_min_hold_and_executes_after_cooldown(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                t0 = 1_764_000_000_000
                clock = [t0]
                orch, broker, fsm, _ = self._build_env(Path(tmp), clock)
                orch.on_book_ticker(BookTickerTick("WLFIUSDT", 0.02000, 500000.0, 0.02001, 500000.0, t0))

                # 1. Вход в LONG
                ev_open = NewsEvent("op1", "tree_news", "Tree", "WLFI Binance listing confirmed", "", None, t0, t0 + 10)
                o1 = await orch.process_news_event(ev_open)
                self.assertEqual(o1.status, "EXECUTED")
                self.assertEqual(fsm.get_active_side("WLFIUSDT"), "LONG")

                # 2. Через 60с (< 300с щит открытой позиции) противоположная новость режется ДО LLM
                clock[0] = t0 + 60_000
                orch.on_book_ticker(BookTickerTick("WLFIUSDT", 0.02010, 500000.0, 0.02011, 500000.0, clock[0]))
                ev_early_opp = NewsEvent("opp_early", "tree_news", "Tree", "WLFI protocol exploit and USD1 depeg", "", None, clock[0], clock[0] + 10)
                o2 = await orch.process_news_event(ev_early_opp)
                self.assertEqual(o2.status, "DROPPED_COOLDOWN")
                self.assertEqual(fsm.get_active_side("WLFIUSDT"), "LONG")

                # 3. Через 320с (> 300с) приходит подтверждённая АНТИНОВОСТЬ -> параллельный HEDGE-переворот LONG -> SHORT!
                clock[0] = t0 + 320_000
                orch.on_book_ticker(BookTickerTick("WLFIUSDT", 0.02005, 500000.0, 0.02006, 500000.0, clock[0]))
                ev_opp = NewsEvent("opp_real", "tree_news", "Tree", "WLFI protocol hack and USD1 depeg confirmed", "", None, clock[0], clock[0] + 10)
                o3 = await orch.process_news_event(ev_opp)
                self.assertEqual(o3.status, "EXECUTED")
                self.assertEqual(orch.stats["hedge_flips"], 1)
                self.assertEqual(fsm.get_active_side("WLFIUSDT"), "SHORT")
                self.assertEqual(broker.get_open_position_side("WLFIUSDT"), "SHORT")
                self.assertFalse(fsm.is_pending("WLFIUSDT"))

        asyncio.run(_run())

    def test_prod_broker_parallel_hedge_flip_runs_close_and_open_concurrently(self) -> None:
        async def _run() -> None:
            bot_dir = ROOT_DIR / "NewsBot"
            app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
            passport = StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)
            bf_cfg = BinanceFuturesConfig.from_dict(app_cfg["binance_futures"])
            bf_cfg = dataclasses.replace(bf_cfg, use_ws_order_api=False, rest_keepalive_enabled=False)
            spec_mgr = SpecManager.from_cache_file(bot_dir / "CACHE" / "specifications.json")

            active_in_flight = 0
            max_concurrent = 0
            sent_legs: List[Tuple[str, str]] = []

            async def _fake_async_transport(method: str, url: str, headers: Dict[str, str], params: Any, timeout: float):
                nonlocal active_in_flight, max_concurrent
                active_in_flight += 1
                max_concurrent = max(max_concurrent, active_in_flight)
                sent_legs.append((str(params["side"]), str(params["positionSide"])))
                await asyncio.sleep(0.03)
                active_in_flight -= 1
                return {"executedQty": str(params["quantity"]), "avgPrice": "0.0200", "status": "FILLED"}

            rest = BinanceFuturesRestClient(
                bf_cfg, "K", "S", api_key="k", api_secret="s", async_transport=_fake_async_transport
            )
            broker = BinanceFuturesProdBroker(
                cfg=bf_cfg,
                spec_manager=spec_mgr,
                rest_client=rest,
                exit_manager=ImpulseExitManager(passport.exit_management),
                start_balance_usd=1000.0,
                slot_id="prod_flip_test",
            )
            now_ms = int(time.time() * 1000)
            broker.on_book_ticker(BookTickerTick("WLFIUSDT", 0.0200, 100000.0, 0.0201, 100000.0, now_ms))
            open_long = OrderPlan("WLFIUSDT", "LONG", "MARKET", 1000.0, "1000", 0.0201, None, None, 0.019, None, now_ms, 900.0, "e1", "tree_news", 10.0, source_title="Open Long")
            self.assertTrue(await broker.submit_entry_order(open_long))
            sent_legs.clear()
            max_concurrent = 0

            open_short = OrderPlan("WLFIUSDT", "SHORT", "MARKET", 1000.0, "1000", 0.0200, None, None, 0.021, None, now_ms + 400_000, 900.0, "e2", "tree_news", 12.0, source_title="Flip Short")
            close_ok, open_ok = await broker.submit_parallel_hedge_flip("WLFIUSDT", "LONG", open_short, close_reason="OPPOSITE_NEWS")
            self.assertTrue(close_ok)
            self.assertTrue(open_ok)
            # Обе HEDGE-ноги (SELL/LONG и SELL/SHORT) действительно выполнялись ПАРАЛЛЕЛЬНО!
            self.assertEqual(max_concurrent, 2)
            self.assertEqual(set(sent_legs), {("SELL", "LONG"), ("SELL", "SHORT")})
            self.assertEqual(broker.get_open_position_side("WLFIUSDT"), "SHORT")
            await rest.aclose()

        asyncio.run(_run())

    def test_stale_pending_watchdog_auto_recovers(self) -> None:
        async def _run() -> None:
            clock = [1_764_000_000_000]
            fsm = PositionFsmManager(slot_id="wd_test", pending_timeout_sec=10.0, now_ms_fn=lambda: clock[0])
            dec1 = await fsm.try_acquire_signal("NVDAUSDT", "LONG", "ev1", "tree", "t1", 3, True, 300.0, False, clock[0])
            self.assertEqual(dec1.action, "OPEN")
            self.assertTrue(fsm.is_pending("NVDAUSDT"))

            # Через 5с (< 10с) -> заблокирован
            clock[0] += 5_000
            dec2 = await fsm.try_acquire_signal("NVDAUSDT", "LONG", "ev2", "tree", "t2", 3, True, 300.0, False, clock[0])
            self.assertEqual(dec2.action, "SKIP")
            self.assertEqual(dec2.reason, "FSM_PENDING_LOCKED")

            # Через 12с (> 10с) -> watchdog автоматически сбрасывает зависший pending и пускает новый сигнал!
            clock[0] += 7_000
            dec3 = await fsm.try_acquire_signal("NVDAUSDT", "LONG", "ev3", "tree", "t3", 3, True, 300.0, False, clock[0])
            self.assertEqual(dec3.action, "OPEN")

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
