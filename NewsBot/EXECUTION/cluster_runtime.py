# Path: NewsBot/EXECUTION/cluster_runtime.py
# Role: Полиморфный кластерный рантайм для NewsBot (PROD) и NewsPaper (PAPER)

from __future__ import annotations

import asyncio
import contextlib
import copy
import dataclasses
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence

from NewsBot.ANALYTICS.live_analytics import LiveAnalyticsManager
from API.BINANCE.cms_client import BinanceCmsNewsClient
from API.BINANCE.rest_client import BinanceFuturesConfig, BinanceFuturesRestClient
from API.BINANCE.ws_order_client import BinanceFuturesWsOrderClient
from API.BINANCE.ws_position_stream import BinanceFuturesPositionStream
from API.env_loader import load_dotenv_file
from API.IPC.market_hub import CrossProcessMarketHub
from NewsBot.CLASSIFIER.classifier_factory import ClassifierFactory
from NewsBot.c_log import UnifiedLogger, configure_file_logging
from NewsBot.CORE.config_loader import NewsStrategyPassport, StrictConfigLoader
from NewsBot.CORE.models import AggTradeTick, BookTickerTick, NewsEvent
from NewsBot.CORE.orchestrator import NewsTradingOrchestrator
from NewsBot.CORE.spec_manager import SpecManager
from NewsBot.EXECUTION.base_broker import ExecutionBroker
from NewsBot.EXECUTION.binance_broker import BinanceFuturesProdBroker
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore, atomic_write_json
from NewsBot.INGESTION.base_feed import BaseNewsFeed
from NewsBot.INGESTION.feed_hub import MultiFeedIngestionHub
from NewsBot.MICROSTRUCTURE.atr_calculator import AtrStopCalculator
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.MICROSTRUCTURE.precomputed_orders import PrecomputedOrderCache
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper
from NewsBot.PREFILTER.news_memory_store import NewsMemoryStore
from NewsBot.SERVICES.armor_bundle import NewsOperationalArmor
from NewsBot.SERVICES.position_reconciler import PositionReconcileConfig, PositionReconciliationService
from NewsBot.TELEMETRY.zmq_publisher import TelemetryZmqConfig, ZmqTelemetryPublisher
from NewsBot.TG.tg_adapter import TelegramAdapter, resolve_tg_token_from_env
from NewsBot.TG.tg_receiver import NewsTelegramReceiver


@dataclass
class NewsStrategySlot:
    """Один изолированный слот новостной стратегии (брокер, оркестратор, аналитика, WS-клиент)."""

    slot_id: str
    api_key_name: str
    passport: NewsStrategyPassport
    broker: ExecutionBroker
    orchestrator: NewsTradingOrchestrator
    analytics: LiveAnalyticsManager
    stop_calc: AtrStopCalculator
    ws_order_client: Optional[BinanceFuturesWsOrderClient] = None
    position_stream: Optional[BinanceFuturesPositionStream] = None
    rest_client: Optional[BinanceFuturesRestClient] = None


class NewsClusterRuntime:
    """
    Единый полиморфный агрегат для боевого NewsBot (mode='PROD') и бумажного NewsPaper (mode='PAPER'):
    - общий Master/Slave IPC стрим @bookTicker + @aggTrade;
    - мульти-фидовый сбор новостей с дедупликацией;
    - быстрая игровая лупа (0.05с) проверки виртуальных SL/TP/Trailing/MaxHold;
    - неблокирующая ZeroMQ телеметрия в Cold Path;
    - эксплуатационная броня и опциональная Telegram-панель строго вне Hot Path.
    """

    def __init__(
        self,
        mode: str,
        app_cfg: Dict[str, Any],
        app_cfg_path: Path,
        app_dir: Path,
        bot_root_dir: Path,
        spec_manager: SpecManager,
        runtime_store: NewsRuntimeStateStore,
        slots: List[NewsStrategySlot],
        market_hub: CrossProcessMarketHub,
        feed_hub: MultiFeedIngestionHub,
        public_rest: BinanceFuturesRestClient,
        telemetry_pub: ZmqTelemetryPublisher,
        tg_adapter: Optional[TelegramAdapter] = None,
        tg_receiver: Optional[NewsTelegramReceiver] = None,
    ):
        self.logger = UnifiedLogger(f"NewsRuntime[{mode}]")
        self.mode = mode.upper().strip()
        self.app_cfg = app_cfg
        self.app_cfg_path = Path(app_cfg_path)
        self.app_dir = Path(app_dir)
        self.bot_root_dir = Path(bot_root_dir)
        self.spec_manager = spec_manager
        self.runtime_store = runtime_store
        self.slots = slots
        self.market_hub = market_hub
        self.feed_hub = feed_hub
        self.public_rest = public_rest
        self.telemetry_pub = telemetry_pub
        self.tg_adapter = tg_adapter
        self.tg_receiver = tg_receiver

        app_sec = app_cfg["app"]
        self.game_loop_interval_sec: float = float(app_sec["game_loop_interval_sec"])
        tg_enabled = bool(app_cfg["telegram"]["enabled"])
        auto_start = bool(app_sec["auto_start"])
        self.is_paused: bool = (not auto_start) if tg_enabled else False
        for slot in self.slots:
            slot.orchestrator.set_trading_enabled(not self.is_paused)

        self._alert_loop: Optional[asyncio.AbstractEventLoop] = None
        self._stop = asyncio.Event()
        self.armor: Optional[NewsOperationalArmor] = None
        self.reconciler: Optional[PositionReconciliationService] = PositionReconciliationService(
            cfg=PositionReconcileConfig.from_dict(app_cfg["position_reconciliation"]),
            slots=self.slots,
        )

    def get_active_pool_symbols(self) -> List[str]:
        return sorted({s.upper().strip() for slot in self.slots for s in slot.passport.symbols})

    def emergency_delist_symbol(self, symbol: str, reason: str = "DELISTING") -> Dict[str, Any]:
        sym = symbol.upper().strip()
        closed_positions = 0
        removed_from_slots: List[str] = []
        active_map = self.app_cfg["active_strategies"]
        for slot in self.slots:
            if slot.broker.has_open_position(sym):
                if slot.broker.submit_close_market(sym, reason=reason):  # type: ignore[arg-type]
                    closed_positions += 1
                    slot.orchestrator.fsm.sync_closed(sym, reason=reason)
            if sym in slot.passport.symbols:
                new_syms = tuple(s for s in slot.passport.symbols if s != sym)
                slot.passport = dataclasses.replace(slot.passport, symbols=new_syms)
                slot.orchestrator.passport = slot.passport
                removed_from_slots.append(slot.slot_id)
                if isinstance(active_map, dict) and isinstance(active_map.get(slot.slot_id), dict):
                    active_map[slot.slot_id]["symbols"] = list(new_syms)
        if removed_from_slots:
            with contextlib.suppress(Exception):
                atomic_write_json(self.app_cfg_path, self.app_cfg)
        return {"symbol": sym, "closed_positions": closed_positions, "removed_from_slots": removed_from_slots}

    def _dispatch_tg_alert(self, html_text: str) -> None:
        if self.tg_adapter is None or not self.tg_adapter.is_ready:
            return
        try:
            loop = self._alert_loop or asyncio.get_running_loop()
            loop.create_task(self.tg_adapter.send_alert(html_text))
        except RuntimeError:
            pass

    def start_trading(self, persist_app_cfg: bool = True) -> bool:
        if not self.is_paused:
            return False
        self.is_paused = False
        if self.armor is not None:
            self.armor.on_manual_resume(self.slots)
        for slot in self.slots:
            slot.orchestrator.set_trading_enabled(True)
        if persist_app_cfg:
            self._persist_auto_start(True)
        return True

    def stop_trading(self, persist_app_cfg: bool = True) -> bool:
        if self.is_paused:
            return False
        self.is_paused = True
        for slot in self.slots:
            slot.orchestrator.set_trading_enabled(False)
        if persist_app_cfg:
            self._persist_auto_start(False)
        return True

    def _persist_auto_start(self, value: bool) -> None:
        with contextlib.suppress(Exception):
            self.app_cfg["app"]["auto_start"] = bool(value)
            atomic_write_json(self.app_cfg_path, self.app_cfg)

    def game_loop_step(self, now_ms: Optional[int] = None) -> None:
        ts_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
        for slot in self.slots:
            # Непрерывный трекинг плавающего ATH (PeakEq) / MinEq + 5-мин слепки эквити (0 I/O в штатном тике)
            slot.analytics.on_live_tick(
                slot.broker.get_equity_usd(),
                now_ms=ts_ms,
                has_open_positions=(slot.broker.open_positions_count() > 0),
            )
            pending_syms = slot.orchestrator.fsm.get_pending_symbols()
            closed = slot.broker.check_virtual_triggers(now_ms=ts_ms, skip_symbols=pending_syms)
            if closed:
                slot.orchestrator.on_broker_closed_trades(closed, now_ms=ts_ms)
        if self.armor is not None:
            self.armor.on_game_loop_step(self.slots)

    async def _on_book_ticker(self, tick: BookTickerTick) -> None:
        if self.armor is not None:
            self.armor.on_price_tick(tick.symbol)
        for slot in self.slots:
            if tick.symbol in slot.passport.symbols or slot.broker.has_open_position(tick.symbol):
                slot.orchestrator.on_book_ticker(tick)

    async def _on_agg_trade(self, tick: AggTradeTick) -> None:
        for slot in self.slots:
            if tick.symbol in slot.passport.symbols:
                slot.orchestrator.on_agg_trade(tick)

    async def _on_unique_news(self, event: NewsEvent) -> None:
        if self.armor is not None:
            self.armor.on_news_event()
        await asyncio.gather(*(slot.orchestrator.process_news_event(event) for slot in self.slots))

    async def _game_loop(self) -> None:
        while not self._stop.is_set():
            self.game_loop_step()
            await asyncio.sleep(self.game_loop_interval_sec)

    async def run_forever(self) -> None:
        self._alert_loop = asyncio.get_running_loop()
        for slot in self.slots:
            # 1. Предварительный прогрев снапшота свечей/ATR строго ДО ресторации и старта цикла
            if slot.passport.stop_loss.mode == "atr":
                warmed = await asyncio.to_thread(slot.stop_calc.refresh_symbols_sync, slot.passport.symbols)
                self.logger.info(
                    f"[WARMUP][{slot.slot_id}] ATR snapshot ready: {len(warmed)}/{len(slot.passport.symbols)} symbols "
                    f"(tf={slot.passport.stop_loss.atr.timeframe}, x{slot.passport.stop_loss.atr.multiplier}, refresh={slot.passport.stop_loss.atr.refresh_sec:.0f}s)"
                )
            # 2. Ресторация из CFG/runtime/<slot>/<sym>.json + сверка с биржей Binance (с очисткой закрытых вручную!)
            await asyncio.to_thread(slot.broker.restore_and_sync, slot.passport.symbols)
            slot.orchestrator.fsm.sync_from_broker_positions(slot.broker.get_all_open_positions())
            await slot.stop_calc.start_background_refresh(slot.passport.symbols)
            # 3. Прогрев LLM TLS-сессии и подписанной POST-сессии Binance (/fapi/v1/order/test)
            await slot.orchestrator.start()
            if slot.rest_client is not None:
                await slot.rest_client.start_post_warmup()
            if slot.ws_order_client is not None:
                await slot.ws_order_client.start()
            if slot.position_stream is not None:
                await slot.position_stream.start()

        # 4. Предварительный разовый прогрев кэша антиделистера строго ДО запуска главной торговой лупы и фидов!
        if self.armor is not None:
            await self.armor.delisting.warmup_once()

        tasks: List[asyncio.Task[None]] = [
            asyncio.create_task(
                self.market_hub.run(on_book=self._on_book_ticker, on_trade=self._on_agg_trade),
                name="market_ipc_hub",
            ),
            asyncio.create_task(self._game_loop(), name="impulse_exit_game_loop"),
        ]
        await self.feed_hub.start(self._on_unique_news)
        if self.reconciler is not None:
            await self.reconciler.start()
        if self.armor is not None:
            await self.armor.start_all()
        if self.tg_receiver is not None:
            tasks.append(asyncio.create_task(self.tg_receiver.start(), name="telegram_receiver"))

        try:
            await self._stop.wait()
        finally:
            await self.shutdown(tasks)

    async def shutdown(self, tasks: Sequence[asyncio.Task[None]] = ()) -> None:
        self._stop.set()
        self.market_hub.stop()
        await self.feed_hub.stop()
        if self.reconciler is not None:
            await self.reconciler.stop()
        if self.armor is not None:
            await self.armor.stop_all()
        if self.tg_receiver is not None:
            await self.tg_receiver.stop()
        if self.tg_adapter is not None:
            await self.tg_adapter.aclose()
        for slot in self.slots:
            await slot.orchestrator.stop()
            await slot.stop_calc.stop()
            if slot.rest_client is not None:
                await slot.rest_client.aclose()
            if slot.ws_order_client is not None:
                await slot.ws_order_client.stop()
            if slot.position_stream is not None:
                await slot.position_stream.stop()
        for t in tasks:
            t.cancel()
        for t in tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t
        self.telemetry_pub.close()

    @classmethod
    def from_app_config(
        cls,
        app_cfg_path: Path,
        bot_root_dir: Path,
        mode: str,
        broker_factory: Optional[Callable[..., ExecutionBroker]] = None,
        rest_transport: Optional[Any] = None,
        upstream_runner: Optional[Any] = None,
        extra_feeds: Optional[Sequence[BaseNewsFeed]] = None,
        configure_logs: bool = True,
    ) -> "NewsClusterRuntime":
        mode_u = mode.upper().strip()
        app_cfg_path = Path(app_cfg_path).resolve()
        app_dir = app_cfg_path.parent.parent
        bot_root_dir = Path(bot_root_dir).resolve()

        load_dotenv_file(bot_root_dir.parent / ".env")
        app_cfg = StrictConfigLoader.read_json(app_cfg_path)

        logs_dir = (app_dir / str(app_cfg["paths"]["logs_dir"])).resolve()
        if configure_logs:
            log_cfg = app_cfg["logging"]
            configure_file_logging(
                logs_dir=logs_dir,
                level=str(log_cfg["level"]),
                max_log_lines=int(log_cfg["max_log_lines"]),
                backup_count=int(log_cfg["backup_count"]),
                log_to_console=bool(log_cfg["log_to_console"]),
                log_to_file=bool(log_cfg["log_to_file"]),
            )

        sc = app_cfg["specs_cache"]
        spec_manager = SpecManager.from_cache_file(
            cache_path=(app_dir / str(sc["path"])).resolve(),
            ttl_sec=float(sc["ttl_sec"]),
            auto_refresh=False,
        )

        runtime_store = NewsRuntimeStateStore((app_dir / str(app_cfg["paths"]["runtime_dir"])).resolve())
        strategies_dir = (bot_root_dir / str(app_cfg["paths"]["strategies_dir"])).resolve()
        analytics_dir = (app_dir / str(app_cfg["paths"]["analytics_dir"])).resolve()
        bf_cfg = BinanceFuturesConfig.from_dict(app_cfg["binance_futures"])
        telemetry_pub = ZmqTelemetryPublisher(TelemetryZmqConfig.from_dict(app_cfg["telemetry_zmq"]))

        tg_cfg = app_cfg["telegram"]
        tg_enabled = bool(tg_cfg["enabled"])
        allowed_users = [int(u) for u in tg_cfg["allowed_users"]]
        tg_token = resolve_tg_token_from_env(mode_u) if tg_enabled else ""
        tg_adapter = TelegramAdapter(token=tg_token, chat_ids=allowed_users) if (tg_enabled and tg_token) else None

        slots: List[NewsStrategySlot] = []
        cik_map: Dict[str, str] = {}
        all_local_symbols: set[str] = set()
        runtime_ref: List[Optional["NewsClusterRuntime"]] = [None]

        def _on_trade_alert(text: str) -> None:
            if runtime_ref[0] is not None:
                runtime_ref[0]._dispatch_tg_alert(text)

        public_rest = BinanceFuturesRestClient(bf_cfg, "PUBLIC", "PUBLIC", api_key="", api_secret="", transport=rest_transport)

        for slot_id, s_cfg in app_cfg["active_strategies"].items():
            if not isinstance(s_cfg, dict) or not bool(s_cfg["enabled"]):
                continue
            passport = StrictConfigLoader.load_strategy_passport(
                path=strategies_dir / str(s_cfg["passport"]),
                slot_cfg=s_cfg,
                slot_id=str(slot_id),
            )
            all_local_symbols.update(passport.symbols)
            for sym, ent in passport.watchlist_entities.items():
                if ent.sec_cik:
                    cik_map[ent.sec_cik] = sym

            analytics = LiveAnalyticsManager(
                strategy_id=str(slot_id),
                mode=mode_u,
                start_balance_usd=passport.capital.start_balance_usd,
                storage_dir=analytics_dir,
                symbols=list(passport.symbols),
            )
            exit_mgr = ImpulseExitManager(
                passport.exit_management,
                equity_symbols=passport.microstructure_gate.equity_symbols,
            )
            stop_calc = AtrStopCalculator(
                cfg=passport.stop_loss,
                spec_manager=spec_manager,
                klines_fetcher=lambda s, tf, lim: public_rest.get_klines(s, tf, limit=lim),
            )
            market_state = RollingMarketState(passport.microstructure_gate.rolling_history_sec)
            gate = MicrostructureGate(passport.microstructure_gate, market_state, stop_calc=stop_calc)
            api_key_name = str(s_cfg["api_key_name"]).strip()
            api_secret_name = str(s_cfg["api_secret_name"]).strip()

            ws_client: Optional[BinanceFuturesWsOrderClient] = None
            pos_stream: Optional[BinanceFuturesPositionStream] = None
            slot_rest_client: Optional[BinanceFuturesRestClient] = None
            if broker_factory is not None:
                broker = broker_factory(
                    slot_id, passport, spec_manager, exit_mgr, runtime_store, analytics, app_cfg, _on_trade_alert
                )
                if hasattr(broker, "volume_provider"):
                    broker.volume_provider = market_state.get_volume_notional_usd  # type: ignore[attr-defined]
            else:
                slot_rest_client = BinanceFuturesRestClient(bf_cfg, api_key_name, api_secret_name, transport=rest_transport)
                ws_client = BinanceFuturesWsOrderClient(bf_cfg, api_key_name, api_secret_name)
                prod_broker = BinanceFuturesProdBroker(
                    cfg=bf_cfg,
                    spec_manager=spec_manager,
                    rest_client=slot_rest_client,
                    ws_order_client=ws_client,
                    exit_manager=exit_mgr,
                    stop_calc=stop_calc,
                    volume_provider=market_state.get_volume_notional_usd,
                    start_balance_usd=passport.capital.start_balance_usd,
                    slot_id=str(slot_id),
                    runtime_store=runtime_store,
                    analytics=analytics,
                    on_trade_event=_on_trade_alert,
                )
                broker = prod_broker
                pos_stream = BinanceFuturesPositionStream(
                    api_key_name=api_key_name,
                    target_symbols=passport.symbols,
                    on_position_update=prod_broker.on_account_position_update,
                    on_connected_sync=lambda b=prod_broker, syms=passport.symbols: asyncio.to_thread(
                        b.reconcile_live_positions, syms, True
                    ),
                    base_rest_url=bf_cfg.base_url,
                )

            order_cache = PrecomputedOrderCache(
                passport.capital,
                passport.entry_execution,
                passport.exit_management,
                spec_manager,
                stop_calc=stop_calc,
            )
            prefilter = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter)
            classifier = ClassifierFactory.create(passport.classifier)
            nm_cfg = passport.news_memory
            news_memory = (
                NewsMemoryStore(
                    cache_file=analytics_dir / "STATS" / f"news_memory_{slot_id}.json",
                    retention_hours=nm_cfg.retention_hours,
                    max_items_per_symbol=nm_cfg.max_items_per_symbol,
                    max_total_items=nm_cfg.max_total_items,
                    prompt_max_items=nm_cfg.prompt_max_items,
                    prompt_max_chars=nm_cfg.prompt_max_chars,
                    exact_story_dedup_hours=nm_cfg.exact_story_dedup_hours,
                    exact_story_similarity_ratio=nm_cfg.exact_story_similarity_ratio,
                )
                if nm_cfg.enabled
                else None
            )

            orch = NewsTradingOrchestrator(
                passport=passport,
                prefilter=prefilter,
                classifier=classifier,
                market_state=market_state,
                gate=gate,
                order_cache=order_cache,
                broker=broker,
                telemetry_publisher=telemetry_pub,
                news_memory=news_memory,
            )
            if isinstance(broker, BinanceFuturesProdBroker):
                broker.on_position_sync = (
                    lambda s, p, r, o=orch: (
                        o.fsm.sync_closed(s, reason=r)
                        if p is None
                        else o.fsm.sync_from_broker_positions(o.broker.get_all_open_positions())
                    )
                )
            slots.append(
                NewsStrategySlot(
                    str(slot_id), api_key_name, passport, broker, orch, analytics, stop_calc,
                    ws_client, pos_stream, slot_rest_client,
                )
            )

        ms_cfg = app_cfg["market_stream"]
        peer_paths = [(app_dir / str(p)).resolve() for p in ms_cfg["peer_app_configs"]]
        ipc_dir = (app_dir / str(ms_cfg["ipc_dir"])).resolve()
        market_hub = CrossProcessMarketHub(
            local_symbols=sorted(all_local_symbols),
            peer_config_paths=peer_paths,
            lock_file=ipc_dir / str(ms_cfg["lock_name"]),
            host=str(ms_cfg["host"]),
            port=int(ms_cfg["port"]),
            snapshot_interval_ms=int(ms_cfg["snapshot_interval_ms"]),
            initial_prices_fetcher=public_rest.get_prices_bulk if upstream_runner is None else None,
            upstream_runner=upstream_runner,
        )
        # Применяем feeds_override из активных паспортов поверх news_feeds (паспорт управляет фидами!)
        effective_feeds_cfg = copy.deepcopy(app_cfg["news_feeds"])
        for slot in slots:
            for feed_key, override_val in (slot.passport.feeds_override or {}).items():
                if feed_key in effective_feeds_cfg and isinstance(effective_feeds_cfg[feed_key], dict):
                    if isinstance(override_val, bool):
                        effective_feeds_cfg[feed_key]["enabled"] = override_val
                    elif isinstance(override_val, dict):
                        effective_feeds_cfg[feed_key].update(override_val)

        feed_hub = MultiFeedIngestionHub.from_app_config(
            effective_feeds_cfg,
            cik_to_symbol=cik_map,
            extra_feeds=extra_feeds,
        )

        runtime = cls(
            mode=mode_u,
            app_cfg=app_cfg,
            app_cfg_path=app_cfg_path,
            app_dir=app_dir,
            bot_root_dir=bot_root_dir,
            spec_manager=spec_manager,
            runtime_store=runtime_store,
            slots=slots,
            market_hub=market_hub,
            feed_hub=feed_hub,
            public_rest=public_rest,
            telemetry_pub=telemetry_pub,
            tg_adapter=tg_adapter,
            tg_receiver=None,
        )
        runtime_ref[0] = runtime
        runtime.armor = NewsOperationalArmor.from_app_config(
            app_cfg=app_cfg,
            runtime=runtime,
            instruments_fetcher=public_rest.get_exchange_instruments,
            prices_fetcher=public_rest.get_prices_bulk,
            cms_client=BinanceCmsNewsClient(transport=rest_transport),
        )
        # Привязываем lock-free чтение кэша антиделистера к каждому оркестратору
        for slot in runtime.slots:
            slot.orchestrator.delisting_lookup = runtime.armor.delisting.get_delisting_block
        if tg_enabled and tg_token:
            runtime.tg_receiver = NewsTelegramReceiver(
                runtime=runtime,
                token=tg_token,
                allowed_users=allowed_users,
                logs_dir=logs_dir,
            )
        return runtime
