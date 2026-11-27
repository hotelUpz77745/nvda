# Path: NewsBot/CORE/orchestrator.py
# Role: Главный Hot Path оркестратор новостного пайплайна (Tier-0 -> Tier-1 -> Gate -> Precompute -> Broker)

from __future__ import annotations

import time
from typing import Any, Callable, Dict, Optional

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.config_loader import NewsStrategyPassport
from NewsBot.CORE.models import (
    AggTradeTick,
    BookTickerTick,
    LatencyVector,
    NewsEvent,
    OrderPlan,
    PipelineOutcome,
)
from NewsBot.EXECUTION.base_broker import ExecutionBroker
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.MICROSTRUCTURE.precomputed_orders import PrecomputedOrderCache
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper


class NewsTradingOrchestrator:
    """
    Чистая склейка доменов Hot Path для одного слота стратегии (единая для PROD и PAPER):
    1. На каждый @bookTicker обновляет RollingMarketState, PrecomputedOrderCache и брокер;
    2. На каждое уникальное NewsEvent проводит:
       Tier-0 (EntityWatchlistMapper) -> Tier-1 (BaseNewsClassifier) -> MicrostructureGate ->
       PrecomputedOrderCache -> ExecutionBroker;
    3. Сбрасывает полную телеметрию и вектор задержек в неблокирующий telemetry_publisher.
    """

    def __init__(
        self,
        passport: NewsStrategyPassport,
        prefilter: EntityWatchlistMapper,
        classifier: BaseNewsClassifier,
        market_state: RollingMarketState,
        gate: MicrostructureGate,
        order_cache: PrecomputedOrderCache,
        broker: ExecutionBroker,
        telemetry_publisher: Optional[Any] = None,
        now_ms_fn: Callable[[], int] = lambda: int(time.time() * 1000),
    ):
        self.passport = passport
        self.prefilter = prefilter
        self.classifier = classifier
        self.market_state = market_state
        self.gate = gate
        self.order_cache = order_cache
        self.broker = broker
        self.telemetry = telemetry_publisher
        self._now_ms_fn = now_ms_fn
        self.logger = UnifiedLogger(f"NewsOrchestrator[{passport.strategy_id}]")

        self.trading_enabled: bool = True
        self.stats: Dict[str, int] = {
            "events_seen": 0,
            "tier0_passed": 0,
            "tier1_signals": 0,
            "gate_blocked": 0,
            "orders_submitted": 0,
            "orders_filled": 0,
        }

    def set_trading_enabled(self, enabled: bool) -> None:
        self.trading_enabled = bool(enabled)

    def on_book_ticker(self, tick: BookTickerTick) -> None:
        self.market_state.on_book_ticker(tick)
        self.broker.on_book_ticker(tick)
        self.order_cache.update_from_tick(tick, equity_usd=self.broker.get_equity_usd())

    def on_agg_trade(self, tick: AggTradeTick) -> None:
        self.market_state.on_agg_trade(tick)

    def _emit_telemetry(self, topic: str, payload: Dict[str, Any]) -> None:
        if self.telemetry is not None:
            self.telemetry.publish(topic, payload)

    async def process_news_event(self, event: NewsEvent) -> PipelineOutcome:
        """Пропускает одно уникальное событие через весь Hot Path."""
        self.stats["events_seen"] += 1

        # 1. Tier-0 Prefilter (< 0.5 мс)
        match = self.prefilter.evaluate(event)
        if match is None:
            lat = LatencyVector(event.event_id, event.source, None, event.source_ts_ms, event.recv_ts_ms, self._now_ms_fn())
            self._emit_telemetry("news.dropped_tier0", {"event_id": event.event_id, "source": event.source, "title": event.title[:160], "latency": lat.to_dict()})
            return PipelineOutcome(event_id=event.event_id, status="DROPPED_TIER0", reason="NO_ENTITY_OR_NEGATED", latency=lat)

        self.stats["tier0_passed"] += 1
        primary_symbol = match.matched_symbols[0]

        # 2. Tier-1 Semantic Classifier
        verdict = await self.classifier.classify(match, primary_symbol)
        cl_cfg = self.passport.classifier

        if verdict.side == "NEUTRAL":
            lat = LatencyVector(
                event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
                match.prefilter_ts_ms, verdict.classify_ts_ms,
            )
            self._emit_telemetry("news.verdict", {"symbol": primary_symbol, "verdict": verdict.side, "reason": verdict.reason, "latency": lat.to_dict()})
            return PipelineOutcome(event.event_id, "DROPPED_NEUTRAL", primary_symbol, "NEUTRAL", verdict.reason, verdict, None, lat)

        if cl_cfg.block_if_rumor and verdict.is_rumor:
            lat = LatencyVector(
                event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
                match.prefilter_ts_ms, verdict.classify_ts_ms,
            )
            return PipelineOutcome(event.event_id, "DROPPED_RUMOR", primary_symbol, verdict.side, "IS_RUMOR", verdict, None, lat)

        if verdict.confidence_ratio < cl_cfg.min_confidence_ratio or verdict.impact_score < cl_cfg.min_impact_score:
            lat = LatencyVector(
                event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
                match.prefilter_ts_ms, verdict.classify_ts_ms,
            )
            reason = f"LOW_SCORE(conf={verdict.confidence_ratio:.2f},impact={verdict.impact_score})"
            return PipelineOutcome(event.event_id, "DROPPED_LOW_SCORE", primary_symbol, verdict.side, reason, verdict, None, lat)

        self.stats["tier1_signals"] += 1
        signal_side = verdict.side  # LONG | SHORT

        # 3. Если открыта противоположная позиция -> закрыть по противоположной новости
        open_side = self.broker.get_open_position_side(primary_symbol)
        if open_side is not None:
            if open_side != signal_side and self.passport.entry_execution.exit_on_opposite_news:
                self.broker.submit_close_market(primary_symbol, reason="OPPOSITE_NEWS")
            else:
                lat = LatencyVector(
                    event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
                    match.prefilter_ts_ms, verdict.classify_ts_ms,
                )
                return PipelineOutcome(event.event_id, "SKIPPED_ALREADY_OPEN", primary_symbol, signal_side, "POSITION_EXISTS", verdict, None, lat)

        if not self.trading_enabled:
            lat = LatencyVector(
                event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
                match.prefilter_ts_ms, verdict.classify_ts_ms,
            )
            return PipelineOutcome(event.event_id, "SKIPPED_PAUSED", primary_symbol, signal_side, "TRADING_PAUSED", verdict, None, lat)

        max_pos = self.passport.capital.max_open_positions
        if max_pos is not None and self.broker.open_positions_count() >= max_pos:
            lat = LatencyVector(
                event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
                match.prefilter_ts_ms, verdict.classify_ts_ms,
            )
            return PipelineOutcome(event.event_id, "SKIPPED_MAX_POS", primary_symbol, signal_side, "MAX_OPEN_POSITIONS", verdict, None, lat)

        # 4. Microstructure Gate (Анти-FOMO, спред, ликвидность, свежесть, кулдаун)
        now_ms = self._now_ms_fn()
        gate_dec = self.gate.evaluate(primary_symbol, signal_side, event, now_ms=now_ms)
        if not gate_dec.allowed:
            self.stats["gate_blocked"] += 1
            lat = LatencyVector(
                event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
                match.prefilter_ts_ms, verdict.classify_ts_ms, gate_dec.gate_ts_ms,
            )
            self._emit_telemetry(
                "news.gate_blocked",
                {"symbol": primary_symbol, "side": signal_side, "reason": gate_dec.reason, "latency": lat.to_dict()},
            )
            return PipelineOutcome(event.event_id, "BLOCKED_GATE", primary_symbol, signal_side, gate_dec.reason, verdict, gate_dec, lat)

        # 5. Забор предрасчитанной заготовки ордера (< 0.1 мс)
        tpl = self.order_cache.get_ready_template(
            primary_symbol,
            signal_side,
            now_ms=now_ms,
            max_quote_age_ms=self.passport.microstructure_gate.max_quote_age_ms,
        )
        if tpl is None:
            lat = LatencyVector(
                event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
                match.prefilter_ts_ms, verdict.classify_ts_ms, gate_dec.gate_ts_ms,
            )
            return PipelineOutcome(event.event_id, "SKIPPED_NO_TEMPLATE", primary_symbol, signal_side, "NO_PRECOMPUTED_TEMPLATE", verdict, gate_dec, lat)

        sent_ts_ms = self._now_ms_fn()
        hot_ms = max(0.0, float(sent_ts_ms - event.recv_ts_ms))
        plan = OrderPlan(
            symbol=tpl.symbol,
            side=tpl.side,
            order_type=tpl.order_type,
            qty=tpl.qty,
            qty_str=tpl.qty_str,
            entry_ref_price=tpl.ref_price,
            limit_price=tpl.limit_price,
            limit_price_str=tpl.limit_price_str,
            stop_loss=tpl.stop_loss,
            take_profit=tpl.take_profit,
            signal_ts_ms=sent_ts_ms,
            max_hold_sec=self.passport.exit_management.max_hold_sec,
            source_event_id=event.event_id,
            source_feed=event.source,
            hot_path_latency_ms=hot_ms,
            entry_atr=tpl.entry_atr,
        )

        # 6. Отправка в ExecutionBroker
        self.stats["orders_submitted"] += 1
        filled = await self.broker.submit_entry_order(plan)
        ack_ts_ms = self._now_ms_fn()
        lat = LatencyVector(
            event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
            match.prefilter_ts_ms, verdict.classify_ts_ms, gate_dec.gate_ts_ms, sent_ts_ms, ack_ts_ms,
        )

        if filled:
            self.stats["orders_filled"] += 1
            self.gate.record_entry(primary_symbol, now_ms=ack_ts_ms, side=signal_side)
            status = "EXECUTED"
        else:
            status = "ORDER_NOT_FILLED"

        self._emit_telemetry(
            "news.execution",
            {
                "event_id": event.event_id,
                "source": event.source,
                "title": event.title[:200],
                "symbol": primary_symbol,
                "side": signal_side,
                "status": status,
                "ref_price": tpl.ref_price,
                "confidence_ratio": verdict.confidence_ratio,
                "impact_score": verdict.impact_score,
                "latency": lat.to_dict(),
            },
        )
        return PipelineOutcome(event.event_id, status, primary_symbol, signal_side, verdict.reason, verdict, gate_dec, lat)
