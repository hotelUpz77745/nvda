# Path: NewsBot/CORE/orchestrator.py
# Role: Главный Hot Path оркестратор новостного пайплайна (Tier-0 -> Pre-LLM Shields -> Tier-1 -> Gate -> Position FSM -> Broker)

from __future__ import annotations

import dataclasses
import datetime
import time
from typing import Any, Callable, Dict, Optional, Sequence

from NewsBot.CLASSIFIER.base_classifier import BaseNewsClassifier
from NewsBot.CLASSIFIER.local_nlp_scorer import LocalFinancialNlpScorer
from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.config_loader import NewsStrategyPassport
from NewsBot.CORE.models import (
    AggTradeTick,
    BookTickerTick,
    ClosedTrade,
    LatencyVector,
    NewsEvent,
    OrderPlan,
    PipelineOutcome,
)
from NewsBot.CORE.position_fsm import PositionFsmManager
from NewsBot.EXECUTION.base_broker import ExecutionBroker
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.MICROSTRUCTURE.precomputed_orders import PrecomputedOrderCache
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper
from NewsBot.PREFILTER.news_memory_store import NewsMemoryStore


def _fmt_utc_ms(ts_ms: int) -> str:
    dt = datetime.datetime.fromtimestamp(ts_ms / 1000.0, tz=datetime.timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def _fmt_feed(event: NewsEvent) -> str:
    if event.author and event.author.strip() and event.author.strip().lower() != event.source.strip().lower():
        return f"{event.source}({event.author.strip()[:28]})"
    return event.source


def _fmt_headline_body(event: NewsEvent, max_chars: int = 4000) -> str:
    """Форматирует полный нормализованный заголовок и полное тело новости для глубокого переанализа логов."""
    title = " ".join((event.title or "").split())[:max_chars]
    body = " ".join((event.body or "").split())[:max_chars]
    if body and body.lower() != title.lower() and not (title and body.lower() in title.lower()):
        return f'title="{title}" body="{body}"'
    return f'title="{title}"'


class NewsTradingOrchestrator:
    """
    Чистая склейка доменов Hot Path для одного слота стратегии (единая для PROD и PAPER):
    1. Tier-0 (EntityWatchlistMapper + exclude_terms) -> отсекает ~90% шума без спама в логах;
    2. Pre-LLM Атомарная Броня (<0.1мс, 0 токенов): свежесть, lock-free антиделистер, FSM in_pending,
       щит открытой позиции (5 мин), щит быстрого закрытия (5 мин), эхо-щит NEUTRAL (5 мин), editorial/recap;
    3. Tier-1 (hybrid по умолчанию | fast_api опционально);
    4. MicrostructureGate + Position FSM (in_pending_position / in_position + параллельный HEDGE-переворот);
    5. Подробное структурированное логирование каждого шага автомата (с источником, title и body).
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
        fsm: Optional[PositionFsmManager] = None,
        delisting_lookup: Optional[Callable[[str], Optional[Any]]] = None,
        news_memory: Optional[NewsMemoryStore] = None,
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
        self.fsm: PositionFsmManager = fsm or PositionFsmManager(
            slot_id=passport.strategy_id,
            pending_timeout_sec=passport.entry_execution.fsm_pending_timeout_sec,
            now_ms_fn=now_ms_fn,
        )
        self.delisting_lookup = delisting_lookup
        self.news_memory: Optional[NewsMemoryStore] = news_memory
        self._now_ms_fn = now_ms_fn
        self.logger = UnifiedLogger(f"NewsOrchestrator[{passport.strategy_id}]")
        self._pre_llm_nlp: Optional[LocalFinancialNlpScorer] = (
            LocalFinancialNlpScorer(
                editorial_terms=passport.classifier.editorial_terms,
                bullish_phrases=(),
                bearish_phrases=(),
            )
            if passport.classifier.local_nlp_enabled
            else None
        )

        self.trading_enabled: bool = True
        self.stats: Dict[str, int] = {
            "events_seen": 0,
            "tier0_passed": 0,
            "pre_llm_dropped": 0,
            "tier1_signals": 0,
            "gate_blocked": 0,
            "fsm_skipped": 0,
            "orders_submitted": 0,
            "orders_filled": 0,
            "hedge_flips": 0,
        }

    async def start(self) -> None:
        await self.classifier.start_warmup()

    async def stop(self) -> None:
        await self.classifier.aclose()

    def set_trading_enabled(self, enabled: bool) -> None:
        self.trading_enabled = bool(enabled)

    def on_book_ticker(self, tick: BookTickerTick) -> None:
        self.market_state.on_book_ticker(tick)
        self.broker.on_book_ticker(tick)
        self.order_cache.update_from_tick(tick, equity_usd=self.broker.get_equity_usd())

    def on_agg_trade(self, tick: AggTradeTick) -> None:
        self.market_state.on_agg_trade(tick)

    def on_broker_closed_trades(self, trades: Sequence[ClosedTrade], now_ms: Optional[int] = None) -> None:
        """Синхронизирует Position FSM и направленные кулдауны Gate при любом закрытии из game_loop."""
        for trade in trades:
            self.fsm.sync_closed(trade.symbol, reason=trade.exit_reason, now_ms=now_ms)
            self.gate.record_exit(trade.symbol, trade.side, trade.exit_reason, now_ms=now_ms)

    def _emit_telemetry(self, topic: str, payload: Dict[str, Any]) -> None:
        if self.telemetry is not None:
            self.telemetry.publish(topic, payload)

    def _check_delisting(self, symbol: str) -> Optional[Any]:
        if self.delisting_lookup is None:
            return None
        return self.delisting_lookup(symbol)

    async def _run_pre_llm_guards(
        self,
        event: NewsEvent,
        primary_symbol: str,
        matched_symbols: Sequence[str],
        matched_terms: Sequence[str],
        prefilter_ts_ms: int,
        now_ms: int,
        has_hard_rule: bool = False,
    ) -> Optional[PipelineOutcome]:
        ev_short = event.event_id[:14]
        feed_s = _fmt_feed(event)
        txt_s = _fmt_headline_body(event)
        is_8k = self.gate.is_sec_8k(event)

        def _drop(stage: str, status: str, reason: str, remember: bool = False) -> PipelineOutcome:
            if remember and self.news_memory is not None:
                self.news_memory.record_event(
                    event, primary_symbol, matched_symbols, decision=stage, now_ms=now_ms, force_flush=False
                )
            self.stats["pre_llm_dropped"] += 1
            self.logger.info(
                f"[PIPE_GUARD] ev={ev_short} sym={primary_symbol} feed={feed_s} "
                f"stage={stage} action=DROP reason={reason} | {txt_s}"
            )
            lat = LatencyVector(
                event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms, prefilter_ts_ms
            )
            return PipelineOutcome(event.event_id, status, primary_symbol, None, reason, None, None, lat)

        # 1. Атомарная lock-free проверка кэша антиделистера ДО LLM
        delist_sig = self._check_delisting(primary_symbol)
        if delist_sig is not None:
            return _drop("DELISTING", "BLOCKED_DELISTING", f"DELISTING_CACHE({getattr(delist_sig, 'reason', 'BLOCKED')})")

        # 2. Lock-free проверка FSM in_pending_position ДО LLM
        if self.fsm.is_pending(primary_symbol):
            return _drop("FSM_PENDING", "SKIPPED_FSM", "FSM_PENDING_LOCKED")

        # 3. Свежесть новости ДО LLM (15с breaking / 90с SEC 8-K) — пишем в память, чтобы знать историю!
        fresh_ok, fresh_reason, _ = self.gate.check_event_freshness(event, now_ms=now_ms)
        if not fresh_ok:
            return _drop("STALE", "BLOCKED_GATE", fresh_reason, remember=True)

        # 4. Щиты экономии токенов (открытая позиция 5м, быстрое закрытие 5м, эхо NEUTRAL 90с)
        cd_ok, cd_stage, cd_reason = self.gate.check_pre_llm_cooldowns(
            symbol=primary_symbol,
            event=event,
            matched_terms=matched_terms,
            in_position=self.fsm.is_in_position(primary_symbol),
            entry_ts_ms=self.fsm.get_entry_ts_ms(primary_symbol),
            now_ms=now_ms,
            has_hard_rule=has_hard_rule,
        )
        if not cd_ok:
            return _drop(cd_stage, "DROPPED_COOLDOWN", cd_reason)

        # 5. Editorial / Price-Recap / 24ч Memory-Dup пре-фильтр ДО LLM (0 токенов)
        if self._pre_llm_nlp is not None and not is_8k:
            is_ed, ed_reason = self._pre_llm_nlp.detect_editorial(event.title, event.body, allow_question_filter=True)
            if is_ed:
                return _drop("EDITORIAL", "DROPPED_EDITORIAL", ed_reason or "editorial_filter", remember=True)
            if self.passport.classifier.fast_api_block_price_recap:
                is_recap, recap_reason = self._pre_llm_nlp.detect_price_recap(event.title, event.body)
                if is_recap:
                    return _drop("PRICE_RECAP", "DROPPED_RECAP", recap_reason or "price_recap", remember=True)

        if self.news_memory is not None and not is_8k:
            is_dup, dup_item, dup_sim = self.news_memory.find_near_duplicate(event, primary_symbol, now_ms=now_ms)
            if is_dup and dup_item is not None:
                return _drop("MEMORY_DUP", "DROPPED_MEMORY_DUP", f"MEMORY_STORY_DUP({dup_sim:.0f}%:{dup_item.feed})")
            is_exec_dup, exec_item, exec_score = self.news_memory.find_executed_followup(
                event, primary_symbol, now_ms=now_ms
            )
            if is_exec_dup and exec_item is not None:
                return _drop(
                    "MEMORY_DUP",
                    "DROPPED_MEMORY_DUP",
                    f"EXECUTED_STORY_FOLLOWUP({exec_score:.0f}%:{exec_item.feed})",
                )
        return None

    async def process_news_event(self, event: NewsEvent) -> PipelineOutcome:
        """Пропускает одно уникальное событие через весь Hot Path с FSM, фоллбеком 2-го тикера и сканируемыми логами."""
        self.stats["events_seen"] += 1
        t0_start = time.perf_counter()

        # 1. Tier-0 Prefilter (< 0.5 мс)
        match = self.prefilter.evaluate(event)
        if match is None:
            lat = LatencyVector(event.event_id, event.source, None, event.source_ts_ms, event.recv_ts_ms, self._now_ms_fn())
            self._emit_telemetry(
                "news.dropped_tier0",
                {"event_id": event.event_id, "source": event.source, "title": event.title[:160], "latency": lat.to_dict()},
            )
            return PipelineOutcome(event_id=event.event_id, status="DROPPED_TIER0", reason="NO_ENTITY_OR_NEGATED", latency=lat)

        t0_ms = (time.perf_counter() - t0_start) * 1000.0
        self.stats["tier0_passed"] += 1
        candidates = match.matched_symbols[:2]
        primary_symbol = candidates[0]
        feed_s = _fmt_feed(event)
        txt_s = _fmt_headline_body(event)
        ev_short = event.event_id[:14]
        feed_lag_ms = max(0, int(event.recv_ts_ms) - int(event.source_ts_ms))
        hard_s = match.hard_rule_side or "none"

        self.logger.info(
            f"[PIPE_T0] ev={ev_short} sym={primary_symbol} syms=[{','.join(match.matched_symbols)}] "
            f"hard={hard_s} feed={feed_s} src={_fmt_utc_ms(event.source_ts_ms)} recv={_fmt_utc_ms(event.recv_ts_ms)} "
            f"lag={feed_lag_ms}ms t0={t0_ms:.2f}ms terms=[{','.join(match.terms_for(primary_symbol)[:4])}] | {txt_s}"
        )

        # Синхронизируем FSM с фактическим состоянием брокера на случай внешних изменений (без вмешательства в pending)
        self.fsm.sync_from_broker_positions(self.broker.get_all_open_positions())

        cl_cfg = self.passport.classifier
        verdict = None
        for idx, cand_sym in enumerate(candidates):
            primary_symbol = cand_sym
            sym_terms = match.terms_for(primary_symbol)

            # 2. Pre-LLM Атомарная Броня (< 0.1 мс, 0 токенов)
            now_pre_ms = self._now_ms_fn()
            guard_drop = await self._run_pre_llm_guards(
                event, primary_symbol, match.matched_symbols, sym_terms, match.prefilter_ts_ms, now_pre_ms,
                has_hard_rule=(match.hard_rule_side is not None),
            )
            if guard_drop is not None:
                return guard_drop

            # 2б. Извлечение релевантной 72ч памяти ленты для сопоставления в LLM
            mem_ctx, mem_hits = (
                self.news_memory.query_context(event, primary_symbol, match.matched_symbols, now_ms=now_pre_ms)
                if self.news_memory is not None
                else ("", 0)
            )
            match_for_t1 = dataclasses.replace(match, memory_context=mem_ctx) if mem_ctx else match

            # 3. Tier-1 Semantic Classifier (fast_api | hybrid | rule_lexicon)
            t1_start = time.perf_counter()
            try:
                verdict = await self.classifier.classify(match_for_t1, primary_symbol)
            except Exception as exc:
                t1_ms = (time.perf_counter() - t1_start) * 1000.0
                self.logger.warning(
                    f"[PIPE_T1_ERR] ev={ev_short} sym={primary_symbol} feed={feed_s} "
                    f"t1={t1_ms:.1f}ms err={type(exc).__name__}: {str(exc)[:220]} | {txt_s}"
                )
                lat = LatencyVector(
                    event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
                    match.prefilter_ts_ms, self._now_ms_fn(),
                )
                return PipelineOutcome(
                    event.event_id, "DROPPED_CLASSIFIER_ERR", primary_symbol, None, f"CLASSIFIER_ERR:{type(exc).__name__}", None, None, lat
                )
            t1_ms = (time.perf_counter() - t1_start) * 1000.0

            has_next = (idx + 1) < len(candidates)
            if verdict.side == "NEUTRAL":
                if not verdict.entity_match and has_next:
                    next_sym = candidates[idx + 1]
                    dec_tag = f"FALLBACK_NEXT({next_sym})"
                else:
                    dec_tag = "DROP_NEUTRAL"
            elif cl_cfg.block_if_rumor and verdict.is_rumor:
                dec_tag = "DROP_RUMOR"
            elif verdict.confidence_ratio < cl_cfg.min_confidence_ratio or verdict.impact_score < cl_cfg.min_impact_score:
                low_parts = []
                if verdict.confidence_ratio < cl_cfg.min_confidence_ratio:
                    low_parts.append(f"c={verdict.confidence_ratio:.2f}<{cl_cfg.min_confidence_ratio:.2f}")
                if verdict.impact_score < cl_cfg.min_impact_score:
                    low_parts.append(f"i={verdict.impact_score}<{cl_cfg.min_impact_score}")
                dec_tag = f"DROP_LOW_SCORE({'|'.join(low_parts)})"
            else:
                dec_tag = "PASS_T1"

            self.logger.info(
                f"[PIPE_T1] ev={ev_short} sym={primary_symbol} feed={feed_s} eng={verdict.engine} "
                f"side={verdict.side} conf={verdict.confidence_ratio:.2f} imp={verdict.impact_score} "
                f"rumor={verdict.is_rumor} recap={verdict.is_price_recap} ent_ok={verdict.entity_match} "
                f"novel={verdict.is_novel_catalyst} mem={mem_hits} "
                f"dec={dec_tag} t1={t1_ms:.1f}ms reason=\"{verdict.reason}\" | {txt_s}"
            )
            if self.news_memory is not None and not dec_tag.startswith("FALLBACK_NEXT"):
                self.news_memory.record_event(
                    event, primary_symbol, match.matched_symbols, decision=dec_tag,
                    side=verdict.side, impact_score=verdict.impact_score, summary_hint=verdict.reason,
                    now_ms=verdict.classify_ts_ms, force_flush=(dec_tag == "PASS_T1"),
                )

            if verdict.side == "NEUTRAL":
                self.gate.record_neutral_verdict(primary_symbol, sym_terms, now_ms=verdict.classify_ts_ms)
                if not verdict.entity_match and has_next:
                    next_sym = candidates[idx + 1]
                    self.logger.info(
                        f"[PIPE_FALLBACK] ev={ev_short} from={primary_symbol}(ent_ok=False) -> next={next_sym} "
                        f"feed={feed_s} terms=[{','.join(match.terms_for(next_sym)[:4])}] | {txt_s}"
                    )
                    continue
                lat = LatencyVector(
                    event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
                    match.prefilter_ts_ms, verdict.classify_ts_ms,
                )
                self._emit_telemetry("news.verdict", {"symbol": primary_symbol, "verdict": verdict.side, "reason": verdict.reason, "latency": lat.to_dict()})
                return PipelineOutcome(event.event_id, "DROPPED_NEUTRAL", primary_symbol, "NEUTRAL", verdict.reason, verdict, None, lat)
            break

        assert verdict is not None

        def _drop_post_t1(status: str, side_v: Any, reason_v: str, g_dec: Any = None) -> PipelineOutcome:
            assert verdict is not None
            lat_v = LatencyVector(
                event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
                match.prefilter_ts_ms, verdict.classify_ts_ms, g_dec.gate_ts_ms if g_dec is not None else None,
            )
            return PipelineOutcome(event.event_id, status, primary_symbol, side_v, reason_v, verdict, g_dec, lat_v)

        if cl_cfg.block_if_rumor and verdict.is_rumor:
            return _drop_post_t1("DROPPED_RUMOR", verdict.side, "IS_RUMOR")

        if verdict.confidence_ratio < cl_cfg.min_confidence_ratio or verdict.impact_score < cl_cfg.min_impact_score:
            reason = f"LOW_SCORE(conf={verdict.confidence_ratio:.2f},impact={verdict.impact_score})"
            return _drop_post_t1("DROPPED_LOW_SCORE", verdict.side, reason)

        off_ok, off_reason = self.gate.check_equity_offhours(
            primary_symbol, event, verdict.impact_score, now_ms=verdict.classify_ts_ms
        )
        if not off_ok:
            if self.news_memory is not None:
                self.news_memory.record_event(
                    event, primary_symbol, match.matched_symbols, decision="DROP_OFFHOURS",
                    side=verdict.side, impact_score=verdict.impact_score, summary_hint=verdict.reason,
                    now_ms=verdict.classify_ts_ms, force_flush=False,
                )
            self.logger.info(f"[PIPE_GUARD] ev={ev_short} sym={primary_symbol} feed={feed_s} stage=OFFHOURS action=DROP reason={off_reason} | {txt_s}")
            return _drop_post_t1("DROPPED_OFFHOURS", verdict.side, off_reason)

        self.stats["tier1_signals"] += 1
        signal_side = verdict.side  # LONG | SHORT

        if not self.trading_enabled:
            return _drop_post_t1("SKIPPED_PAUSED", signal_side, "TRADING_PAUSED")

        # Точка 2: повторная lock-free проверка антиделистера прямо перед Gate/ордером!
        delist_now = self._check_delisting(primary_symbol)
        if delist_now is not None:
            if self.fsm.is_in_position(primary_symbol) and self.fsm.get_active_side(primary_symbol) != signal_side:
                await self.broker.submit_close_market_async(primary_symbol, reason="DELISTING")
                self.fsm.sync_closed(primary_symbol, reason="DELISTING")
            return _drop_post_t1("BLOCKED_DELISTING", signal_side, "DELISTING_CACHE")

        # Проверка same-side ДО Gate
        cur_open_side = self.fsm.get_active_side(primary_symbol)
        if cur_open_side == signal_side:
            self.stats["fsm_skipped"] += 1
            self.logger.info(
                f"[FSM_SKIP] sym={primary_symbol} feed={feed_s} state=IN_POSITION({cur_open_side}) "
                f"sig={signal_side} action=DROP reason=FSM_SAME_SIDE_OPEN ev={ev_short} | {txt_s}"
            )
            return _drop_post_t1("SKIPPED_ALREADY_OPEN", signal_side, "FSM_SAME_SIDE_OPEN")

        is_opposite_candidate = (cur_open_side is not None and cur_open_side != signal_side)

        # 4. Microstructure Gate (Анти-FOMO, спред, ликвидность, свежесть, кросс-фидовые кулдауны)
        gate_start = time.perf_counter()
        now_ms = self._now_ms_fn()
        gate_dec = self.gate.evaluate(
            primary_symbol,
            signal_side,
            event,
            now_ms=now_ms,
            is_opposite_flip=is_opposite_candidate,
        )
        gate_ms = (time.perf_counter() - gate_start) * 1000.0
        spr_s = f"{gate_dec.spread_ratio:.5f}" if gate_dec.spread_ratio is not None else "n/a"
        d3_s = f"{gate_dec.short_delta_ratio:+.4f}" if gate_dec.short_delta_ratio is not None else "n/a"
        d60_s = f"{gate_dec.macro_delta_ratio:+.4f}" if gate_dec.macro_delta_ratio is not None else "n/a"
        top_s = f"${gate_dec.top_book_notional_usd:.0f}" if gate_dec.top_book_notional_usd is not None else "n/a"

        self.logger.info(
            f"[PIPE_GATE] ev={ev_short} sym={primary_symbol} feed={feed_s} side={signal_side} "
            f"res={'PASS' if gate_dec.allowed else 'BLOCK'} reason={gate_dec.reason} age={gate_dec.event_age_ms}ms "
            f"spr={spr_s} d3s={d3_s} d60s={d60_s} top={top_s} gate={gate_ms:.2f}ms | {txt_s}"
        )

        if not gate_dec.allowed:
            self.stats["gate_blocked"] += 1
            if self.news_memory is not None:
                self.news_memory.record_event(
                    event, primary_symbol, match.matched_symbols, decision="GATE_BLOCK",
                    side=signal_side, impact_score=verdict.impact_score, summary_hint=gate_dec.reason,
                    now_ms=now_ms, force_flush=False,
                )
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

        # 6. Атомарный захват слота в Position FSM (< 5 мкс, БЕЗ I/O под локом!)
        fsm_dec = await self.fsm.try_acquire_signal(
            symbol=primary_symbol,
            signal_side=signal_side,
            event_id=event.event_id,
            feed=feed_s,
            title=event.title,
            max_open_positions=self.passport.capital.max_open_positions,
            exit_on_opposite_news=self.passport.entry_execution.exit_on_opposite_news,
            opposite_flip_min_hold_sec=self.passport.microstructure_gate.opposite_flip_min_hold_sec,
            is_sec_8k=self.gate.is_sec_8k(event),
            now_ms=now_ms,
        )
        if fsm_dec.action == "SKIP":
            self.stats["fsm_skipped"] += 1
            lat = LatencyVector(
                event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
                match.prefilter_ts_ms, verdict.classify_ts_ms, gate_dec.gate_ts_ms,
            )
            skip_status = "SKIPPED_MAX_POS" if fsm_dec.reason.startswith("MAX_OPEN_POSITIONS") else "SKIPPED_ALREADY_OPEN"
            return PipelineOutcome(event.event_id, skip_status, primary_symbol, signal_side, fsm_dec.reason, verdict, gate_dec, lat)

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
            source_title=" ".join((event.title or "").split())[:300],
        )

        # 7. Исполнение ВНЕ лока FSM (обычный вход либо ПАРАЛЛЕЛЬНЫЙ HEDGE-переворот!)
        self.stats["orders_submitted"] += 1
        exec_t0 = time.perf_counter()
        filled = False

        if fsm_dec.action == "REVERSE" and fsm_dec.prev_side is not None:
            try:
                close_ok, open_ok = await self.broker.submit_parallel_hedge_flip(
                    close_symbol=primary_symbol,
                    close_side=fsm_dec.prev_side,
                    open_plan=plan,
                    close_reason="OPPOSITE_NEWS",
                )
            except BaseException as exc:
                flip_ms = (time.perf_counter() - exec_t0) * 1000.0
                await self.fsm.commit_reverse(
                    primary_symbol, fsm_dec.prev_side, signal_side, False, False,
                    event.event_id, feed_s, event.title, flip_ms=flip_ms, now_ms=self._now_ms_fn(),
                    reason=type(exc).__name__,
                )
                raise
            flip_ms = (time.perf_counter() - exec_t0) * 1000.0
            ack_ts_ms = self._now_ms_fn()
            await self.fsm.commit_reverse(
                primary_symbol, fsm_dec.prev_side, signal_side, close_ok, open_ok,
                event.event_id, feed_s, event.title, flip_ms=flip_ms, now_ms=ack_ts_ms,
                reason="OPPOSITE_NEWS",
            )
            self.logger.info(
                f"[HEDGE_FLIP] sym={primary_symbol} feed={feed_s} {fsm_dec.prev_side}->{signal_side} "
                f"close_ok={close_ok} open_ok={open_ok} flip={flip_ms:.1f}ms ev={ev_short} | {txt_s}"
            )
            if close_ok and open_ok:
                self.stats["hedge_flips"] += 1
            filled = open_ok
        else:
            try:
                filled = await self.broker.submit_entry_order(plan)
            except BaseException as exc:
                ack_ms = (time.perf_counter() - exec_t0) * 1000.0
                await self.fsm.commit_open(
                    primary_symbol, signal_side, False, event.event_id, feed_s, event.title,
                    ack_ms=ack_ms, hot_ms=hot_ms, now_ms=self._now_ms_fn(), reason=type(exc).__name__,
                )
                raise
            ack_ms = (time.perf_counter() - exec_t0) * 1000.0
            ack_ts_ms = self._now_ms_fn()
            await self.fsm.commit_open(
                primary_symbol, signal_side, filled, event.event_id, feed_s, event.title,
                ack_ms=ack_ms, hot_ms=hot_ms, now_ms=ack_ts_ms,
            )

        lat = LatencyVector(
            event.event_id, event.source, primary_symbol, event.source_ts_ms, event.recv_ts_ms,
            match.prefilter_ts_ms, verdict.classify_ts_ms, gate_dec.gate_ts_ms, sent_ts_ms, ack_ts_ms,
        )

        if filled:
            self.stats["orders_filled"] += 1
            self.gate.record_entry(primary_symbol, now_ms=ack_ts_ms, side=signal_side)
            if self.news_memory is not None:
                self.news_memory.record_event(
                    event, primary_symbol, match.matched_symbols, decision="EXECUTED",
                    side=signal_side, impact_score=verdict.impact_score, summary_hint=verdict.reason,
                    now_ms=ack_ts_ms, force_flush=True,
                )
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
