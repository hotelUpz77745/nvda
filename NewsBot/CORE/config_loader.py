# Path: NewsBot/CORE/config_loader.py
# Role: Строгий загрузчик и валидатор конфигураций NewsBot/NewsPaper (правило ['key'] и SSOT)

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from NewsBot.CORE.models import OrderKind


@dataclass(frozen=True, slots=True)
class CapitalConfig:
    """Капитал и режим сайзинга слота (SSOT из app.json['active_strategies'])."""

    start_balance_usd: float
    leverage_display: int
    max_open_positions: Optional[int]
    sizing_mode: str
    reinvest_notional_equity_ratio: float
    fixed_notional_usd: float
    risk_parity_risk_per_trade_usd: float = 5.0
    risk_parity_min_notional_usd: float = 10.0
    risk_parity_max_notional_usd: float = 500.0


@dataclass(frozen=True, slots=True)
class WatchlistEntityConfig:
    """Карта сущностей одного торгуемого тикера для Tier-0 префильтра."""

    symbol: str
    aliases: Tuple[str, ...]
    sec_cik: Optional[str]
    high_priority_terms: Tuple[str, ...]
    negation_terms: Tuple[str, ...]
    exclude_terms: Tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class PrefilterConfig:
    """Конфигурация Tier-0 детерминированного префильтра."""

    proximity_max_chars: int
    negation_window_chars: int
    sec_8k_hard_rule_items: Tuple[str, ...]
    hard_long_phrases: Tuple[str, ...]
    hard_short_phrases: Tuple[str, ...]
    max_entity_offset_chars: Optional[int] = 420


@dataclass(frozen=True, slots=True)
class NewsMemoryConfig:
    """Конфигурация персистентной 72ч памяти новостной ленты (привязка к монетам + кросс-темы + чистка хвоста)."""

    enabled: bool = True
    retention_hours: float = 72.0
    max_items_per_symbol: int = 40
    max_total_items: int = 250
    prompt_max_items: int = 6
    prompt_max_chars: int = 900
    exact_story_dedup_hours: float = 24.0
    exact_story_similarity_ratio: float = 0.86


@dataclass(frozen=True, slots=True)
class ClassifierConfig:
    """Конфигурация Tier-1 классификатора смысла и направления."""

    engine: str
    min_confidence_ratio: float
    min_impact_score: int
    block_if_rumor: bool
    bullish_terms: Tuple[str, ...]
    bearish_terms: Tuple[str, ...]
    rumor_terms: Tuple[str, ...]
    onnx_model_path: Optional[str]
    onnx_tokenizer_path: Optional[str]
    onnx_max_seq_len: int
    slm_endpoint_url: Optional[str]
    slm_model_name: Optional[str]
    slm_timeout_sec: float
    fast_api_url: Optional[str]
    fast_api_model: Optional[str]
    fast_api_key_env: str
    fast_api_timeout_sec: float
    polarity_flip_terms: Tuple[str, ...] = ()
    polarity_flip_window_chars: int = 36
    hybrid_fallback_engine: str = "fast_api"
    hybrid_fast_min_confidence_ratio: float = 0.88
    editorial_terms: Tuple[str, ...] = ()
    local_nlp_enabled: bool = True
    local_nlp_conflict_threshold: float = 0.35
    local_nlp_rescue_threshold: float = 0.60
    local_nlp_fuzzy_threshold_ratio: float = 0.88
    fast_api_keepalive_enabled: bool = True
    fast_api_keepalive_interval_sec: float = 25.0
    fast_api_idle_warmup_sec: float = 20.0
    fast_api_enforce_entity_match: bool = True
    fast_api_block_price_recap: bool = True
    fast_api_block_non_novel: bool = True
    fast_api_fallback_models: Tuple[str, ...] = ("qwen/qwen3.8-27b", "openai/gpt-oss-20b")
    fast_api_429_max_wait_sec: float = 0.35


@dataclass(frozen=True, slots=True)
class MicrostructureGateConfig:
    """Конфигурация Анти-FOMO гейта (стаканные проверки отключаются через orderbook_guards_enabled)."""

    max_event_age_ms: int
    max_quote_age_ms: int
    chase_window_sec: float
    max_chase_move_ratio: float
    macro_chase_window_sec: float
    max_macro_chase_move_ratio: float
    max_chase_atr_multiplier: Optional[float]
    orderbook_guards_enabled: bool
    max_spread_ratio: float
    min_top_book_notional_usd: Optional[float]
    symbol_cooldown_sec: float
    rolling_history_sec: float
    max_15m_chase_atr_multiplier: Optional[float] = None
    same_direction_burst_window_sec: float = 120.0
    max_same_direction_burst_entries: Optional[int] = None
    rss_story_cooldown_sec: Optional[float] = None
    rss_story_sources: Tuple[str, ...] = ()
    sec_edgar_max_event_age_ms: int = 90000
    in_position_llm_cooldown_sec: float = 300.0
    opposite_flip_min_hold_sec: float = 300.0
    post_entry_hard_cooldown_sec: float = 300.0
    same_direction_story_cooldown_sec: Optional[float] = 1800.0
    no_follow_cooldown_sec: Optional[float] = 3600.0
    stop_loss_cooldown_sec: Optional[float] = 1800.0
    neutral_trigger_echo_cooldown_sec: Optional[float] = 300.0


@dataclass(frozen=True, slots=True)
class EntryExecutionConfig:
    """Конфигурация типа входного ордера и буфера проскальзывания."""

    order_type: OrderKind
    ioc_slippage_cap_ratio: float
    exit_on_opposite_news: bool
    auto_ioc_above_notional_usd: Optional[float] = None
    fsm_pending_timeout_sec: float = 15.0


@dataclass(frozen=True, slots=True)
class StopLossAtrConfig:
    timeframe: str
    period: int
    multiplier: float
    refresh_sec: float
    fallback_distance_from_entry_ratio: Optional[float]


@dataclass(frozen=True, slots=True)
class StopLossFixedConfig:
    distance_from_entry_ratio: float


@dataclass(frozen=True, slots=True)
class StopLossConfig:
    """Режим виртуального стоп-лосса в стиле sizing: 'atr' | 'fixed_pct_from_entry' | 'none'."""

    mode: str
    atr: StopLossAtrConfig
    fixed_pct_from_entry: StopLossFixedConfig


@dataclass(frozen=True, slots=True)
class BreakevenConfig:
    enabled: bool
    trigger_atr_multiplier: float
    trigger_profit_ratio: float
    offset_profit_ratio: float


@dataclass(frozen=True, slots=True)
class EarlyNoFollowConfig:
    enabled: bool
    check_after_sec: float
    min_favorable_move_ratio: float
    min_favorable_atr_multiplier: float = 0.0
    adverse_cut_loss_ratio: Optional[float] = None
    mid_hold_check_sec: Optional[float] = None
    mid_hold_min_profit_ratio: float = 0.0


@dataclass(frozen=True, slots=True)
class ImpulseExhaustionConfig:
    peak_stall_enabled: bool
    peak_stall_sec: float
    peak_stall_min_profit_ratio: float
    volume_decay_enabled: bool
    volume_window_sec: float
    volume_decay_ratio: float
    volume_decay_min_profit_ratio: float
    volume_decay_pullback_ratio: float


@dataclass(frozen=True, slots=True)
class TrailingConfig:
    enabled: bool
    activation_atr_multiplier: float
    activation_fixed_ratio: float
    callback_atr_multiplier: float
    callback_fixed_ratio: float


@dataclass(frozen=True, slots=True)
class ExitManagementConfig:
    """5-слойная конфигурация виртуальных выходов (Breakeven, EarlyKill, Stall/Volume, ATR-Trailing, MaxHold)."""

    take_profit_ratio: Optional[float]
    breakeven: BreakevenConfig
    early_no_follow_through: EarlyNoFollowConfig
    impulse_exhaustion: ImpulseExhaustionConfig
    trailing: TrailingConfig
    max_hold_sec: Optional[float]


@dataclass(frozen=True, slots=True)
class NewsStrategyPassport:
    """Типизированный и провалидированный паспорт новостной импульсной стратегии."""

    strategy_id: str
    enabled: bool
    symbols: Tuple[str, ...]
    capital: CapitalConfig
    stop_loss: StopLossConfig
    watchlist_entities: Dict[str, WatchlistEntityConfig]
    prefilter: PrefilterConfig
    classifier: ClassifierConfig
    microstructure_gate: MicrostructureGateConfig
    entry_execution: EntryExecutionConfig
    exit_management: ExitManagementConfig
    passport_tier: str = "PROD_MIN"
    required_env_keys: Tuple[str, ...] = ()
    feeds_override: Dict[str, Any] = None  # type: ignore[assignment]
    news_memory: NewsMemoryConfig = NewsMemoryConfig()


class StrictConfigLoader:
    """Загружает JSON-конфиги строго через ['key'] без скрытых .get(..., default)."""

    FORBIDDEN_PASSPORT_KEYS: Tuple[str, ...] = (
        "symbols",
        "enabled",
        "capital",
        "sizing",
        "max_open_positions",
    )
    FORBIDDEN_SLOT_KEYS: Tuple[str, ...] = (
        "stop_loss",
        "exit_management",
        "entry_execution",
    )

    @staticmethod
    def read_json(path: Path) -> Dict[str, Any]:
        p = Path(path)
        if not p.exists():
            raise FileNotFoundError(f"Config file not found: {p}")
        with p.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, dict):
            raise ValueError(f"Expected JSON object in {p}")
        return data

    @classmethod
    def load_strategy_passport(
        cls,
        path: Path,
        slot_cfg: Dict[str, Any],
        slot_id: str,
    ) -> NewsStrategyPassport:
        raw = cls.read_json(path)
        return cls.parse_strategy_passport(raw=raw, slot_cfg=slot_cfg, slot_id=slot_id)

    @classmethod
    def load_primary_slot_passport(cls, bot_dir: Path, app_cfg: Dict[str, Any]) -> NewsStrategyPassport:
        strategies_dir = (Path(bot_dir) / str(app_cfg["paths"]["strategies_dir"])).resolve()
        for sid, s_cfg in app_cfg["active_strategies"].items():
            if not isinstance(s_cfg, dict) or not bool(s_cfg["enabled"]):
                continue
            return cls.load_strategy_passport(
                path=strategies_dir / str(s_cfg["passport"]),
                slot_cfg=s_cfg,
                slot_id=str(sid),
            )
        raise ValueError("No enabled strategy slot found in app_cfg['active_strategies']")

    @classmethod
    def parse_strategy_passport(
        cls,
        raw: Dict[str, Any],
        slot_cfg: Dict[str, Any],
        slot_id: str,
    ) -> NewsStrategyPassport:
        forb_p = [k for k in cls.FORBIDDEN_PASSPORT_KEYS if k in raw]
        if forb_p:
            raise ValueError(
                f"SSOT violation in passport '{raw['strategy_id']}': keys {forb_p} belong strictly to app.json['active_strategies']"
            )
        forb_s = [k for k in cls.FORBIDDEN_SLOT_KEYS if k in slot_cfg]
        if forb_s:
            raise ValueError(
                f"SSOT violation in active_strategies['{slot_id}']: keys {forb_s} belong strictly to strategy passport"
            )

        sz_raw = slot_cfg["sizing"]
        sz_mode = str(sz_raw["mode"]).strip().lower()
        reinv_raw = sz_raw["reinvest"]
        fix_raw = sz_raw["fixed"]
        rp_raw = sz_raw["risk_parity_atr"]
        max_pos_raw = slot_cfg["max_open_positions"]

        capital = CapitalConfig(
            start_balance_usd=float(slot_cfg["start_balance_usd"]),
            leverage_display=int(sz_raw["leverage_display"]),
            max_open_positions=int(max_pos_raw) if max_pos_raw is not None else None,
            sizing_mode=sz_mode,
            reinvest_notional_equity_ratio=float(reinv_raw["notional_equity_ratio"]),
            fixed_notional_usd=float(fix_raw["notional_usd"]),
            risk_parity_risk_per_trade_usd=float(rp_raw["risk_per_trade_usd"]),
            risk_parity_min_notional_usd=float(rp_raw["min_notional_usd"]),
            risk_parity_max_notional_usd=float(rp_raw["max_notional_usd"]),
        )
        symbols = tuple(str(s).upper().strip() for s in slot_cfg["symbols"])

        entities: Dict[str, WatchlistEntityConfig] = {}
        for sym_key, ent in raw["watchlist_entities"].items():
            sym_u = str(sym_key).upper().strip()
            cik_raw = ent["sec_cik"]
            entities[sym_u] = WatchlistEntityConfig(
                symbol=sym_u,
                aliases=tuple(str(a).strip() for a in ent["aliases"] if str(a).strip()),
                sec_cik=str(cik_raw).strip() if cik_raw is not None else None,
                high_priority_terms=tuple(str(t).strip() for t in ent["high_priority_terms"] if str(t).strip()),
                negation_terms=tuple(str(n).strip() for n in ent["negation_terms"] if str(n).strip()),
                exclude_terms=tuple(str(x).strip() for x in ent["exclude_terms"] if str(x).strip()),
            )

        pf_raw = raw["prefilter"]
        max_ent_off = pf_raw["max_entity_offset_chars"]
        prefilter = PrefilterConfig(
            proximity_max_chars=int(pf_raw["proximity_max_chars"]),
            negation_window_chars=int(pf_raw["negation_window_chars"]),
            sec_8k_hard_rule_items=tuple(str(i).strip() for i in pf_raw["sec_8k_hard_rule_items"]),
            hard_long_phrases=tuple(str(p).strip() for p in pf_raw["hard_long_phrases"]),
            hard_short_phrases=tuple(str(p).strip() for p in pf_raw["hard_short_phrases"]),
            max_entity_offset_chars=int(max_ent_off) if max_ent_off is not None else None,
        )

        nm_raw = raw["news_memory"]
        news_memory = NewsMemoryConfig(
            enabled=bool(nm_raw["enabled"]),
            retention_hours=float(nm_raw["retention_hours"]),
            max_items_per_symbol=int(nm_raw["max_items_per_symbol"]),
            max_total_items=int(nm_raw["max_total_items"]),
            prompt_max_items=int(nm_raw["prompt_max_items"]),
            prompt_max_chars=int(nm_raw["prompt_max_chars"]),
            exact_story_dedup_hours=float(nm_raw["exact_story_dedup_hours"]),
            exact_story_similarity_ratio=float(nm_raw["exact_story_similarity_ratio"]),
        )

        cl_raw = raw["classifier"]
        classifier = ClassifierConfig(
            engine=str(cl_raw["engine"]).strip().lower(),
            min_confidence_ratio=float(cl_raw["min_confidence_ratio"]),
            min_impact_score=int(cl_raw["min_impact_score"]),
            block_if_rumor=bool(cl_raw["block_if_rumor"]),
            bullish_terms=tuple(str(t).strip() for t in cl_raw["bullish_terms"]),
            bearish_terms=tuple(str(t).strip() for t in cl_raw["bearish_terms"]),
            rumor_terms=tuple(str(t).strip() for t in cl_raw["rumor_terms"]),
            onnx_model_path=str(cl_raw["onnx_model_path"]) if cl_raw["onnx_model_path"] is not None else None,
            onnx_tokenizer_path=str(cl_raw["onnx_tokenizer_path"]) if cl_raw["onnx_tokenizer_path"] is not None else None,
            onnx_max_seq_len=int(cl_raw["onnx_max_seq_len"]),
            slm_endpoint_url=str(cl_raw["slm_endpoint_url"]) if cl_raw["slm_endpoint_url"] is not None else None,
            slm_model_name=str(cl_raw["slm_model_name"]) if cl_raw["slm_model_name"] is not None else None,
            slm_timeout_sec=float(cl_raw["slm_timeout_sec"]),
            fast_api_url=str(cl_raw["fast_api_url"]) if cl_raw["fast_api_url"] is not None else None,
            fast_api_model=str(cl_raw["fast_api_model"]) if cl_raw["fast_api_model"] is not None else None,
            fast_api_key_env=str(cl_raw["fast_api_key_env"]).strip(),
            fast_api_timeout_sec=float(cl_raw["fast_api_timeout_sec"]),
            polarity_flip_terms=tuple(str(t).strip() for t in cl_raw["polarity_flip_terms"]),
            polarity_flip_window_chars=int(cl_raw["polarity_flip_window_chars"]),
            hybrid_fallback_engine=str(cl_raw["hybrid_fallback_engine"]).strip().lower(),
            hybrid_fast_min_confidence_ratio=float(cl_raw["hybrid_fast_min_confidence_ratio"]),
            editorial_terms=tuple(str(t).strip() for t in cl_raw["editorial_terms"]),
            local_nlp_enabled=bool(cl_raw["local_nlp_enabled"]),
            local_nlp_conflict_threshold=float(cl_raw["local_nlp_conflict_threshold"]),
            local_nlp_rescue_threshold=float(cl_raw["local_nlp_rescue_threshold"]),
            local_nlp_fuzzy_threshold_ratio=float(cl_raw["local_nlp_fuzzy_threshold_ratio"]),
            fast_api_keepalive_enabled=bool(cl_raw["fast_api_keepalive_enabled"]),
            fast_api_keepalive_interval_sec=float(cl_raw["fast_api_keepalive_interval_sec"]),
            fast_api_idle_warmup_sec=float(cl_raw["fast_api_idle_warmup_sec"]),
            fast_api_enforce_entity_match=bool(cl_raw["fast_api_enforce_entity_match"]),
            fast_api_block_price_recap=bool(cl_raw["fast_api_block_price_recap"]),
            fast_api_block_non_novel=bool(cl_raw["fast_api_block_non_novel"]),
            fast_api_fallback_models=tuple(str(m).strip() for m in cl_raw["fast_api_fallback_models"] if str(m).strip()),
            fast_api_429_max_wait_sec=float(cl_raw["fast_api_429_max_wait_sec"]),
        )

        mg_raw = raw["microstructure_gate"]
        min_book = mg_raw["min_top_book_notional_usd"]
        chase_atr = mg_raw["max_chase_atr_multiplier"]
        chase_15m = mg_raw["max_15m_chase_atr_multiplier"]
        max_burst = mg_raw["max_same_direction_burst_entries"]
        rss_story_cd = mg_raw["rss_story_cooldown_sec"]
        same_dir_story_cd = mg_raw["same_direction_story_cooldown_sec"]
        no_follow_cd = mg_raw["no_follow_cooldown_sec"]
        stop_loss_cd = mg_raw["stop_loss_cooldown_sec"]
        neutral_echo_cd = mg_raw["neutral_trigger_echo_cooldown_sec"]
        gate = MicrostructureGateConfig(
            max_event_age_ms=int(mg_raw["max_event_age_ms"]),
            max_quote_age_ms=int(mg_raw["max_quote_age_ms"]),
            chase_window_sec=float(mg_raw["chase_window_sec"]),
            max_chase_move_ratio=float(mg_raw["max_chase_move_ratio"]),
            macro_chase_window_sec=float(mg_raw["macro_chase_window_sec"]),
            max_macro_chase_move_ratio=float(mg_raw["max_macro_chase_move_ratio"]),
            max_chase_atr_multiplier=float(chase_atr) if chase_atr is not None else None,
            orderbook_guards_enabled=bool(mg_raw["orderbook_guards_enabled"]),
            max_spread_ratio=float(mg_raw["max_spread_ratio"]),
            min_top_book_notional_usd=float(min_book) if min_book is not None else None,
            symbol_cooldown_sec=float(mg_raw["symbol_cooldown_sec"]),
            rolling_history_sec=float(mg_raw["rolling_history_sec"]),
            max_15m_chase_atr_multiplier=float(chase_15m) if chase_15m is not None else None,
            same_direction_burst_window_sec=float(mg_raw["same_direction_burst_window_sec"]),
            max_same_direction_burst_entries=int(max_burst) if max_burst is not None else None,
            rss_story_cooldown_sec=float(rss_story_cd) if rss_story_cd is not None else None,
            rss_story_sources=tuple(str(s).strip().lower() for s in mg_raw["rss_story_sources"] if str(s).strip()),
            sec_edgar_max_event_age_ms=int(mg_raw["sec_edgar_max_event_age_ms"]),
            in_position_llm_cooldown_sec=float(mg_raw["in_position_llm_cooldown_sec"]),
            opposite_flip_min_hold_sec=float(mg_raw["opposite_flip_min_hold_sec"]),
            post_entry_hard_cooldown_sec=float(mg_raw["post_entry_hard_cooldown_sec"]),
            same_direction_story_cooldown_sec=float(same_dir_story_cd) if same_dir_story_cd is not None else None,
            no_follow_cooldown_sec=float(no_follow_cd) if no_follow_cd is not None else None,
            stop_loss_cooldown_sec=float(stop_loss_cd) if stop_loss_cd is not None else None,
            neutral_trigger_echo_cooldown_sec=float(neutral_echo_cd) if neutral_echo_cd is not None else None,
        )

        ee_raw = raw["entry_execution"]
        ord_type = str(ee_raw["order_type"]).upper().strip()
        if ord_type not in ("LIMIT_IOC", "MARKET"):
            raise ValueError(f"Unsupported entry_execution.order_type: {ord_type}")
        auto_ioc = ee_raw["auto_ioc_above_notional_usd"]
        entry_exec = EntryExecutionConfig(
            order_type=ord_type,  # type: ignore[arg-type]
            ioc_slippage_cap_ratio=float(ee_raw["ioc_slippage_cap_ratio"]),
            exit_on_opposite_news=bool(ee_raw["exit_on_opposite_news"]),
            auto_ioc_above_notional_usd=float(auto_ioc) if auto_ioc is not None else None,
            fsm_pending_timeout_sec=float(ee_raw["fsm_pending_timeout_sec"]),
        )

        sl_raw = raw["stop_loss"]
        sl_atr_raw = sl_raw["atr"]
        sl_fix_raw = sl_raw["fixed_pct_from_entry"]
        fb_raw = sl_atr_raw["fallback_distance_from_entry_ratio"]
        stop_loss = StopLossConfig(
            mode=str(sl_raw["mode"]).strip().lower(),
            atr=StopLossAtrConfig(
                timeframe=str(sl_atr_raw["timeframe"]).strip(),
                period=int(sl_atr_raw["period"]),
                multiplier=float(sl_atr_raw["multiplier"]),
                refresh_sec=float(sl_atr_raw["refresh_sec"]),
                fallback_distance_from_entry_ratio=float(fb_raw) if fb_raw is not None else None,
            ),
            fixed_pct_from_entry=StopLossFixedConfig(
                distance_from_entry_ratio=float(sl_fix_raw["distance_from_entry_ratio"]),
            ),
        )

        ex_raw = raw["exit_management"]
        be_raw = ex_raw["breakeven"]
        nf_raw = ex_raw["early_no_follow_through"]
        ie_raw = ex_raw["impulse_exhaustion"]
        tr_raw = ex_raw["trailing"]
        exit_mgmt = ExitManagementConfig(
            take_profit_ratio=float(ex_raw["take_profit_ratio"]) if ex_raw["take_profit_ratio"] is not None else None,
            breakeven=BreakevenConfig(
                enabled=bool(be_raw["enabled"]),
                trigger_atr_multiplier=float(be_raw["trigger_atr_multiplier"]),
                trigger_profit_ratio=float(be_raw["trigger_profit_ratio"]),
                offset_profit_ratio=float(be_raw["offset_profit_ratio"]),
            ),
            early_no_follow_through=EarlyNoFollowConfig(
                enabled=bool(nf_raw["enabled"]),
                check_after_sec=float(nf_raw["check_after_sec"]),
                min_favorable_move_ratio=float(nf_raw["min_favorable_move_ratio"]),
                min_favorable_atr_multiplier=float(nf_raw["min_favorable_atr_multiplier"]),
                adverse_cut_loss_ratio=float(nf_raw["adverse_cut_loss_ratio"]) if nf_raw["adverse_cut_loss_ratio"] is not None else None,
                mid_hold_check_sec=float(nf_raw["mid_hold_check_sec"]) if nf_raw["mid_hold_check_sec"] is not None else None,
                mid_hold_min_profit_ratio=float(nf_raw["mid_hold_min_profit_ratio"]),
            ),
            impulse_exhaustion=ImpulseExhaustionConfig(
                peak_stall_enabled=bool(ie_raw["peak_stall_enabled"]),
                peak_stall_sec=float(ie_raw["peak_stall_sec"]),
                peak_stall_min_profit_ratio=float(ie_raw["peak_stall_min_profit_ratio"]),
                volume_decay_enabled=bool(ie_raw["volume_decay_enabled"]),
                volume_window_sec=float(ie_raw["volume_window_sec"]),
                volume_decay_ratio=float(ie_raw["volume_decay_ratio"]),
                volume_decay_min_profit_ratio=float(ie_raw["volume_decay_min_profit_ratio"]),
                volume_decay_pullback_ratio=float(ie_raw["volume_decay_pullback_ratio"]),
            ),
            trailing=TrailingConfig(
                enabled=bool(tr_raw["enabled"]),
                activation_atr_multiplier=float(tr_raw["activation_atr_multiplier"]),
                activation_fixed_ratio=float(tr_raw["activation_fixed_ratio"]),
                callback_atr_multiplier=float(tr_raw["callback_atr_multiplier"]),
                callback_fixed_ratio=float(tr_raw["callback_fixed_ratio"]),
            ),
            max_hold_sec=float(ex_raw["max_hold_sec"]) if ex_raw["max_hold_sec"] is not None else None,
        )

        passport = NewsStrategyPassport(
            strategy_id=str(slot_id),
            enabled=bool(slot_cfg["enabled"]),
            symbols=symbols,
            capital=capital,
            stop_loss=stop_loss,
            watchlist_entities=entities,
            prefilter=prefilter,
            classifier=classifier,
            microstructure_gate=gate,
            entry_execution=entry_exec,
            exit_management=exit_mgmt,
            passport_tier=str(raw["passport_tier"]).strip().upper(),
            required_env_keys=tuple(str(k).strip() for k in raw["required_env_keys"] if str(k).strip()),
            feeds_override=dict(raw["feeds_override"]) if isinstance(raw["feeds_override"], dict) else {},
            news_memory=news_memory,
        )
        cls._validate_passport(passport)
        return passport

    @staticmethod
    def _validate_passport(p: NewsStrategyPassport) -> None:
        if not p.symbols:
            raise ValueError("Strategy symbols list must not be empty")
        if p.capital.start_balance_usd <= 0.0:
            raise ValueError("start_balance_usd must be positive")
        if p.capital.sizing_mode not in ("reinvest", "fixed", "risk_parity_atr"):
            raise ValueError(f"Unsupported sizing.mode: {p.capital.sizing_mode}")
        if p.capital.sizing_mode == "reinvest" and p.capital.reinvest_notional_equity_ratio <= 0.0:
            raise ValueError("reinvest.notional_equity_ratio must be positive")
        if p.capital.sizing_mode == "fixed" and p.capital.fixed_notional_usd <= 0.0:
            raise ValueError("fixed.notional_usd must be positive")
        if p.capital.sizing_mode == "risk_parity_atr" and p.capital.risk_parity_risk_per_trade_usd <= 0.0:
            raise ValueError("risk_parity_atr.risk_per_trade_usd must be positive")
        if p.capital.max_open_positions is not None and p.capital.max_open_positions < 1:
            raise ValueError("max_open_positions must be >= 1 or null")

        if p.classifier.engine not in ("rule_lexicon", "hybrid", "onnx_encoder", "slm_logit", "fast_api"):
            raise ValueError(f"Unsupported classifier.engine: {p.classifier.engine}")
        if not (0.0 < p.classifier.min_confidence_ratio <= 1.0):
            raise ValueError("classifier.min_confidence_ratio must be in (0, 1]")
        if not (1 <= p.classifier.min_impact_score <= 10):
            raise ValueError("classifier.min_impact_score must be in [1, 10]")
        if p.classifier.fast_api_429_max_wait_sec < 0.0:
            raise ValueError("classifier.fast_api_429_max_wait_sec must be >= 0")

        mg = p.microstructure_gate
        if mg.max_event_age_ms <= 0 or mg.max_quote_age_ms <= 0:
            raise ValueError("microstructure_gate age limits must be > 0 ms")
        if mg.max_chase_move_ratio <= 0.0 or mg.max_macro_chase_move_ratio <= 0.0:
            raise ValueError("microstructure_gate chase ratios must be positive")
        if mg.max_chase_atr_multiplier is not None and mg.max_chase_atr_multiplier <= 0.0:
            raise ValueError("microstructure_gate.max_chase_atr_multiplier must be positive or null")
        if mg.rolling_history_sec < mg.macro_chase_window_sec:
            raise ValueError("microstructure_gate.rolling_history_sec must be >= macro_chase_window_sec")
        if mg.rss_story_cooldown_sec is not None and mg.rss_story_cooldown_sec <= 0.0:
            raise ValueError("microstructure_gate.rss_story_cooldown_sec must be positive or null")

        sl = p.stop_loss
        if sl.mode not in ("atr", "fixed_pct_from_entry", "none"):
            raise ValueError(f"Unsupported stop_loss.mode: {sl.mode}")
        if sl.atr.period < 1 or sl.atr.multiplier <= 0.0 or sl.atr.refresh_sec <= 0.0:
            raise ValueError("stop_loss.atr period/multiplier/refresh_sec must be positive")
        if sl.fixed_pct_from_entry.distance_from_entry_ratio <= 0.0:
            raise ValueError("stop_loss.fixed_pct_from_entry.distance_from_entry_ratio must be positive")

        ex = p.exit_management
        if ex.take_profit_ratio is not None and ex.take_profit_ratio <= 0.0:
            raise ValueError("exit_management.take_profit_ratio must be positive or null")
        if ex.trailing.activation_fixed_ratio <= 0.0 or ex.trailing.callback_fixed_ratio <= 0.0:
            raise ValueError("trailing fixed ratios must be positive")
        if ex.trailing.activation_atr_multiplier <= 0.0 or ex.trailing.callback_atr_multiplier <= 0.0:
            raise ValueError("trailing atr multipliers must be positive")
        if ex.max_hold_sec is not None and ex.max_hold_sec <= 0.0:
            raise ValueError("exit_management.max_hold_sec must be positive or null")
