# Path: NewsBot/CORE/config_models.py
# Role: Типизированные иммутабельные датаклассы конфигурации стратегий NewsBot/NewsPaper

from __future__ import annotations

from dataclasses import dataclass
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
    equity_symbols: Tuple[str, ...] = ("NVDAUSDT", "TSLAUSDT", "MSTRUSDT", "COINUSDT")
    equity_offhours_filter_enabled: bool = True
    equity_offhours_start_utc: int = 22
    equity_offhours_end_utc: int = 9
    equity_offhours_min_impact_score: int = 9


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
    equity_trigger_profit_ratio: Optional[float] = None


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
