# Path: NewsBot/CORE/models.py
# Role: Иммутабельные доменные модели новостей, вердиктов, рыночных тиков, ордеров и позиций

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Literal, Optional, Tuple

SideType = Literal["LONG", "SHORT"]
VerdictSide = Literal["LONG", "SHORT", "NEUTRAL"]
OrderKind = Literal["LIMIT_IOC", "MARKET"]
ExitReasonType = Literal[
    "STOP_LOSS",
    "BREAKEVEN_STOP",
    "TAKE_PROFIT",
    "TRAILING_STOP",
    "NO_FOLLOW_THROUGH",
    "IMPULSE_STALL",
    "VOLUME_EXHAUSTION",
    "MAX_HOLD_TIMEOUT",
    "OPPOSITE_NEWS",
    "EQUITY_CUTOFF",
    "DELISTING",
    "MANUAL_CLOSE",
    "MANUAL_EXTERNAL_CLOSE",
]


@dataclass(frozen=True, slots=True)
class NewsEvent:
    """Нормализованное входящее новостное событие из любого адаптера INGESTION."""

    event_id: str
    source: str
    author: Optional[str]
    title: str
    body: str
    url: Optional[str]
    source_ts_ms: int
    recv_ts_ms: int
    sec_form_type: Optional[str] = None
    sec_items: Tuple[str, ...] = ()
    raw_symbols: Tuple[str, ...] = ()

    @property
    def combined_text(self) -> str:
        if self.title and self.body:
            return f"{self.title}\n{self.body}"
        return self.title or self.body


@dataclass(frozen=True, slots=True)
class PrefilterMatch:
    """Результат работы Tier-0 детерминированного префильтра (< 0.5 мс)."""

    event: NewsEvent
    matched_symbols: Tuple[str, ...]
    matched_terms: Tuple[str, ...]
    hard_rule_side: Optional[SideType]
    hard_rule_reason: Optional[str]
    prefilter_ts_ms: int
    symbol_terms: Tuple[Tuple[str, Tuple[str, ...]], ...] = ()
    memory_context: str = ""

    def terms_for(self, symbol: str) -> Tuple[str, ...]:
        sym_u = symbol.upper().strip()
        for s, terms in self.symbol_terms:
            if s == sym_u:
                return terms
        return self.matched_terms


@dataclass(frozen=True, slots=True)
class ClassificationVerdict:
    """Результат оценки смысла и направления события в Tier-1 классификаторе."""

    symbol: str
    side: VerdictSide
    confidence_ratio: float
    impact_score: int
    is_rumor: bool
    engine: str
    classify_ts_ms: int
    reason: str
    is_price_recap: bool = False
    entity_match: bool = True
    is_novel_catalyst: bool = True


@dataclass(frozen=True, slots=True)
class BookTickerTick:
    """Живой тик лучшего бида и аска Binance USD-M Futures (@bookTicker)."""

    symbol: str
    bid_price: float
    bid_qty: float
    ask_price: float
    ask_qty: float
    event_time_ms: int

    @property
    def mid_price(self) -> float:
        return (self.bid_price + self.ask_price) * 0.5

    @property
    def spread_ratio(self) -> float:
        mid = self.mid_price
        if mid <= 0.0:
            return 1.0
        return max(0.0, (self.ask_price - self.bid_price) / mid)


@dataclass(frozen=True, slots=True)
class AggTradeTick:
    """Живой тик агрегированной сделки Binance USD-M Futures (@aggTrade)."""

    symbol: str
    price: float
    qty: float
    event_time_ms: int
    is_buyer_maker: bool

    @property
    def notional_usd(self) -> float:
        return self.price * self.qty


@dataclass(frozen=True, slots=True)
class GateDecision:
    """Решение MicrostructureGate о допуске или блокировке входа."""

    allowed: bool
    reason: str
    gate_ts_ms: int
    spread_ratio: Optional[float]
    short_delta_ratio: Optional[float]
    macro_delta_ratio: Optional[float]
    event_age_ms: int
    top_book_notional_usd: Optional[float]


@dataclass(frozen=True, slots=True)
class PreparedOrderTemplate:
    """Предрасчитанная заготовка ордера в памяти (< 0.1 мс на извлечение в Hot Path)."""

    symbol: str
    side: SideType
    binance_side: Literal["BUY", "SELL"]
    order_type: OrderKind
    qty: float
    qty_str: str
    limit_price: Optional[float]
    limit_price_str: Optional[str]
    ref_price: float
    stop_loss: Optional[float]
    take_profit: Optional[float]
    updated_ts_ms: int
    entry_atr: Optional[float] = None


@dataclass(frozen=True, slots=True)
class OrderPlan:
    """Финальный план исполнения ордера, передаваемый в ExecutionBroker."""

    symbol: str
    side: SideType
    order_type: OrderKind
    qty: float
    qty_str: str
    entry_ref_price: float
    limit_price: Optional[float]
    limit_price_str: Optional[str]
    stop_loss: Optional[float]
    take_profit: Optional[float]
    signal_ts_ms: int
    max_hold_sec: Optional[float]
    source_event_id: str
    source_feed: str
    hot_path_latency_ms: float
    entry_atr: Optional[float] = None
    source_title: Optional[str] = None


@dataclass(frozen=True, slots=True)
class OpenPosition:
    """Активная открытая импульсная позиция с полями для 5-слойного выхода."""

    symbol: str
    side: SideType
    qty: float
    entry_price: float
    entry_ts_ms: int
    stop_loss: Optional[float]
    take_profit: Optional[float]
    peak_price: float
    trailing_active: bool
    max_hold_deadline_ms: Optional[int]
    entry_fee_usd: float
    source_event_id: Optional[str] = None
    source_feed: Optional[str] = None
    peak_ts_ms: Optional[int] = None
    breakeven_locked: bool = False
    peak_volume_usd: float = 0.0
    entry_atr: Optional[float] = None
    source_title: Optional[str] = None
    worst_price: Optional[float] = None


@dataclass(frozen=True, slots=True)
class ClosedTrade:
    """Закрытая сделка с полной финансовой и латентной телеметрией."""

    symbol: str
    side: SideType
    qty: float
    entry_price: float
    exit_price: float
    entry_ts_ms: int
    exit_ts_ms: int
    stop_loss: Optional[float]
    take_profit: Optional[float]
    gross_pnl_usd: float
    fees_usd: float
    net_pnl_usd: float
    exit_reason: ExitReasonType
    source_event_id: Optional[str] = None
    source_feed: Optional[str] = None
    hot_path_latency_ms: Optional[float] = None
    source_title: Optional[str] = None
    mfe_pct: Optional[float] = None
    mae_pct: Optional[float] = None


@dataclass(frozen=True, slots=True)
class LatencyVector:
    """Вектор задержек Hot Path в миллисекундах для сброса в Cold Path (ZMQ)."""

    event_id: str
    source: str
    symbol: Optional[str]
    source_ts_ms: int
    recv_ts_ms: int
    prefilter_ts_ms: Optional[int] = None
    classify_ts_ms: Optional[int] = None
    gate_ts_ms: Optional[int] = None
    order_sent_ts_ms: Optional[int] = None
    order_ack_ts_ms: Optional[int] = None

    @property
    def internal_hot_path_ms(self) -> float:
        end_ts = self.order_sent_ts_ms or self.gate_ts_ms or self.classify_ts_ms or self.prefilter_ts_ms or self.recv_ts_ms
        return max(0.0, float(end_ts - self.recv_ts_ms))

    def to_dict(self) -> Dict[str, Optional[int | float | str]]:
        return {
            "event_id": self.event_id,
            "source": self.source,
            "symbol": self.symbol,
            "source_ts_ms": self.source_ts_ms,
            "recv_ts_ms": self.recv_ts_ms,
            "prefilter_ts_ms": self.prefilter_ts_ms,
            "classify_ts_ms": self.classify_ts_ms,
            "gate_ts_ms": self.gate_ts_ms,
            "order_sent_ts_ms": self.order_sent_ts_ms,
            "order_ack_ts_ms": self.order_ack_ts_ms,
            "internal_hot_path_ms": self.internal_hot_path_ms,
        }


@dataclass(frozen=True, slots=True)
class PipelineOutcome:
    """Итог прохождения одного NewsEvent через весь Hot Path оркестратора."""

    event_id: str
    status: str
    symbol: Optional[str] = None
    side: Optional[VerdictSide] = None
    reason: str = ""
    verdict: Optional[ClassificationVerdict] = None
    gate: Optional[GateDecision] = None
    latency: Optional[LatencyVector] = None
    extra: Dict[str, object] = field(default_factory=dict)
