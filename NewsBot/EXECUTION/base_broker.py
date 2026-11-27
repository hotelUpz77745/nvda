# Path: NewsBot/EXECUTION/base_broker.py
# Role: Абстрактный контракт брокера исполнения ExecutionBroker (единый для PROD и PAPER)

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Dict, List, Optional, Sequence

from NewsBot.CORE.models import BookTickerTick, ClosedTrade, ExitReasonType, OpenPosition, OrderPlan, SideType


class ExecutionBroker(ABC):
    """Скрывает различия между боевым Binance WS/REST брокером и бумажным PaperExecutionBroker."""

    @abstractmethod
    def on_book_ticker(self, tick: BookTickerTick) -> None:
        raise NotImplementedError

    @abstractmethod
    def on_price_tick(self, symbol: str, price: float, event_time_ms: Optional[int] = None) -> None:
        raise NotImplementedError

    @abstractmethod
    def restore_and_sync(self, symbols: Sequence[str]) -> int:
        raise NotImplementedError

    @abstractmethod
    def has_open_position(self, symbol: str) -> bool:
        raise NotImplementedError

    @abstractmethod
    def get_open_position(self, symbol: str) -> Optional[OpenPosition]:
        raise NotImplementedError

    @abstractmethod
    def get_open_position_side(self, symbol: str) -> Optional[SideType]:
        raise NotImplementedError

    @abstractmethod
    def open_positions_count(self) -> int:
        raise NotImplementedError

    @abstractmethod
    def get_all_open_positions(self) -> Dict[str, OpenPosition]:
        raise NotImplementedError

    @abstractmethod
    def get_equity_usd(self) -> float:
        raise NotImplementedError

    @abstractmethod
    async def submit_entry_order(self, plan: OrderPlan) -> bool:
        raise NotImplementedError

    @abstractmethod
    def submit_close_market(self, symbol: str, reason: ExitReasonType = "MANUAL_CLOSE") -> bool:
        raise NotImplementedError

    @abstractmethod
    def check_virtual_triggers(self, now_ms: Optional[int] = None) -> List[ClosedTrade]:
        raise NotImplementedError
