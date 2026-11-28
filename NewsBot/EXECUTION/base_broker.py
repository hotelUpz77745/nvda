# Path: NewsBot/EXECUTION/base_broker.py
# Role: Абстрактный контракт брокера исполнения ExecutionBroker (единый для PROD и PAPER, включая параллельный HEDGE-переворот)

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Dict, List, Optional, Sequence, Set, Tuple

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

    async def submit_close_market_async(self, symbol: str, reason: ExitReasonType = "MANUAL_CLOSE") -> bool:
        return self.submit_close_market(symbol, reason=reason)

    async def submit_parallel_hedge_flip(
        self,
        close_symbol: str,
        close_side: SideType,
        open_plan: OrderPlan,
        close_reason: ExitReasonType = "OPPOSITE_NEWS",
    ) -> Tuple[bool, bool]:
        """Параллельный HEDGE-переворот: закрывает старую ногу и открывает противоположную одновременно."""
        close_ok = await self.submit_close_market_async(close_symbol, reason=close_reason)
        open_ok = await self.submit_entry_order(open_plan) if close_ok else False
        return close_ok, open_ok

    @abstractmethod
    def check_virtual_triggers(
        self,
        now_ms: Optional[int] = None,
        skip_symbols: Optional[Set[str]] = None,
    ) -> List[ClosedTrade]:
        raise NotImplementedError
