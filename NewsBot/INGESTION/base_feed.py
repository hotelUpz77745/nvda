# Path: NewsBot/INGESTION/base_feed.py
# Role: Абстрактный контракт источника новостей BaseNewsFeed (SRP + DI)

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from typing import Awaitable, Callable

from NewsBot.CORE.models import NewsEvent

NewsCallbackFn = Callable[[NewsEvent], Awaitable[None]]


def is_placeholder_secret(value: str) -> bool:
    """Проверяет, является ли ключ пустым или заглушкой из .env."""
    v = value.strip()
    if not v:
        return True
    upper = v.upper()
    return upper.startswith("PLACEHOLDER_") or upper.startswith("REPLACE_WITH_")


class BaseNewsFeed(ABC):
    """Единый интерфейс для любого WS/HTTP/Mock источника новостей."""

    def __init__(self, feed_name: str):
        self.feed_name: str = str(feed_name).strip()
        self._stop = asyncio.Event()
        self._connected: bool = False
        self.events_emitted: int = 0

    @property
    def is_connected(self) -> bool:
        return self._connected

    def stop(self) -> None:
        self._stop.set()

    @abstractmethod
    async def run(self, on_event: NewsCallbackFn) -> None:
        """Запускает цикл приёма новостей до вызова stop()."""
        raise NotImplementedError

    async def aclose(self) -> None:
        """Освобождает сетевые ресурсы."""
        self.stop()
        self._connected = False
