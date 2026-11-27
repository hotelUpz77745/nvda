# Path: NewsBot/INGESTION/replay_mock_feed.py
# Role: Детерминированный мок-фид новостей для юнит-тестов и ручной обкатки NewsPaper

from __future__ import annotations

import asyncio
from typing import Iterable, List

from NewsBot.CORE.models import NewsEvent
from NewsBot.INGESTION.base_feed import BaseNewsFeed, NewsCallbackFn


class ReplayMockFeed(BaseNewsFeed):
    """Инжектирует заранее заданные NewsEvent с опциональной задержкой между ними."""

    def __init__(self, events: Iterable[NewsEvent], delay_sec: float = 0.0, feed_name: str = "replay_mock"):
        super().__init__(feed_name=feed_name)
        self._events: List[NewsEvent] = list(events)
        self._delay_sec: float = float(delay_sec)

    async def run(self, on_event: NewsCallbackFn) -> None:
        self._connected = True
        try:
            for ev in self._events:
                if self._stop.is_set():
                    break
                if self._delay_sec > 0.0:
                    await asyncio.sleep(self._delay_sec)
                self.events_emitted += 1
                await on_event(ev)
        finally:
            self._connected = False
