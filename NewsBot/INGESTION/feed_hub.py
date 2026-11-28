# Path: NewsBot/INGESTION/feed_hub.py
# Role: Мульти-фидовый хаб сбора новостей с центральной дедупликацией и телеметрией тишины

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Any, Callable, Dict, List, Optional, Sequence

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.models import NewsEvent
from NewsBot.INGESTION.base_feed import BaseNewsFeed, NewsCallbackFn
from NewsBot.INGESTION.deduplicator import EventDeduplicator
from NewsBot.INGESTION.rss_poller_feed import FreeRssMultiPollerFeed, RssPollerConfig
from NewsBot.INGESTION.sec_edgar_feed import SecEdgarConfig, SecEdgarFeed
from NewsBot.INGESTION.synoptic_feed import SynopticConfig, SynopticWsFeed
from NewsBot.INGESTION.telegram_stream_feed import TelegramStreamConfig, TelegramStreamFeed
from NewsBot.INGESTION.tree_news_feed import TreeNewsConfig, TreeNewsWsFeed
from NewsBot.INGESTION.truth_social_feed import TruthSocialConfig, TruthSocialPollerFeed


class MultiFeedIngestionHub:
    """
    Объединяет 2..N параллельных новостных фидов:
    - каждое входящее событие проходит через общий EventDeduplicator (первый пришёл — победил);
    - ведёт счётчики принятых/отброшенных дублей и время последнего события для WatchdogService.
    """

    def __init__(
        self,
        feeds: Sequence[BaseNewsFeed],
        deduplicator: EventDeduplicator,
        now_fn: Callable[[], float] = time.monotonic,
    ):
        self.feeds: List[BaseNewsFeed] = list(feeds)
        self.deduplicator = deduplicator
        self._now_fn = now_fn
        self.logger = UnifiedLogger("IngestionHub")

        self._tasks: List[asyncio.Task[None]] = []
        self._stop = asyncio.Event()
        self.total_unique_events: int = 0
        self.total_dropped_duplicates: int = 0
        self.last_event_mono: float = self._now_fn()

    @classmethod
    def from_app_config(
        cls,
        news_feeds_cfg: Dict[str, Any],
        cik_to_symbol: Optional[Dict[str, str]] = None,
        extra_feeds: Optional[Sequence[BaseNewsFeed]] = None,
    ) -> "MultiFeedIngestionHub":
        dedup = EventDeduplicator(
            ring_size=int(news_feeds_cfg["dedup_ring_size"]),
            ttl_sec=float(news_feeds_cfg["dedup_ttl_sec"]),
        )
        feeds: List[BaseNewsFeed] = []
        tree_cfg = TreeNewsConfig.from_dict(news_feeds_cfg["tree_news"])
        if tree_cfg.enabled:
            feeds.append(TreeNewsWsFeed(tree_cfg))

        syn_cfg = SynopticConfig.from_dict(news_feeds_cfg["synoptic"])
        if syn_cfg.enabled:
            feeds.append(SynopticWsFeed(syn_cfg))

        sec_cfg = SecEdgarConfig.from_dict(news_feeds_cfg["sec_edgar"])
        if sec_cfg.enabled:
            feeds.append(SecEdgarFeed(sec_cfg, cik_to_symbol=cik_to_symbol))

        ts_cfg = TruthSocialConfig.from_dict(news_feeds_cfg["truth_social"])
        if ts_cfg.enabled:
            feeds.append(TruthSocialPollerFeed(ts_cfg))

        rss_cfg = RssPollerConfig.from_dict(news_feeds_cfg["rss_poller"])
        if rss_cfg.enabled:
            feeds.append(FreeRssMultiPollerFeed(rss_cfg))

        tg_stream_cfg = TelegramStreamConfig.from_dict(news_feeds_cfg["telegram_stream"])
        if tg_stream_cfg.enabled:
            feeds.append(TelegramStreamFeed(tg_stream_cfg))

        if extra_feeds:
            feeds.extend(extra_feeds)
        return cls(feeds=feeds, deduplicator=dedup)

    @property
    def connected_feed_names(self) -> List[str]:
        return [f.feed_name for f in self.feeds if f.is_connected]

    @property
    def enabled_feed_names(self) -> List[str]:
        return [f.feed_name for f in self.feeds]

    async def handle_raw_event(self, event: NewsEvent, on_unique_event: NewsCallbackFn) -> bool:
        """Проверяет дубликат и при уникальности немедленно передаёт событие в Hot Path."""
        if self.deduplicator.is_duplicate(event):
            self.total_dropped_duplicates += 1
            return False
        self.total_unique_events += 1
        self.last_event_mono = self._now_fn()
        await on_unique_event(event)
        return True

    async def start(self, on_unique_event: NewsCallbackFn) -> None:
        self._stop.clear()
        self.last_event_mono = self._now_fn()

        async def _cb(ev: NewsEvent) -> None:
            await self.handle_raw_event(ev, on_unique_event)

        self._tasks = [
            asyncio.create_task(feed.run(_cb), name=f"feed_{feed.feed_name}")
            for feed in self.feeds
        ]
        self.logger.info(f"[INGESTION] Started {len(self._tasks)} feeds: {self.enabled_feed_names}")

    async def stop(self) -> None:
        self._stop.set()
        for feed in self.feeds:
            feed.stop()
        for t in list(self._tasks):
            t.cancel()
        for t in list(self._tasks):
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t
        self._tasks.clear()
        for feed in self.feeds:
            with contextlib.suppress(Exception):
                await feed.aclose()
