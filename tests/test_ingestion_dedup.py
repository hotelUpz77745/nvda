# Path: tests/test_ingestion_dedup.py
# Role: Тесты домена INGESTION: дедупликация гонки фидов, парсинг Tree/Synoptic/SEC 8-K/TruthSocial

from __future__ import annotations

import asyncio
import unittest

from NewsBot.CORE.models import NewsEvent
from NewsBot.INGESTION.deduplicator import EventDeduplicator
from NewsBot.INGESTION.feed_hub import MultiFeedIngestionHub
from NewsBot.INGESTION.replay_mock_feed import ReplayMockFeed
from NewsBot.INGESTION.rss_poller_feed import FreeRssMultiPollerFeed, RssFeedEndpoint, RssPollerConfig
from NewsBot.INGESTION.sec_edgar_feed import SecEdgarConfig, SecEdgarFeed
from NewsBot.INGESTION.synoptic_feed import SynopticWsFeed
from NewsBot.INGESTION.telegram_stream_feed import TelegramStreamConfig, TelegramStreamFeed
from NewsBot.INGESTION.tree_news_feed import TreeNewsConfig, TreeNewsWsFeed
from NewsBot.INGESTION.truth_social_feed import TruthSocialPollerFeed

SAMPLE_EDGAR_ATOM = """<?xml version="1.0" encoding="ISO-8859-1" ?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <entry>
    <title>8-K - NVIDIA CORP (0001045810) (Filer)</title>
    <link rel="alternate" type="text/html" href="https://www.sec.gov/Archives/edgar/data/1045810/000104581026000012-index.htm"/>
    <summary type="html">Item 5.02 Departure of Directors or Certain Officers; Jensen Huang reinstated as CEO</summary>
    <updated>2026-11-27T01:00:00-05:00</updated>
    <id>urn:tag:sec.gov,2008:accession-number=0001045810-26-000012</id>
  </entry>
</feed>
"""


class TestIngestionAndDedup(unittest.TestCase):
    def test_deduplicator_first_wins_across_different_feeds(self) -> None:
        clock = [100.0]
        dedup = EventDeduplicator(ring_size=100, ttl_sec=60.0, now_fn=lambda: clock[0])

        ev1 = NewsEvent(
            event_id="tree_1",
            source="tree_news",
            author="Bloomberg",
            title="NVIDIA reinstates Jensen Huang as CEO!",
            body="",
            url="https://example.com/nvda-ceo?utm_source=twitter",
            source_ts_ms=1700000000000,
            recv_ts_ms=1700000000100,
        )
        ev2_same_text = NewsEvent(
            event_id="syn_999",
            source="synoptic",
            author="Reuters",
            title="Nvidia reinstates Jensen Huang as CEO",
            body="",
            url="https://other.com/news",
            source_ts_ms=1700000000050,
            recv_ts_ms=1700000000300,
        )
        ev3_same_url = NewsEvent(
            event_id="syn_1000",
            source="synoptic",
            author="Reuters",
            title="Different headline text",
            body="",
            url="https://example.com/nvda-ceo?utm_source=web",
            source_ts_ms=1700000000060,
            recv_ts_ms=1700000000400,
        )

        self.assertFalse(dedup.is_duplicate(ev1))
        self.assertTrue(dedup.is_duplicate(ev2_same_text))
        self.assertTrue(dedup.is_duplicate(ev3_same_url))

        # Перепечатки с разными суффиксами издателей (- CNBC / - Axios / - WSJ) отсекаются как дубли
        ev_cnbc = NewsEvent("r1", "google_news_rss", "CNBC", "Tesla approves Cybercab production launch - CNBC", "", None, 1000, 1001)
        ev_axios = NewsEvent("r2", "google_news_rss", "Axios", "Tesla Approves Cybercab Production Launch - Axios", "", None, 2000, 2001)
        ev_cbs = NewsEvent("r3", "google_news_rss", "CBS", "Tesla approves production Cybercab launch - CBS News", "", None, 3000, 3001)
        self.assertFalse(dedup.is_duplicate(ev_cnbc))
        self.assertTrue(dedup.is_duplicate(ev_axios))
        self.assertTrue(dedup.is_duplicate(ev_cbs))

        clock[0] = 170.0
        self.assertFalse(dedup.is_duplicate(ev1))

    def test_parsers_tree_synoptic_sec_truth_social(self) -> None:
        tree_ev = TreeNewsWsFeed.parse_payload(
            {
                "_id": "t1",
                "title": "NVDA CEO returns",
                "url": "https://x.com/1",
                "time": 1700000000,
                "coin": "NVDA",
                "mainStock": "TSLA",
                "stockSuggestions": [{"ticker": "COIN"}],
                "symbols": ["MSTR_USDT"],
            }
        )
        self.assertIsNotNone(tree_ev)
        assert tree_ev is not None
        self.assertEqual(tree_ev.source_ts_ms, 1700000000000)
        self.assertIn("NVDAUSDT", tree_ev.raw_symbols)
        self.assertIn("TSLAUSDT", tree_ev.raw_symbols)
        self.assertIn("COINUSDT", tree_ev.raw_symbols)
        self.assertIn("MSTRUSDT", tree_ev.raw_symbols)

        syn_ev = SynopticWsFeed.parse_payload(
            {"data": {"id": "s1", "headline": "Trump pauses tariffs", "publishedAt": "2026-11-27T00:00:00Z", "tickers": ["TRUMP"]}}
        )
        self.assertIsNotNone(syn_ev)
        assert syn_ev is not None
        self.assertIn("TRUMPUSDT", syn_ev.raw_symbols)

        sec_cfg = SecEdgarConfig(True, False, "", "SEC_API_KEY", "", "SEC_EDGAR_USER_AGENT", 3.0, 5.0)
        sec_feed = SecEdgarFeed(sec_cfg, cik_to_symbol={"0001045810": "NVDAUSDT"})
        sec_events = sec_feed.parse_atom_xml(SAMPLE_EDGAR_ATOM)
        self.assertEqual(len(sec_events), 1)
        self.assertEqual(sec_events[0].sec_form_type, "8-K")
        self.assertIn("5.02", sec_events[0].sec_items)
        self.assertIn("NVDAUSDT", sec_events[0].raw_symbols)

        ts_ev = TruthSocialPollerFeed.parse_status(
            {"id": "123", "content": "<p>BIG NEWS: <b>Tariffs paused</b> for 90 days!</p>", "created_at": "2026-11-27T00:00:00Z", "account": {"username": "realDonaldTrump"}}
        )
        self.assertIsNotNone(ts_ev)
        assert ts_ev is not None
        self.assertEqual(ts_ev.body, "BIG NEWS: Tariffs paused for 90 days!")

    def test_multi_feed_hub_race_dedup(self) -> None:
        ev_fast = NewsEvent("id1", "tree_news", "db", "Nvidia reinstates Jensen Huang", "", None, 1000, 1005)
        ev_slow = NewsEvent("id2", "synoptic", "syn", "Nvidia reinstates Jensen Huang", "", None, 1000, 1020)

        hub = MultiFeedIngestionHub(
            feeds=[ReplayMockFeed([ev_fast], feed_name="fast"), ReplayMockFeed([ev_slow], delay_sec=0.01, feed_name="slow")],
            deduplicator=EventDeduplicator(ring_size=50, ttl_sec=60.0),
        )
        received = []

        async def _run() -> None:
            async def _on_ev(e: NewsEvent) -> None:
                received.append(e)

            await hub.start(_on_ev)
            await asyncio.sleep(0.05)
            await hub.stop()

        asyncio.run(_run())
        self.assertEqual(len(received), 1)
        self.assertEqual(received[0].source, "tree_news")
        self.assertEqual(hub.total_dropped_duplicates, 1)

    def test_free_rss_multi_poller_parses_rss_and_dedups_seen(self) -> None:
        sample_rss = """<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0"><channel><title>PRN</title>
          <item>
            <title>NVIDIA Reinstates Jensen Huang as CEO</title>
            <link>https://prn.example/nvda1</link>
            <guid>prn_1</guid>
            <pubDate>Thu, 26 Nov 2026 14:00:00 GMT</pubDate>
            <description><![CDATA[<p>Board votes unanimously.</p>]]></description>
          </item>
        </channel></rss>"""
        events = FreeRssMultiPollerFeed.parse_rss_xml(sample_rss, "prnewswire", max_items=5, recv_ts_ms=5000)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].source, "rss_prnewswire")
        self.assertEqual(events[0].title, "NVIDIA Reinstates Jensen Huang as CEO")
        self.assertEqual(events[0].body, "Board votes unanimously.")

        # Проверяем конфигурацию Tree News free anonymous mode
        tree_cfg = TreeNewsConfig.from_dict(
            {
                "enabled": True,
                "ws_url": "wss://news.treeofalpha.com/ws",
                "api_key_env": "TREE_NEWS_API_KEY",
                "ping_sec": 15.0,
                "reconnect_min_sec": 1.0,
                "reconnect_max_sec": 25.0,
                "allow_anonymous_free": True,
                "ignore_sources": ["Blogs"],
            }
        )
        self.assertTrue(tree_cfg.allow_anonymous_free)
        self.assertEqual(tree_cfg.ignore_sources, ("blogs",))
        rss_cfg = RssPollerConfig(True, 20.0, 8.0, 10, (RssFeedEndpoint("prnewswire", "https://example.com/rss"),))
        poller = FreeRssMultiPollerFeed(rss_cfg, xml_fetcher=lambda _u: sample_rss)
        got = []

        async def _poll_twice() -> None:
            async def _on(e: NewsEvent) -> None:
                got.append(e)

            await poller._poll_single(rss_cfg.feeds[0], _on, warmup=False)
            await poller._poll_single(rss_cfg.feeds[0], _on, warmup=False)

        asyncio.run(_poll_twice())
        self.assertEqual(len(got), 1)

    def test_telegram_stream_feed_parser_and_config(self) -> None:
        cfg = TelegramStreamConfig.from_dict(
            {
                "enabled": True,
                "api_id_env": "TG_API_ID",
                "api_hash_env": "TG_API_HASH",
                "session_path": "NewsBot/CACHE/tg_news_stream",
                "channels": ["@TreeNewsFeed", "WalterBloomberg"],
                "auto_join_channels": True,
            }
        )
        self.assertEqual(cfg.channels, ("TreeNewsFeed", "WalterBloomberg"))
        self.assertTrue(cfg.auto_join_channels)
        ev = TelegramStreamFeed.parse_message_text(
            msg_id=42,
            channel="@TreeNewsFeed",
            raw_text="BREAKING: $NVDA board reinstates Jensen Huang as CEO immediately\nMore details soon.",
            msg_ts_ms=1700000000000,
            recv_ts_ms=1700000000120,
        )
        self.assertIsNotNone(ev)
        assert ev is not None
        self.assertEqual(ev.source, "tg_treenewsfeed")
        self.assertEqual(ev.author, "@treenewsfeed")
        self.assertIn("NVDAUSDT", ev.raw_symbols)
        self.assertEqual(ev.url, "https://t.me/treenewsfeed/42")


if __name__ == "__main__":
    unittest.main()
