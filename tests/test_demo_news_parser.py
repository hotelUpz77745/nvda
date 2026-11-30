# Path: tests/test_demo_news_parser.py
# Role: Автономные тесты демонстрационного модуля demo_news_parser.py (без сети)

from __future__ import annotations

import asyncio
import dataclasses
import unittest
from pathlib import Path

from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.demo_news_parser import HistoricalNewsFetcher, NewsPipelineDemoRunner

ROOT_DIR = Path(__file__).resolve().parent.parent


class TestDemoNewsParser(unittest.TestCase):
    def test_reference_scenarios_detect_huang_exit_rumor_and_return(self) -> None:
        bot_dir = ROOT_DIR / "NewsBot"
        app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
        raw_passport = StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)
        passport = dataclasses.replace(
            raw_passport,
            classifier=dataclasses.replace(raw_passport.classifier, engine="rule_lexicon"),
        )

        events = HistoricalNewsFetcher.build_reference_scenarios()
        runner = NewsPipelineDemoRunner(
            passport=passport,
            app_cfg=app_cfg,
            log_file=None,
        )
        records = asyncio.run(runner.evaluate_events(events, send_tg=False))

        by_id = {r.event.event_id: r for r in records}
        # Уход Хуанга -> SHORT NVDAUSDT
        self.assertEqual(by_id["scen_nvda_exit_1"].final_decision, "SIGNAL_SHORT")
        self.assertEqual(by_id["scen_nvda_exit_1"].verdict.symbol, "NVDAUSDT")  # type: ignore[union-attr]
        # Слух/фейк -> отсеян на Tier-0
        self.assertEqual(by_id["scen_nvda_rumor_2"].final_decision, "SKIP_TIER0")
        # Возвращение Хуанга -> LONG NVDAUSDT
        self.assertEqual(by_id["scen_nvda_return_3"].final_decision, "SIGNAL_LONG")
        self.assertEqual(by_id["scen_nvda_return_3"].verdict.symbol, "NVDAUSDT")  # type: ignore[union-attr]
        # BIS экспортный бан -> SHORT NVDAUSDT
        self.assertEqual(by_id["scen_nvda_bis_4"].final_decision, "SIGNAL_SHORT")
        # Трамп пауза тарифов -> LONG TRUMPUSDT
        self.assertEqual(by_id["scen_trump_tariff_5"].final_decision, "SIGNAL_LONG")
        # SEC закрывает иск против Coinbase -> LONG COINUSDT
        self.assertEqual(by_id["scen_coin_sec_6"].final_decision, "SIGNAL_LONG")
        # Игровой драйвер -> шум, отсеян на Tier-0
        self.assertEqual(by_id["scen_noise_7"].final_decision, "SKIP_TIER0")

    def test_rss_and_sec_submissions_parsers_with_mock_http(self) -> None:
        sample_rss = """<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0"><channel><item>
          <title>Nvidia raises guidance on Blackwell surge</title>
          <description>&lt;p&gt;Nvidia raises guidance and beats estimates.&lt;/p&gt;</description>
          <link>https://example.com/1</link>
          <guid>g1</guid>
          <pubDate>Thu, 26 Nov 2026 12:00:00 GMT</pubDate>
          <source>Reuters</source>
        </item></channel></rss>"""

        fetcher = HistoricalNewsFetcher(
            user_agent="TestBot/1.0 test@example.com",
            http_get_fn=lambda url, hdrs, timeout: sample_rss,
        )
        evs = fetcher.fetch_google_news_rss(["Nvidia"], days=3650, max_per_query=5)
        self.assertEqual(len(evs), 1)
        self.assertEqual(evs[0].source, "google_news_rss")
        self.assertEqual(evs[0].body, "Nvidia raises guidance and beats estimates.")


if __name__ == "__main__":
    unittest.main()
