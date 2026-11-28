# Path: tests/test_clean_cache.py
# Role: Юнит-тесты сервиса очистки кэша NVDA (clean_cache.py: paper/prod/all + защита .session и specifications.json)

from __future__ import annotations

import shutil
import tempfile
import unittest
from pathlib import Path

from clean_cache import NewsCacheCleaner, format_bytes


class TestNewsCacheCleaner(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="test_nvda_clean_"))

        # NewsPaper структура
        for rel in (
            "NewsPaper/CFG/runtime/news_impulse_paper/trumpusdt.json",
            "NewsPaper/ANALYTICS/LEDGERS/trades_ledger_news_impulse_paper.csv",
            "NewsPaper/ANALYTICS/STATS/analytics_news_impulse_paper.json",
            "NewsPaper/ANALYTICS/STATS/summary_news_impulse_paper.txt",
            "NewsPaper/logs/all.log",
            "NewsPaper/logs/all.log.1",
        ):
            p = self.tmp / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("paper_data", encoding="utf-8")

        # NewsBot структура (включая критические защищённые файлы в CACHE/)
        for rel in (
            "NewsBot/CFG/runtime/news_impulse_main/nvdausdt.json",
            "NewsBot/CACHE/specifications.json",
            "NewsBot/CACHE/tg_news_stream.session",
            "NewsBot/CACHE/tg_news_stream.session-journal",
            "NewsBot/CACHE/ipc/market_streamer.lock",
            "NewsBot/CACHE/agg_trades/NVDAUSDT_sample.json",
            "NewsBot/ANALYTICS/LEDGERS/trades_ledger_news_impulse_main.csv",
            "NewsBot/ANALYTICS/STATS/analytics_news_impulse_main.json",
            "NewsBot/ANALYTICS/REPORTS/backtest_report.md",
            "NewsBot/logs/all.log",
            "NewsAnalytics/DATA/telemetry.sqlite",
            "NewsAnalytics/logs/cold.log",
        ):
            p = self.tmp / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("prod_data", encoding="utf-8")

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_dry_run_deletes_nothing(self) -> None:
        cleaner = NewsCacheCleaner(project_root=self.tmp, target="all", dry_run=True)
        stats = cleaner.clean_all()
        self.assertGreater(stats["files_removed"], 0)
        self.assertTrue((self.tmp / "NewsPaper/logs/all.log").exists())
        self.assertTrue((self.tmp / "NewsBot/logs/all.log").exists())
        self.assertTrue((self.tmp / "NewsBot/CACHE/tg_news_stream.session").exists())

    def test_target_paper_only_cleans_paper_and_keeps_prod_untouched(self) -> None:
        cleaner = NewsCacheCleaner(project_root=self.tmp, target="paper", dry_run=False)
        stats = cleaner.clean_all()
        self.assertEqual(stats["errors"], [])

        # Весь NewsPaper очищен, корневые папки сохранены
        self.assertFalse((self.tmp / "NewsPaper/logs/all.log").exists())
        self.assertFalse((self.tmp / "NewsPaper/CFG/runtime/news_impulse_paper/trumpusdt.json").exists())
        self.assertFalse((self.tmp / "NewsPaper/ANALYTICS/LEDGERS/trades_ledger_news_impulse_paper.csv").exists())
        self.assertFalse((self.tmp / "NewsPaper/ANALYTICS/STATS/summary_news_impulse_paper.txt").exists())
        self.assertTrue((self.tmp / "NewsPaper/CFG/runtime").exists())
        self.assertTrue((self.tmp / "NewsPaper/logs").exists())

        # NewsBot и критический кэш вообще не тронуты!
        self.assertTrue((self.tmp / "NewsBot/logs/all.log").exists())
        self.assertTrue((self.tmp / "NewsBot/CACHE/tg_news_stream.session").exists())
        self.assertTrue((self.tmp / "NewsBot/CACHE/specifications.json").exists())

    def test_target_all_cleans_caches_but_protects_session_specs_and_agg_trades_by_default(self) -> None:
        cleaner = NewsCacheCleaner(project_root=self.tmp, target="all", dry_run=False)
        stats = cleaner.clean_all()
        self.assertEqual(stats["errors"], [])

        # Очищены логи, рантайм, аналитика, IPC-лок и Cold Path БД
        self.assertFalse((self.tmp / "NewsPaper/logs/all.log").exists())
        self.assertFalse((self.tmp / "NewsBot/logs/all.log").exists())
        self.assertFalse((self.tmp / "NewsBot/CFG/runtime/news_impulse_main/nvdausdt.json").exists())
        self.assertFalse((self.tmp / "NewsBot/CACHE/ipc/market_streamer.lock").exists())
        self.assertFalse((self.tmp / "NewsAnalytics/DATA/telemetry.sqlite").exists())

        # Защищённые критические файлы СОХРАНЕНЫ по умолчанию!
        self.assertTrue((self.tmp / "NewsBot/CACHE/tg_news_stream.session").exists())
        self.assertTrue((self.tmp / "NewsBot/CACHE/tg_news_stream.session-journal").exists())
        self.assertTrue((self.tmp / "NewsBot/CACHE/specifications.json").exists())
        self.assertTrue((self.tmp / "NewsBot/CACHE/agg_trades/NVDAUSDT_sample.json").exists())
        self.assertTrue((self.tmp / "NewsBot/ANALYTICS/REPORTS/backtest_report.md").exists())
        self.assertEqual(stats["skipped"], 4)

    def test_explicit_drop_flags_remove_protected_files(self) -> None:
        cleaner = NewsCacheCleaner(
            project_root=self.tmp,
            target="prod",
            keep_specs=False,
            keep_sessions=False,
            keep_backtest_cache=False,
            include_reports=True,
            dry_run=False,
        )
        stats = cleaner.clean_all()
        self.assertEqual(stats["errors"], [])
        self.assertFalse((self.tmp / "NewsBot/CACHE/specifications.json").exists())
        self.assertFalse((self.tmp / "NewsBot/CACHE/tg_news_stream.session").exists())
        self.assertFalse((self.tmp / "NewsBot/CACHE/agg_trades").exists())
        self.assertFalse((self.tmp / "NewsBot/ANALYTICS/REPORTS/backtest_report.md").exists())

    def test_format_bytes(self) -> None:
        self.assertEqual(format_bytes(512), "512.0 B")
        self.assertIn("KB", format_bytes(2048))
        self.assertIn("MB", format_bytes(2 * 1024 * 1024))


if __name__ == "__main__":
    unittest.main()
