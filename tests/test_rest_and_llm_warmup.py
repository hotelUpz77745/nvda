# Path: tests/test_rest_and_llm_warmup.py
# Role: Юнит-тесты прогрева POST /fapi/v1/order/test (Binance), прогрева Groq TLS (GET /models) и миграции CSV-леджера

from __future__ import annotations

import asyncio
import csv
import dataclasses
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any, Dict, List, Tuple

from API.BINANCE.rest_client import BinanceFuturesConfig, BinanceFuturesRestClient
from NewsBot.ANALYTICS.live_analytics import LiveAnalyticsManager
from NewsBot.CLASSIFIER.fast_api_classifier import FastApiLlmClassifier
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.CORE.models import ClosedTrade

ROOT_DIR = Path(__file__).resolve().parent.parent


class TestRestAndLlmWarmup(unittest.TestCase):
    def test_binance_signed_post_warmup_uses_official_order_test_and_respects_idle(self) -> None:
        async def _run() -> None:
            bot_dir = ROOT_DIR / "NewsBot"
            app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
            bf_cfg = BinanceFuturesConfig.from_dict(app_cfg["binance_futures"])
            self.assertTrue(bf_cfg.rest_keepalive_enabled)
            self.assertEqual(bf_cfg.rest_warmup_endpoint, "/fapi/v1/order/test")

            calls: List[Tuple[str, str, Dict[str, str], Dict[str, Any]]] = []

            async def _fake_async(method: str, url: str, headers: Dict[str, str], params: Any, timeout: float):
                calls.append((method, url, dict(headers), dict(params or {})))
                return {}

            # 1. С реальными (мок) ключами -> прогрев POST /fapi/v1/order/test с подписью HMAC-SHA256
            client = BinanceFuturesRestClient(
                bf_cfg, "K", "S", api_key="test_api_key", api_secret="test_api_secret", async_transport=_fake_async
            )
            ok_force = await client.post_warmup.warmup_once(force=True)
            self.assertTrue(ok_force)
            self.assertEqual(len(calls), 1)
            method, url, headers, params = calls[0]
            self.assertEqual(method, "POST")
            self.assertTrue(url.endswith("/fapi/v1/order/test"))
            self.assertEqual(headers["X-MBX-APIKEY"], "test_api_key")
            self.assertIn("signature", params)
            self.assertEqual(params["symbol"], "BTCUSDT")
            self.assertEqual(params["positionSide"], "LONG")

            # 2. Сразу повторно (простой < 20с) -> пропускает, не спамит!
            ok_skip = await client.post_warmup.warmup_once(force=False)
            self.assertFalse(ok_skip)
            self.assertEqual(len(calls), 1)

            # 3. Имитируем простой >= 20с -> снова шлёт прогревочный POST!
            client.last_post_mono = time.monotonic() - (bf_cfg.rest_idle_warmup_sec + 1.0)
            ok_idle = await client.post_warmup.warmup_once(force=False)
            self.assertTrue(ok_idle)
            self.assertEqual(len(calls), 2)
            await client.aclose()

            # 4. В PAPER режиме (rest_keepalive_enabled=False или пустые ключи) -> НИ ОДНОГО POST!
            paper_cfg = dataclasses.replace(bf_cfg, rest_keepalive_enabled=False)
            paper_client = BinanceFuturesRestClient(
                paper_cfg, "K", "S", api_key="", api_secret="", async_transport=_fake_async
            )
            self.assertFalse(await paper_client.post_warmup.warmup_once(force=True))
            self.assertEqual(len(calls), 2)
            await paper_client.aclose()

        asyncio.run(_run())

    def test_groq_fast_api_warmup_uses_models_endpoint_and_respects_idle(self) -> None:
        async def _run() -> None:
            bot_dir = ROOT_DIR / "NewsBot"
            app_cfg = StrictConfigLoader.read_json(bot_dir / "CFG" / "app.json")
            passport = StrictConfigLoader.load_primary_slot_passport(bot_dir, app_cfg)

            seen_urls: List[str] = []

            async def _fake_transport(url: str, headers: Dict[str, str], payload: Dict[str, Any], timeout: float):
                seen_urls.append(url)
                return {"data": []}

            clf = FastApiLlmClassifier(passport.classifier, api_key="gsk_fake_key", transport=_fake_transport)
            self.assertTrue(await clf.warmup_once(force=True))
            self.assertEqual(len(seen_urls), 1)
            self.assertTrue(seen_urls[0].endswith("/models"))

            # Сразу повторно (< 20с простоя) -> пропуск
            self.assertFalse(await clf.warmup_once(force=False))
            self.assertEqual(len(seen_urls), 1)

            # Простой >= 20с -> срабатывает снова
            clf.last_call_mono = time.monotonic() - (passport.classifier.fast_api_idle_warmup_sec + 1.0)
            self.assertTrue(await clf.warmup_once(force=False))
            self.assertEqual(len(seen_urls), 2)
            await clf.aclose()

        asyncio.run(_run())

    def test_live_analytics_csv_writes_headline_and_migrates_legacy_15col(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mgr = LiveAnalyticsManager("slot_csv", "PAPER", 1000.0, Path(tmp), symbols=["WLFIUSDT"])
            # Создаём старый 15-колоночный CSV (как на сервере Токио)
            with mgr.ledger_path.open("w", encoding="utf-8", newline="") as fh:
                w = csv.writer(fh)
                w.writerow([
                    "exit_utc", "symbol", "side", "qty", "entry_price", "exit_price",
                    "move_pct", "hold_sec", "gross_pnl_usd", "fees_usd", "net_pnl_usd",
                    "exit_reason", "source_feed", "source_event_id", "equity_after_usd",
                ])
                w.writerow([
                    "2026-11-28 06:12:41", "TRUMPUSDT", "SHORT", "100", "0.75", "0.751",
                    "-0.13", "90.0", "-0.1000", "0.0750", "-0.1750",
                    "NO_FOLLOW_THROUGH", "telegram_stream", "tg_1", "999.82",
                ])

            trade = ClosedTrade(
                symbol="WLFIUSDT", side="SHORT", qty=1000.0, entry_price=0.02, exit_price=0.018,
                entry_ts_ms=1_764_000_000_000, exit_ts_ms=1_764_000_090_000,
                stop_loss=0.022, take_profit=None, gross_pnl_usd=2.0, fees_usd=0.02, net_pnl_usd=1.98,
                exit_reason="TRAILING_STOP", source_feed="tree_news", source_event_id="ev_new",
                hot_path_latency_ms=285.4, source_title="WLFI USD1 depeg breaking headline",
            )
            mgr.record_closed_trade(trade, current_equity_usd=1001.80)

            with mgr.ledger_path.open("r", encoding="utf-8", newline="") as fh:
                rows = list(csv.reader(fh))
            self.assertEqual(len(rows), 3)
            self.assertEqual(rows[0][0], "entry_utc")
            self.assertEqual(rows[0][-1], "headline")
            self.assertEqual(len(rows[1]), 20)
            self.assertEqual(len(rows[2]), 20)
            self.assertEqual(rows[2][-1], "WLFI USD1 depeg breaking headline")


if __name__ == "__main__":
    unittest.main()
