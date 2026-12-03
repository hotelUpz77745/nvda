# Path: tests/test_v4_5_news_memory_and_exits.py
# Role: Юнит-тесты патча v4.5: 72ч NewsMemoryStore, барьер is_novel_catalyst, Synoptic prefixes, max_entity_offset и выходы 5-45м

from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from NewsBot.CLASSIFIER.fast_api_classifier import FastApiLlmClassifier, _parse_retry_after_sec
from NewsBot.CORE.config_loader import (
    BreakevenConfig,
    EarlyNoFollowConfig,
    ExitManagementConfig,
    ImpulseExhaustionConfig,
    StrictConfigLoader,
    TrailingConfig,
)
from NewsBot.CORE.models import BookTickerTick, NewsEvent, OpenPosition
from NewsBot.CORE.orchestrator import NewsTradingOrchestrator
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager
from NewsBot.EXECUTION.runtime_state_store import NewsRuntimeStateStore
from NewsBot.INGESTION.synoptic_feed import SynopticConfig, SynopticWsFeed
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState
from NewsBot.MICROSTRUCTURE.microstructure_gate import MicrostructureGate
from NewsBot.MICROSTRUCTURE.precomputed_orders import PrecomputedOrderCache
from NewsBot.PREFILTER.entity_mapper import EntityWatchlistMapper
from NewsBot.PREFILTER.news_memory_store import NewsMemoryStore, distill_essence_note
from NewsBot.CORE.spec_manager import SpecManager
from NewsPaper.CORE.paper_broker import PaperExecutionBroker

ROOT = Path(__file__).resolve().parent.parent


class TestV45NewsMemoryAndExits(unittest.TestCase):
    def _load_prod_ai_passport(self):
        app_cfg = StrictConfigLoader.read_json(ROOT / "NewsPaper/CFG/app.json")
        return StrictConfigLoader.load_primary_slot_passport(ROOT / "NewsBot", app_cfg)

    def test_news_memory_persistence_tail_pruning_cross_topic_and_near_dup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cache_file = Path(td) / "news_memory_test.json"
            base_ms = 1_796_200_000_000  # ~Dec 2026
            clock = [base_ms]
            store = NewsMemoryStore(
                cache_file=cache_file,
                retention_hours=72.0,
                max_items_per_symbol=40,
                max_total_items=250,
                prompt_max_items=8,
                prompt_max_chars=1200,
                exact_story_dedup_hours=24.0,
                exact_story_similarity_ratio=0.86,
                now_ms_fn=lambda: clock[0],
            )

            # 1. Записываем старое событие (80 часов назад -> должно быть вычищено хвостом 72ч!)
            old_ev = NewsEvent(
                "ev_old", "rss", None,
                "Old Trump story from 80 hours ago", "", None,
                base_ms - 80 * 3_600_000, base_ms - 80 * 3_600_000,
            )
            store.record_event(old_ev, "TRUMPUSDT", ("TRUMPUSDT",), "STALE", now_ms=base_ms - 80 * 3_600_000, force_flush=True)

            # 2. Записываем свежее событие по TRUMPUSDT про World Liberty / USD1 (проверка тематического кросс-поиска!)
            e_trump_usd1 = NewsEvent(
                "ev_wlf_cross", "rss", None,
                "Trump-linked World Liberty Financial USD1 stablecoin faces OCC probe",
                "Regulators examine USD1 depeg and World Liberty Financial charter.",
                None, base_ms - 4 * 3_600_000, base_ms - 4 * 3_600_000,
            )
            store.record_event(
                e_trump_usd1, "TRUMPUSDT", ("TRUMPUSDT",), "STALE",
                now_ms=base_ms - 4 * 3_600_000, force_flush=True,
            )

            # 3. Записываем событие по NVDAUSDT про слушания Хуанга
            e_nvda = NewsEvent(
                "ev_nvda_1", "tg_walterbloomberg", "@walterbloomberg",
                "$NVDA - NVIDIA CEO JENSEN HUANG TO TESTIFY UNDER OATH BEFORE CONGRESS",
                "Lawmakers probing Nvidia Megaspeed export controls.",
                None, base_ms - 5 * 3_600_000, base_ms - 5 * 3_600_000,
            )
            store.record_event(
                e_nvda, "NVDAUSDT", ("NVDAUSDT",), "DROP_LOW_SCORE",
                side="SHORT", impact_score=7, summary_hint="CEO testimony export probe",
                now_ms=base_ms - 5 * 3_600_000, force_flush=True,
            )

            # 4. Перезагрузка с диска (имитация рестарта сервера) — 80ч хвост вычищен, 2 свежих живы
            store2 = NewsMemoryStore(cache_file=cache_file, retention_hours=72.0, now_ms_fn=lambda: clock[0])
            self.assertEqual(store2.size, 2)
            self.assertTrue(all(it.title != "Old Trump story from 80 hours ago" for it in store2.get_items()))

            # 5. Кросс-поиск по теме: новая новость по WLFIUSDT подтягивает запись TRUMPUSDT по токенам world/liberty/usd1/occ!
            q_wlfi = NewsEvent(
                "ev_wlfi_new", "tg_solidintel", "@solidintel",
                "World Liberty Financial USD1 stablecoin supply drops amid OCC probe", "", None,
                base_ms, base_ms,
            )
            ctx, hits = store2.query_context(q_wlfi, "WLFIUSDT", ("WLFIUSDT",), now_ms=base_ms)
            self.assertGreaterEqual(hits, 1)
            self.assertIn("RECENT NEWS MEMORY", ctx)
            self.assertIn("USD1 stablecoin faces OCC probe", ctx)
            # Компактные пометки сути (экономия токенов: без фид-мусора |FJ / $NVDA - / пустых отписок)
            note_clean = distill_essence_note(
                "$NVDA - BREAKING: Nvidia CEO Huang says Megaspeed diverted chips in 2025.|FJ",
                summary_hint="no clear actionable catalyst",
            )
            self.assertNotIn("$NVDA", note_clean)
            self.assertNotIn("|FJ", note_clean)
            self.assertNotIn("no clear actionable", note_clean)
            self.assertLessEqual(len(note_clean), 96)
            note_with_fact = distill_essence_note(
                "$NVDA - Nvidia CEO testifies before Senate",
                summary_hint="DOJ subpoena chip smuggling probe",
            )
            self.assertIn("DOJ subpoena", note_with_fact)

            # 6. Локальный MEMORY_DUP: буквальная перепечатка спустя 5 часов -> True (0 токенов)
            dup_nvda = NewsEvent(
                "ev_nvda_dup", "tg_solidintel", "@solidintel",
                "Nvidia CEO Jensen Huang to testify under oath before Congress", "", None,
                base_ms, base_ms,
            )
            is_dup, matched_it, sim = store2.find_near_duplicate(dup_nvda, "NVDAUSDT", now_ms=base_ms)
            self.assertTrue(is_dup)
            self.assertIsNotNone(matched_it)
            self.assertGreaterEqual(sim, 86.0)

            # 7. Принципиально новая эскалация (DOJ subpoena) НЕ считается дублем!
            doj_nvda = NewsEvent(
                "ev_nvda_doj", "tg_financialjuice", "@financialjuice",
                "US DOJ issues subpoenas to Nvidia for assistance in chip smuggling investigations", "", None,
                base_ms, base_ms,
            )
            is_dup_doj, _, _ = store2.find_near_duplicate(doj_nvda, "NVDAUSDT", now_ms=base_ms)
            self.assertFalse(is_dup_doj)

    def test_synoptic_ignores_newspaper_columns_and_entity_mapper_blocks_deep_reports(self) -> None:
        app_cfg = StrictConfigLoader.read_json(ROOT / "NewsPaper/CFG/app.json")
        syn_cfg = SynopticConfig.from_dict(app_cfg["news_feeds"]["synoptic"])
        self.assertIn("FORTUNE:", syn_cfg.ignore_title_prefixes)

        # FORTUNE колонка (L193) режется на входе SynopticWsFeed
        fortune_payload = {
            "data": {
                "id": "01M8SAG3B1QJ92",
                "text": "FORTUNE: JENSEN HUANG'S CHINA SYNDROME: HE BROKE NO TRADE LAWS<br>Nvidia CEO Jensen Huang testified...",
                "publishedAt": "2026-12-01T17:30:03.991Z",
            }
        }
        self.assertIsNone(
            SynopticWsFeed.parse_payload(fortune_payload, ignore_title_prefixes=syn_cfg.ignore_title_prefixes)
        )

        # Чистый breaking REUTERS проходит!
        reuters_payload = {
            "data": {
                "id": "01REUTERS1",
                "text": "REUTERS: US DOJ ISSUES SUBPOENAS TO NVIDIA OVER CHIP SMUGGLING",
                "publishedAt": "2026-12-02T02:27:24.000Z",
            }
        }
        ev_r = SynopticWsFeed.parse_payload(reuters_payload, ignore_title_prefixes=syn_cfg.ignore_title_prefixes)
        self.assertIsNotNone(ev_r)

        # Pyth November 2026 report (L989): Nvidia упомянута только на ~900-м символе -> Tier-0 режет!
        passport = self._load_prod_ai_passport()
        mapper = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter)
        pyth_body = ("Pyth monthly research on RWA perpetual futures volume grew to $1.39 trillion in November. " * 12) + (
            "The news explains the record. Nvidia's CEO resigned and came back last week."
        )
        ev_pyth = NewsEvent(
            "ev_pyth", "tree_news", "Pyth Network",
            "The Market That Never Closes: November 2026", pyth_body, None,
            1_796_312_040_000, 1_796_312_040_143,
        )
        self.assertIsNone(mapper.evaluate(ev_pyth))

        # А реальный DOJ subpoena (Nvidia на 25-м символе) проходит мгновенно!
        ev_doj = NewsEvent(
            "ev_doj", "tg_financialjuice", "@financialjuice",
            "US DOJ issues subpoenas to Nvidia for assistance in chip smuggling investigations|FJ", "", None,
            1_796_178_444_000, 1_796_178_445_000,
        )
        m_doj = mapper.evaluate(ev_doj)
        self.assertIsNotNone(m_doj)
        assert m_doj is not None
        self.assertEqual(m_doj.matched_symbols[0], "NVDAUSDT")

    def test_orchestrator_injects_memory_and_blocks_non_novel_verdict(self) -> None:
        passport = self._load_prod_ai_passport()
        seen_payloads = []

        def fake_transport(_url, _headers, payload, _timeout):
            seen_payloads.append(payload)
            # Имитируем ответ LLM: модель пометила is_novel_catalyst=false, даже если случайно вернула SHORT!
            return {
                "choices": [{
                    "message": {
                        "content": json.dumps({
                            "side": "SHORT",
                            "confidence_ratio": 0.90,
                            "impact_score": 8,
                            "is_rumor": False,
                            "is_price_recap": False,
                            "entity_match": True,
                            "is_novel_catalyst": False,
                            "reason": "rehash of prior testimony",
                        })
                    }
                }]
            }

        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            base_ms = 1_796_200_000_000
            clock = [base_ms]
            specs = SpecManager.from_cache_file(ROOT / "NewsBot/CACHE/specifications.json", ttl_sec=86400, auto_refresh=False)
            store = NewsRuntimeStateStore(td_p / "rt")
            exit_mgr = ImpulseExitManager(passport.exit_management)
            broker = PaperExecutionBroker(1000.0, 0.0005, 0.0, "slot_v45", exit_mgr, store)
            market_state = RollingMarketState(passport.microstructure_gate.rolling_history_sec)
            gate = MicrostructureGate(passport.microstructure_gate, market_state, now_ms_fn=lambda: clock[0])
            order_cache = PrecomputedOrderCache(passport.capital, passport.entry_execution, passport.exit_management, specs)
            prefilter = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter, now_ms_fn=lambda: clock[0])
            clf = FastApiLlmClassifier(passport.classifier, api_key="test_key", transport=fake_transport, now_ms_fn=lambda: clock[0])
            mem = NewsMemoryStore(cache_file=td_p / "mem.json", retention_hours=72.0, now_ms_fn=lambda: clock[0])

            orch = NewsTradingOrchestrator(
                passport=passport, prefilter=prefilter, classifier=clf,
                market_state=market_state, gate=gate, order_cache=order_cache,
                broker=broker, news_memory=mem, now_ms_fn=lambda: clock[0],
            )
            orch.on_book_ticker(BookTickerTick("NVDAUSDT", 155.0, 20.0, 155.02, 20.0, base_ms))

            # 1. Сначала приходит STALE RSS про допрос Хуанга -> режется на STALE, но ЗАПИСЫВАЕТСЯ в память!
            stale_ev = NewsEvent(
                "ev_stale_1", "rss_gnews", "GNEWS",
                "Nvidia CEO Jensen Huang testifies before House panel on China chips", "", None,
                base_ms - 180_000, base_ms,
            )
            out1 = asyncio.run(orch.process_news_event(stale_ev))
            self.assertEqual(out1.status, "BLOCKED_GATE")
            self.assertEqual(mem.size, 1)

            # 2. Через час приходит свежий пересказ -> в LLM-payload попадает RECENT NEWS MEMORY + CurrentUTC,
            #    а барьер is_novel_catalyst=false принудительно сбрасывает SHORT -> NEUTRAL!
            clock[0] = base_ms + 3_600_000
            rehash_ev = NewsEvent(
                "ev_rehash_1", "tg_walterbloomberg", "@walterbloomberg",
                "$NVDA - CEO JENSEN HUANG ACKNOWLEDGES NVIDIA AI CHIPS WERE DIVERTED TO CHINA",
                "Following 11 hours of closed-door congressional questioning on export restrictions...",
                None, clock[0] - 2_000, clock[0],
            )
            out2 = asyncio.run(orch.process_news_event(rehash_ev))
            self.assertEqual(out2.status, "DROPPED_NEUTRAL")
            self.assertEqual(len(seen_payloads), 1)
            user_prompt = seen_payloads[0]["messages"][1]["content"]
            self.assertIn("CurrentUTC:", user_prompt)
            self.assertIn("RECENT NEWS MEMORY", user_prompt)
            self.assertIn("testifies before House panel", user_prompt)
            assert out2.verdict is not None
            self.assertFalse(out2.verdict.is_novel_catalyst)
            self.assertTrue(out2.verdict.reason.startswith("not_novel:"))

    def test_exit_manager_v45_holds_flat_shocks_cuts_adverse_fakes_and_trails_2pct_wave(self) -> None:
        passport = self._load_prod_ai_passport()
        mgr = ImpulseExitManager(passport.exit_management)

        # Кейс А (как L490 WLFI SHORT): стоит 10 минут около 0% (MAE -0.15%), потом на +14м валит -2.7% и откатывает +0.9%
        t0 = 1_000_000
        pos_wlfi = OpenPosition(
            symbol="WLFIUSDT", side="SHORT", qty=36000.0, entry_price=0.0138,
            entry_ts_ms=t0, stop_loss=0.0142, take_profit=None, peak_price=0.0138,
            trailing_active=False, max_hold_deadline_ms=t0 + 2_700_000, entry_fee_usd=0.25,
            entry_atr=0.00012, worst_price=0.0138,
        )
        # На +5 мин цена 0.01381 (-0.07%, лучше -0.25%) -> НЕ режется!
        pos_wlfi, r5 = mgr.evaluate(pos_wlfi, 0.01381, t0 + 305_000)
        self.assertIsNone(r5)
        # На +10 мин цена 0.01379 (+0.07%) -> НЕ режется!
        pos_wlfi, r10 = mgr.evaluate(pos_wlfi, 0.01379, t0 + 600_000)
        self.assertIsNone(r10)
        # На +14 мин обвал -2.7% (0.013427) -> активируются Breakeven и Trailing!
        pos_wlfi, r14 = mgr.evaluate(pos_wlfi, 0.013427, t0 + 840_000)
        self.assertIsNone(r14)
        self.assertTrue(pos_wlfi.breakeven_locked)
        self.assertTrue(pos_wlfi.trailing_active)
        # На +18 мин откат > 1.2*ATR / 0.8% -> выход по TRAILING_STOP в хорошем плюсе!
        pos_wlfi, r18 = mgr.evaluate(pos_wlfi, 0.01358, t0 + 1_080_000)
        self.assertEqual(r18, "TRAILING_STOP")

        # Кейс Б (как ложный L936 NVDA SHORT): к +5 мин ушёл в минус -0.52% (<= -0.25%) -> ранний срез NO_FOLLOW_THROUGH!
        pos_fake = OpenPosition(
            symbol="NVDAUSDT", side="SHORT", qty=3.35, entry_price=149.0,
            entry_ts_ms=t0, stop_loss=151.25, take_profit=None, peak_price=149.0,
            trailing_active=False, max_hold_deadline_ms=t0 + 2_700_000, entry_fee_usd=0.25,
            entry_atr=0.80, worst_price=149.0,
        )
        pos_fake, r5_fake = mgr.evaluate(pos_fake, 149.78, t0 + 305_000)  # -0.52% against SHORT
        self.assertEqual(r5_fake, "NO_FOLLOW_THROUGH")

    def test_fast_api_429_short_retry_multimodel_failover_cooldown_and_cbsnews_drop(self) -> None:
        # 1. Парсер Retry-After / Groq body
        self.assertAlmostEqual(_parse_retry_after_sec("Please try again in 10.755s."), 10.755, places=3)
        self.assertAlmostEqual(_parse_retry_after_sec("Please try again in 850ms."), 0.85, places=3)
        self.assertAlmostEqual(_parse_retry_after_sec("Please try again in 1m5.5s."), 65.5, places=2)
        self.assertAlmostEqual(_parse_retry_after_sec("limit reached", retry_after_header="3"), 3.0, places=2)

        # 2. CBSNEWS из живого лога 16:02 UTC режется на входе Synoptic (0 токенов)
        app_cfg = StrictConfigLoader.read_json(ROOT / "NewsPaper/CFG/app.json")
        syn_cfg = SynopticConfig.from_dict(app_cfg["news_feeds"]["synoptic"])
        cbs_payload = {
            "data": {
                "id": "01CBS1602",
                "text": "CBSNEWS: HUANG PRESSED ON TIMELINE OF WHEN HE LEARNED ABOUT MEGASPEED INVESTIGATION",
                "publishedAt": "2026-12-03T16:02:00.000Z",
            }
        }
        self.assertIsNone(
            SynopticWsFeed.parse_payload(cbs_payload, ignore_title_prefixes=syn_cfg.ignore_title_prefixes)
        )

        # 3. Тест 3-ступенчатого щита 429 (short retry -> qwen3.8-27b -> gpt-oss-20b -> recovery на 120b)
        passport = self._load_prod_ai_passport()
        self.assertEqual(
            passport.classifier.fast_api_fallback_models,
            ("qwen/qwen3.8-27b", "openai/gpt-oss-20b"),
        )
        self.assertAlmostEqual(passport.classifier.fast_api_429_max_wait_sec, 0.35, places=2)
        mapper = EntityWatchlistMapper(passport.symbols, passport.watchlist_entities, passport.prefilter)
        ev = NewsEvent(
            "ev_doj_429", "tg_financialjuice", "@financialjuice",
            "US DOJ issues subpoenas to Nvidia for assistance in chip smuggling investigations", "", None,
            1_796_313_718_000, 1_796_313_719_000,
        )
        match = mapper.evaluate(ev)
        self.assertIsNotNone(match)
        assert match is not None

        mono = [100.0]
        sleeps = []
        calls = []
        mode = ["short_429"]

        def fake_sleep(sec: float) -> None:
            sleeps.append(sec)
            mono[0] += sec

        def ok_resp(reason: str):
            return {
                "choices": [{
                    "message": {
                        "content": json.dumps({
                            "side": "SHORT",
                            "confidence_ratio": 0.90,
                            "impact_score": 9,
                            "is_rumor": False,
                            "is_price_recap": False,
                            "entity_match": True,
                            "is_novel_catalyst": True,
                            "reason": reason,
                        })
                    }
                }]
            }

        def fake_transport(_url, _headers, payload, _timeout):
            model = payload["model"]
            calls.append((model, payload.get("max_completion_tokens"), payload.get("reasoning_effort")))
            cur = mode[0]
            if cur == "short_429":
                if len(calls) == 1:
                    raise RuntimeError("FastAPI LLM HTTP 429: TPM limit reached. Please try again in 0.25s.")
                return ok_resp("retry_primary_ok")
            if cur == "mid_429_to_qwen":
                if model == "openai/gpt-oss-120b":
                    raise RuntimeError(
                        "FastAPI LLM HTTP 429: Rate limit reached for model `openai/gpt-oss-120b`: Limit 8000, Used 7557. Please try again in 0.85s."
                    )
                return ok_resp("qwen_fb_ok")
            if cur == "cascade_to_20b":
                if model in ("openai/gpt-oss-120b", "qwen/qwen3.8-27b"):
                    raise RuntimeError(f"FastAPI LLM HTTP 429: TPM exhausted for {model}. Please try again in 9.0s.")
                return ok_resp("oss20b_fb_ok")
            if cur == "tpm_preempt":
                resp = ok_resp("preempt_trigger_ok")
                if model == "openai/gpt-oss-120b":
                    resp["_ratelimit_headers"] = {
                        "x-ratelimit-limit-tokens": "8000",
                        "x-ratelimit-remaining-tokens": "1200",
                        "x-ratelimit-reset-tokens": "51s",
                        "x-ratelimit-remaining-requests": "990",
                    }
                return resp
            return ok_resp("primary_recovered_ok")

        clf = FastApiLlmClassifier(
            passport.classifier,
            api_key="test_key",
            transport=fake_transport,
            now_ms_fn=lambda: 1_796_313_720_000,
            mono_fn=lambda: mono[0],
            sleep_fn=fake_sleep,
        )

        # Шаг А: микропауза 429 (0.25s <= 0.35s) -> 1 быстрый ретрай primary без failover
        v_short = asyncio.run(clf.classify(match, "NVDAUSDT"))
        self.assertEqual(v_short.engine, "fast_api")
        self.assertEqual(clf.last_used_model, "openai/gpt-oss-120b")
        self.assertEqual(clf.rate_limit_retries, 1)
        self.assertEqual(clf.fallback_model_hits, 0)
        self.assertEqual(len(sleeps), 1)
        self.assertAlmostEqual(sleeps[0], 0.30, places=2)

        # Шаг Б: даже 0.85s > 0.35s -> мгновенный failover (0 sleep!) на более дешёвую qwen/qwen3.8-27b (256 tokens, без reasoning_effort)
        calls.clear()
        sleeps.clear()
        mode[0] = "mid_429_to_qwen"
        v_fb1 = asyncio.run(clf.classify(match, "NVDAUSDT"))
        self.assertEqual(v_fb1.engine, "fast_api_fb")
        self.assertEqual(clf.last_used_model, "qwen/qwen3.8-27b")
        self.assertEqual(len(sleeps), 0)
        self.assertEqual(calls, [("openai/gpt-oss-120b", 768, "low"), ("qwen/qwen3.8-27b", 256, None)])

        # Шаг В: через 0.3 сек (120b ещё в коротком кулдауне) -> прямой роутинг на qwen без лишнего 429 на 120b!
        calls.clear()
        mono[0] += 0.3
        v_route = asyncio.run(clf.classify(match, "NVDAUSDT"))
        self.assertEqual(v_route.engine, "fast_api_fb")
        self.assertEqual(calls, [("qwen/qwen3.8-27b", 256, None)])

        # Шаг Г: каскадный 429 на qwen -> мгновенный failover на openai/gpt-oss-20b (768 tokens, reasoning_effort='low')
        calls.clear()
        mode[0] = "cascade_to_20b"
        v_fb2 = asyncio.run(clf.classify(match, "NVDAUSDT"))
        self.assertEqual(v_fb2.engine, "fast_api_fb")
        self.assertEqual(clf.last_used_model, "openai/gpt-oss-20b")
        self.assertEqual(calls, [("qwen/qwen3.8-27b", 256, None), ("openai/gpt-oss-20b", 768, "low")])

        # Шаг Д: после истечения кулдауна (12с) -> автоматический возврат на основную openai/gpt-oss-120b!
        calls.clear()
        mono[0] += 12.0
        mode[0] = "recovered"
        v_rec = asyncio.run(clf.classify(match, "NVDAUSDT"))
        self.assertEqual(v_rec.engine, "fast_api")
        self.assertEqual(clf.last_used_model, "openai/gpt-oss-120b")
        self.assertEqual(calls, [("openai/gpt-oss-120b", 768, "low")])

        # Шаг Е: превентивное переключение по заголовкам Groq (rem_tok=1200 < 2200 -> расчётный кулдаун ~8.0с вместо 51с, 0 ошибок 429!)
        calls.clear()
        mode[0] = "tpm_preempt"
        v_pre1 = asyncio.run(clf.classify(match, "NVDAUSDT"))
        self.assertEqual(v_pre1.engine, "fast_api")
        self.assertEqual(clf.preemptive_switches, 1)
        rem_cd = clf._cooldown_remaining_sec("openai/gpt-oss-120b")
        self.assertGreater(rem_cd, 6.0)
        self.assertLess(rem_cd, 10.0)
        calls.clear()
        v_pre2 = asyncio.run(clf.classify(match, "NVDAUSDT"))
        self.assertEqual(v_pre2.engine, "fast_api_fb")
        self.assertEqual(calls, [("qwen/qwen3.8-27b", 256, None)])


if __name__ == "__main__":
    unittest.main()
