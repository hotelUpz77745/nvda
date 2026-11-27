# Path: NewsBot/main.py
# Role: Точка входа боевого новостного импульсного бота NewsBot (СТРОГО LIVE PROD + Fail-Fast валидация ключей)

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from typing import Any, Optional

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.startup_validator import StartupKeyValidator
from NewsBot.EXECUTION.cluster_runtime import NewsClusterRuntime


def build_prod_cluster(
    rest_transport: Optional[Any] = None,
    upstream_runner: Optional[Any] = None,
    configure_logs: bool = True,
) -> NewsClusterRuntime:
    """Собирает боевой кластер NewsBot (PROD, без dry_run) с общим Master/Slave IPC-демоном цен."""
    bot_dir = Path(__file__).resolve().parent
    return NewsClusterRuntime.from_app_config(
        app_cfg_path=bot_dir / "CFG" / "app.json",
        bot_root_dir=bot_dir,
        mode="PROD",
        rest_transport=rest_transport,
        upstream_runner=upstream_runner,
        configure_logs=configure_logs,
    )


def main() -> None:
    logger = UnifiedLogger("NewsBotMain")
    cluster = build_prod_cluster()
    passports = [f"{s.slot_id}:{s.passport.passport_tier}" for s in cluster.slots]
    logger.info(
        f"NewsBot initialized (LIVE PROD) | passports={passports} | "
        f"feeds={cluster.feed_hub.enabled_feed_names} | "
        f"cluster_symbols={len(cluster.market_hub.cluster_symbols)}"
    )
    if "--offline-check" in sys.argv:
        missing = StartupKeyValidator.find_missing_keys(cluster.app_cfg, cluster.slots)
        logger.info(f"[OFFLINE_CHECK] Config OK | missing_prod_env_keys={missing}")
        cluster.telemetry_pub.close()
        return

    # Fail-Fast: боевой бот ОБЯЗАН иметь все ключи для своего паспорта либо упасть сразу на старте!
    try:
        StartupKeyValidator.validate_prod_or_raise(cluster.app_cfg, cluster.slots)
    except RuntimeError:
        cluster.telemetry_pub.close()
        raise

    if "--check" in sys.argv:
        logger.info("[CHECK] PROD keys & config validated OK")
        cluster.telemetry_pub.close()
        return

    try:
        asyncio.run(cluster.run_forever())
    except KeyboardInterrupt:
        logger.info("NewsBot stopped by Ctrl+C")


if __name__ == "__main__":
    main()

# ==============================================================================
# ШПАРГАЛКА КОМАНД ЗАПУСКА (выполнять из корня проекта NVDA/)
# ==============================================================================
# 1. Проверка конфигов и ключей:
#    python NewsBot/main.py --check            (строгая проверка конфига + ВСЕХ ключей .env для PROD)
#    python NewsBot/main.py --offline-check    (проверка структуры конфига без падения на заглушках .env)
#    python NewsPaper/main.py --check          (проверка бумажного бота)
#
# 2. Боевой бот PROD (СТРОГО LIVE HEDGE; уровень задаётся полем passport в NewsBot/CFG/app.json):
#    - impulse_prod_min_v1.json : Binance + TG_TOKEN_PROD + SEC_EDGAR_USER_AGENT
#    - impulse_prod_pro_v1.json : + TREE_NEWS_API_KEY (быстрый WS + стакан)
#    - impulse_prod_ai_v1.json  : + FAST_LLM_API_KEY (гибридный ИИ + WS + стакан)
#    python NewsBot/main.py
#
# 3. Бумажный бот PAPER (паспорт impulse_paper_v1.json, делит 20мс демон цен с NewsBot по IPC):
#    python NewsPaper/main.py
#
# 4. Тиковый aggTrades бэктест (Binance Vision + локальный кэш):
#    python NewsBot/news_backtest.py --mode stress
#    python NewsBot/news_backtest.py --mode stress --sizing-mode fixed --notional 200
#    python NewsBot/news_backtest.py --mode breaking --entry-delay-sec 15
#
# 5. Демонстрационный X-Ray разбор парсера новостей:
#    python NewsBot/demo_news_parser.py --mode scenarios
#    python NewsBot/demo_news_parser.py --mode historical --days 30 --limit 20
#
# 6. Автономная Cold-Path аналитика (ZeroMQ SUB -> SQLite):
#    python NewsAnalytics/main.py
#    python NewsAnalytics/main.py --report
#
# 7. Все автотесты:
#    python -m unittest discover -s tests -v
