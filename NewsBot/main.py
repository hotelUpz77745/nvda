# Path: NewsBot/main.py
# Role: Точка входа боевого новостного импульсного бота NewsBot (PROD, dry_run: true по умолчанию)

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from typing import Any, Optional

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from NewsBot.c_log import UnifiedLogger
from NewsBot.EXECUTION.cluster_runtime import NewsClusterRuntime


def build_prod_cluster(
    rest_transport: Optional[Any] = None,
    upstream_runner: Optional[Any] = None,
    configure_logs: bool = True,
) -> NewsClusterRuntime:
    """Собирает боевой кластер NewsBot (PROD) с общим Master/Slave IPC-хабом."""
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
    logger.info(
        f"NewsBot initialized | slots={[s.slot_id for s in cluster.slots]} | "
        f"dry_run={cluster.app_cfg['binance_futures']['dry_run']} | "
        f"feeds={cluster.feed_hub.enabled_feed_names} | "
        f"cluster_symbols={len(cluster.market_hub.cluster_symbols)}"
    )
    if "--check" in sys.argv:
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
# 1. Проверка инициализации без сетевого старта:
#    timeout 10s python NewsBot/main.py --check
#    python NewsBot/main.py --check
#    python NewsPaper/main.py --check
#
# 2. Боевой бот PROD (dry_run: true по умолчанию в NewsBot/CFG/app.json):
#    python NewsBot/main.py
#
# 3. Бумажный бот PAPER (живые новости + живой стакан через общий IPC):
#    python NewsPaper/main.py
#
# 4. Тестовый демонстрационный модуль (мгновенно парсит новости + показывает тело + оценку Tier-0/Tier-1):
#    python NewsBot/demo_news_parser.py --mode historical --days 30 --limit 20
#    python NewsBot/demo_news_parser.py --mode scenarios
#    python NewsBot/demo_news_parser.py --mode sec-live --limit 10
#    python NewsBot/demo_news_parser.py --mode historical --days 30 --tg          (с отправкой сигналов в Telegram)
#    python NewsBot/demo_news_parser.py --mode scenarios --tg --tg-all            (слать в TG все прошедшие Tier-0)
#
# 5. Бэктест интерпретатора новостей на реальных 1m свечах Binance Futures (точность направления + 2*ATR SL PnL):
#    python NewsBot/news_backtest.py --days 30 --limit 40
#    python NewsBot/news_backtest.py --days 30 --limit 40 --entry-delay-sec 60 --tg
#
# 6. Автономная Cold-Path аналитика (on-demand, ZeroMQ SUB -> SQLite):
#    python NewsAnalytics/main.py
#    python NewsAnalytics/main.py --report
#
# 7. Прогон всех автотестов:
#    python -m unittest discover -s tests -v




# # 1. Тестовый прогон связки парсер + ИИ/оценка (сразу, без ожидания реалтайма):
# #    Живые новости за 30 дней (Google News RSS + SEC 8-K) + эталонные кейсы Хуанга:
# python NewsBot/demo_news_parser.py --mode historical --days 30 --limit 20

# #    То же самое + отправка карточек сигналов в Telegram (нужен реальный TG_TOKEN в .env):
# python NewsBot/demo_news_parser.py --mode historical --days 30 --limit 20 --tg

# #    Только живые новости за 30 дней без эталонных сценариев:
# python NewsBot/demo_news_parser.py --mode historical --days 30 --limit 20 --no-scenarios

# #    Только мгновенный снимок живого SEC EDGAR Form 8-K прямо сейчас:
# python NewsBot/demo_news_parser.py --mode sec-live --limit 10

# # 2. Бумажный бот (PAPER):
# python NewsPaper/main.py

# # 3. Боевой бот (PROD, dry_run: true по умолчанию):
# python NewsBot/main.py

# # 4. Cold-Path аналитика (on-demand):
# python NewsAnalytics/main.py
# python NewsAnalytics/main.py --report





# # 1. Наглядный X-Ray разбор алгоритма оценки (эталонные кейсы Хуанга/Трампа/фейков):
# python NewsBot/demo_news_parser.py --mode scenarios

# # 2. То же самое + живые новости за 30 дней (и опционально --tg для вывода в Telegram):
# python NewsBot/demo_news_parser.py --mode historical --days 30 --limit 15

# # 3. Бэктест интерпретатора новостей на реальных 1m свечах Binance Futures ($20, 2*ATR SL):
# python NewsBot/news_backtest.py --days 30 --limit 30




# Что оценивало новости в демо — алгоритм или ИИ?
# Сейчас в impulse_core_v1.json стоит "engine": "rule_lexicon" — это чистый детерминированный алгоритм БЕЗ ИИ (автомат Ахо-Корасика + словари триггеров/бычьих/медвежьих слов + формула confidence / impact).
# ИИ-движки (onnx_encoder, slm_logit, fast_api) уже написаны как плагины, но не активны, пока вы не подключите локальные веса или ключ Groq/Cerebras.




# python NewsBot/news_backtest.py --mode stress --notional 200
# python NewsBot/news_backtest.py --mode stress --sizing-mode risk_parity_atr
# python NewsPaper/main.py