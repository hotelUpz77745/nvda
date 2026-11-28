# Path: NewsPaper/main.py
# Role: Точка входа бумажного новостного импульсного бота NewsPaper (живой стакан IPC, бумажные IOC ордера)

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
from NewsPaper.CORE.paper_broker import PaperExecutionBroker


def build_paper_cluster(
    rest_transport: Optional[Any] = None,
    upstream_runner: Optional[Any] = None,
    configure_logs: bool = True,
) -> NewsClusterRuntime:
    """Собирает бумажный кластер NewsPaper на том же ядре доменов и общем IPC-хабе."""
    paper_dir = Path(__file__).resolve().parent
    bot_root = ROOT_DIR / "NewsBot"

    def _make_paper_broker(slot_id, passport, _spec_mgr, exit_mgr, runtime_store, analytics, app_cfg, on_trade_alert):
        pe = app_cfg["paper_execution"]
        return PaperExecutionBroker(
            start_balance_usd=passport.capital.start_balance_usd,
            taker_fee_rate=float(pe["taker_fee_rate"]),
            slippage_rate=float(pe["slippage_rate"]),
            slot_id=str(slot_id),
            exit_manager=exit_mgr,
            runtime_store=runtime_store,
            analytics=analytics,
            on_trade_event=on_trade_alert,
        )

    return NewsClusterRuntime.from_app_config(
        app_cfg_path=paper_dir / "CFG" / "app.json",
        bot_root_dir=bot_root,
        mode="PAPER",
        broker_factory=_make_paper_broker,
        rest_transport=rest_transport,
        upstream_runner=upstream_runner,
        configure_logs=configure_logs,
    )


def main() -> None:
    logger = UnifiedLogger("NewsPaperMain")
    cluster = build_paper_cluster()
    logger.info(
        f"NewsPaper initialized | slots={[s.slot_id for s in cluster.slots]} | "
        f"paused={cluster.is_paused} | feeds={cluster.feed_hub.enabled_feed_names} | "
        f"cluster_symbols={len(cluster.market_hub.cluster_symbols)}"
    )
    if "--check" in sys.argv:
        cluster.telemetry_pub.close()
        return
    try:
        asyncio.run(cluster.run_forever())
    except KeyboardInterrupt:
        logger.info("NewsPaper stopped by Ctrl+C")


if __name__ == "__main__":
    main()

# ==============================================================================
# ШПАРГАЛКА КОМАНД ЗАПУСКА (выполнять из корня проекта NVDA/)
# ==============================================================================
# Бумажный бот PAPER:         python NewsPaper/main.py          (--check для проверки)
# Боевой бот PROD:            python NewsBot/main.py            (--check для проверки)
# Тест парсера + X-Ray оценки: python NewsBot/demo_news_parser.py --mode historical --days 30 --limit 20
# Тест + вывод в Telegram:     python NewsBot/demo_news_parser.py --mode historical --days 30 --tg
# Бэктест на 1m Binance:       python NewsBot/news_backtest.py --days 30 --limit 40
# Cold-Path аналитика:         python NewsAnalytics/main.py      (--report для лидерборда фидов)
# Все автотесты:              python -m unittest discover -s tests -v




# source C:/Users/User/Desktop/My_Pro/HP_EliteBook_735_old/WORKSPACE/COMMON/.ssh-autostart.sh

# taskkill /F /IM python.exe