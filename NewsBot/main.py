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

# Примеры запуска:
# python NewsBot/main.py --check    (проверка инициализации без сетевого старта)
# python NewsBot/main.py            (боевой бот; dry_run: true по умолчанию)
