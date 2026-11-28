# Path: auth_tg_stream.py
# Role: Интерактивный скрипт-хелпер для одноразовой авторизации Telethon-сессии и проверки живых breaking-каналов Telegram

from __future__ import annotations

import argparse
import asyncio
import datetime
import os
import sys
from pathlib import Path
from typing import Any, List, Optional, Sequence

ROOT_DIR = Path(__file__).resolve().parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from API.env_loader import load_dotenv_file
from NewsBot.CORE.config_loader import StrictConfigLoader
from NewsBot.INGESTION.base_feed import is_placeholder_secret
from NewsBot.INGESTION.telegram_stream_feed import TelegramStreamConfig, TelegramStreamFeed

try:
    from telethon import TelegramClient  # type: ignore[import-untyped]
except ImportError:
    TelegramClient = None  # type: ignore[assignment,misc]


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Одноразовая авторизация Telethon-сессии для NewsPaper/NewsBot (MTProto PUSH-стрим каналов)"
    )
    p.add_argument(
        "--check-only",
        action="store_true",
        help="Только проверить текущую сессию без интерактивного запроса номера и кода",
    )
    p.add_argument(
        "--reset",
        action="store_true",
        help="Удалить старую неавторизованную сессию перед новым входом",
    )
    return p.parse_args(argv)


async def run_auth_helper(argv: Optional[Sequence[str]] = None) -> int:
    args = _parse_args(argv)
    if TelegramClient is None:
        print("[ERROR] Пакет Telethon не установлен. Выполните: pip install Telethon")
        return 1

    load_dotenv_file(ROOT_DIR / ".env")
    app_cfg = StrictConfigLoader.read_json(ROOT_DIR / "NewsPaper" / "CFG" / "app.json")
    tg_cfg = TelegramStreamConfig.from_dict(app_cfg["news_feeds"]["telegram_stream"])

    q = "\"' "
    raw_id = os.environ.get(tg_cfg.api_id_env, "").strip(q)
    raw_hash = os.environ.get(tg_cfg.api_hash_env, "").strip(q)
    if is_placeholder_secret(raw_id) or is_placeholder_secret(raw_hash):
        print(f"[ERROR] Заполните {tg_cfg.api_id_env} и {tg_cfg.api_hash_env} в .env!")
        return 1
    api_id = int(raw_id)

    sp = Path(tg_cfg.session_path)
    session_stem = sp if sp.is_absolute() else (ROOT_DIR / sp).resolve()
    session_file = Path(f"{session_stem}.session")
    session_stem.parent.mkdir(parents=True, exist_ok=True)

    if args.reset and session_file.exists():
        session_file.unlink()
        print(f"[RESET] Удалена старая сессия: {session_file}")

    client: Any = TelegramClient(str(session_stem), api_id, raw_hash)
    await client.connect()
    try:
        is_auth = await client.is_user_authorized()
        if not is_auth:
            if args.check_only:
                print(f"[NOT_AUTHORIZED] Сессия '{session_file}' не авторизована.")
                print("Для входа выполните без флага: python auth_tg_stream.py")
                return 2
            print("=================================================================")
            print(" Авторизация Telegram MTProto PUSH-стрима (1 раз -> .session файл)")
            print(" Введите номер телефона (+380... / +...), затем код из Telegram.")
            print("=================================================================")
            await client.start()

        me = await client.get_me()
        username = f"@{me.username}" if getattr(me, "username", None) else f"id={me.id}"
        print(f"[OK] Авторизован аккаунт: {username} (id={me.id})")
        print(f"[OK] Файл сессии готов  : {session_file}")

        print(f"\nПроверка {len(tg_cfg.channels)} breaking-каналов из NewsPaper/CFG/app.json:")
        ok_channels: List[str] = []
        for ch in tg_cfg.channels:
            try:
                ent = await client.get_entity(ch)
                msgs = await client.get_messages(ent, limit=1)
                if msgs:
                    m = msgs[0]
                    ts_str = (
                        m.date.astimezone(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
                        if getattr(m, "date", None)
                        else "?"
                    )
                    ev = TelegramStreamFeed.parse_message_text(m.id, ch, getattr(m, "raw_text", "") or "")
                    preview = (ev.title if ev else (getattr(m, "raw_text", "") or ""))[:95].replace("\n", " ")
                    print(f"  [OK] @{ch:<22} | {ts_str} | {preview}")
                else:
                    print(f"  [OK] @{ch:<22} | (нет сообщений)")
                ok_channels.append(ch)
            except Exception as exc:
                print(f"  [FAIL] @{ch:<20} | {type(exc).__name__}: {exc}")

        print(f"\nИтого доступно каналов: {len(ok_channels)}/{len(tg_cfg.channels)}")
        print(f"Для запуска в Токио скопируйте файл '{session_file}' по тому же пути NewsBot/CACHE/tg_news_stream.session")
        return 0 if ok_channels else 3
    finally:
        await client.disconnect()


def main() -> None:
    raise SystemExit(asyncio.run(run_auth_helper()))


if __name__ == "__main__":
    main()
