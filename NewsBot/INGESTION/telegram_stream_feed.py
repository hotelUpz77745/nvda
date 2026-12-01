# Path: NewsBot/INGESTION/telegram_stream_feed.py
# Role: Бесплатный real-time MTProto PUSH-стрим новостных Telegram-каналов через Telethon (< 300 мс, 0 поллинга)

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.models import NewsEvent
from NewsBot.INGESTION.base_feed import BaseNewsFeed, NewsCallbackFn, is_placeholder_secret

try:
    from telethon import TelegramClient, events as tg_events  # type: ignore[import-untyped]
    from telethon.tl.functions.channels import JoinChannelRequest  # type: ignore[import-untyped]
except ImportError:  # pragma: no cover
    TelegramClient = None  # type: ignore[assignment,misc]
    tg_events = None  # type: ignore[assignment]
    JoinChannelRequest = None  # type: ignore[assignment,misc]

_WS_RE = re.compile(r"\s+")
_CASHTAG_RE = re.compile(r"\$([A-Z]{2,6})\b")


def _extract_chat_username(chat: Any) -> str:
    """Извлекает читаемый username Telegram-канала (включая дополнительные usernames, без None)."""
    direct = getattr(chat, "username", None)
    if direct:
        return str(direct).strip().lstrip("@")
    extra_list = getattr(chat, "usernames", None)
    if isinstance(extra_list, (list, tuple)):
        for item in extra_list:
            uname = getattr(item, "username", None)
            if uname:
                return str(uname).strip().lstrip("@")
    title = getattr(chat, "title", None)
    if title:
        clean = re.sub(r"[^a-zA-Z0-9_]+", "_", str(title).strip()).strip("_")
        if clean:
            return clean[:24]
    return str(getattr(chat, "id", "channel"))


@dataclass(frozen=True, slots=True)
class TelegramStreamConfig:
    enabled: bool
    api_id_env: str
    api_hash_env: str
    session_path: str
    channels: Tuple[str, ...]
    auto_join_channels: bool = True

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "TelegramStreamConfig":
        chans = tuple(
            str(c).strip().lstrip("@")
            for c in raw["channels"]
            if str(c).strip()
        )
        return cls(
            enabled=bool(raw["enabled"]),
            api_id_env=str(raw["api_id_env"]).strip(),
            api_hash_env=str(raw["api_hash_env"]).strip(),
            session_path=str(raw["session_path"]).strip(),
            channels=chans,
            auto_join_channels=bool(raw["auto_join_channels"]),
        )


class TelegramStreamFeed(BaseNewsFeed):
    """
    Настоящий event-driven MTProto PUSH-стрим публичных новостных Telegram-каналов (0 поллинга!):
    - Получает сообщения мгновенно через Telethon `events.NewMessage(chats=...)`;
    - Работает бесплатно по пользовательским TG_API_ID + TG_API_HASH (my.telegram.org);
    - В фоновом боте НИКОГДА не блокирует stdin на ввод кода: если сессия ещё не авторизована,
      пишет точную одноразовую команду авторизации в лог и мягко пропускает фид.
    """

    def __init__(
        self,
        cfg: TelegramStreamConfig,
        api_id: Optional[str] = None,
        api_hash: Optional[str] = None,
        base_dir: Optional[Path] = None,
    ):
        super().__init__(feed_name="telegram_stream")
        self.cfg = cfg
        raw_id = api_id if api_id is not None else os.environ.get(cfg.api_id_env, "")
        self.api_id_str: str = str(raw_id).strip().strip('"').strip("'")
        raw_hash = api_hash if api_hash is not None else os.environ.get(cfg.api_hash_env, "")
        self.api_hash: str = str(raw_hash).strip().strip('"').strip("'")
        root = base_dir if base_dir is not None else Path(__file__).resolve().parent.parent.parent
        sp = Path(cfg.session_path)
        self.session_file: Path = sp if sp.is_absolute() else (root / sp).resolve()
        self.logger = UnifiedLogger("TelegramStreamFeed")
        self._client: Any = None

    @staticmethod
    def parse_message_text(
        msg_id: Any,
        channel: str,
        raw_text: str,
        msg_ts_ms: Optional[int] = None,
        recv_ts_ms: Optional[int] = None,
    ) -> Optional[NewsEvent]:
        cleaned = _WS_RE.sub(" ", (raw_text or "").strip())
        if len(cleaned) < 8:
            return None
        now_ms = int(recv_ts_ms) if recv_ts_ms is not None else int(time.time() * 1000)
        src_ms = int(msg_ts_ms) if msg_ts_ms is not None else now_ms
        ch = (channel or "telegram").strip().lstrip("@").lower()
        first_line = (raw_text or "").strip().splitlines()[0].strip()
        title = (first_line if len(first_line) >= 12 else cleaned)[:240]
        body = cleaned[:4000] if cleaned != title else ""

        tags = [f"{m.upper()}USDT" for m in _CASHTAG_RE.findall(cleaned)]
        return NewsEvent(
            event_id=f"tg:{ch}:{msg_id}",
            source=f"tg_{ch}",
            author=f"@{ch}",
            title=title,
            body=body,
            url=f"https://t.me/{ch}/{msg_id}" if ch and msg_id else None,
            source_ts_ms=src_ms,
            recv_ts_ms=now_ms,
            raw_symbols=tuple(dict.fromkeys(tags)),
        )

    def _validate_credentials(self) -> Optional[int]:
        if TelegramClient is None or tg_events is None:
            self.logger.warning("[TG_STREAM] Пакет Telethon не установлен (pip install Telethon).")
            return None
        if is_placeholder_secret(self.api_id_str) or is_placeholder_secret(self.api_hash):
            self.logger.warning(
                f"[TG_STREAM] {self.cfg.api_id_env}/{self.cfg.api_hash_env} не заданы. Стрим пропущен."
            )
            return None
        try:
            return int(self.api_id_str)
        except ValueError:
            self.logger.warning(f"[TG_STREAM] Некорректный {self.cfg.api_id_env} (ожидается целое число).")
            return None

    async def run(self, on_event: NewsCallbackFn) -> None:
        if not self.cfg.enabled or not self.cfg.channels:
            return
        api_id_int = self._validate_credentials()
        if api_id_int is None:
            return

        self.session_file.parent.mkdir(parents=True, exist_ok=True)
        client = TelegramClient(str(self.session_file), api_id_int, self.api_hash)
        self._client = client

        try:
            await client.connect()
            if not await client.is_user_authorized():
                self.logger.warning(
                    f"[TG_STREAM] Сессия '{self.session_file.name}' ещё не авторизована! "
                    "Выполните 1 раз интерактивно: python NewsBot/INGESTION/telegram_stream_feed.py --auth"
                )
                return

            resolved_chats = []
            for ch in self.cfg.channels:
                try:
                    ent = await client.get_entity(ch)
                    # Без подписки (left=True) Telegram MTProto НЕ пушит UpdateNewChannelMessage!
                    if getattr(ent, "left", False):
                        if self.cfg.auto_join_channels and JoinChannelRequest is not None:
                            await client(JoinChannelRequest(ent))
                            self.logger.info(f"[TG_STREAM] Подписался на @{ch} для получения real-time PUSH")
                            await asyncio.sleep(1.5)
                        else:
                            self.logger.warning(
                                f"[TG_STREAM] Аккаунт НЕ подписан на @{ch} (left=True) — PUSH не придёт!"
                            )
                    resolved_chats.append(ent)
                except Exception as exc:
                    self.logger.warning(f"[TG_STREAM] Не удалось подписаться на @{ch}: {exc}")

            if not resolved_chats:
                self.logger.warning("[TG_STREAM] Ни один канал не разрешился — стрим остановлен.")
                return

            @client.on(tg_events.NewMessage(chats=resolved_chats))
            async def _on_new_msg(ev_raw: Any) -> None:
                recv_ms = int(time.time() * 1000)
                msg = ev_raw.message
                text = getattr(msg, "raw_text", None) or getattr(msg, "message", "") or ""
                chat = await ev_raw.get_chat()
                ch_name = _extract_chat_username(chat)
                msg_dt = getattr(msg, "date", None)
                src_ms = int(msg_dt.timestamp() * 1000) if msg_dt is not None else recv_ms
                news_ev = self.parse_message_text(
                    msg_id=getattr(msg, "id", recv_ms),
                    channel=ch_name,
                    raw_text=text,
                    msg_ts_ms=src_ms,
                    recv_ts_ms=recv_ms,
                )
                if news_ev is not None:
                    self.events_emitted += 1
                    await on_event(news_ev)

            self._connected = True
            self.logger.info(
                f"[TG_STREAM] Connected (real-time MTProto PUSH) | channels={len(resolved_chats)}: "
                f"{[_extract_chat_username(c) for c in resolved_chats]}"
            )
            await self._stop.wait()
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            self._connected = False
            self.logger.warning(f"[TG_STREAM] Stream error: {exc}")
        finally:
            await self.aclose()

    async def aclose(self) -> None:
        await super().aclose()
        if self._client is not None:
            with contextlib.suppress(Exception):
                await self._client.disconnect()
            self._client = None


async def _interactive_auth_cli() -> None:
    """Одноразовая интерактивная авторизация Telethon-сессии (создаёт .session файл для сервера)."""
    root = Path(__file__).resolve().parent.parent.parent
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    from API.env_loader import load_dotenv_file
    from NewsBot.CORE.config_loader import StrictConfigLoader

    load_dotenv_file(root / ".env")
    app = StrictConfigLoader.read_json(root / "NewsPaper" / "CFG" / "app.json")
    cfg = TelegramStreamConfig.from_dict(app["news_feeds"]["telegram_stream"])
    feed = TelegramStreamFeed(cfg, base_dir=root)
    api_id_int = feed._validate_credentials()
    if api_id_int is None:
        raise SystemExit("Проверьте TG_API_ID и TG_API_HASH в .env!")

    feed.session_file.parent.mkdir(parents=True, exist_ok=True)
    client: Any = TelegramClient(str(feed.session_file), api_id_int, feed.api_hash)
    await client.start()
    me = await client.get_me()
    print(f"OK! Авторизован как @{getattr(me, 'username', None) or getattr(me, 'id', '?')}")
    print(f"Файл сессии сохранён: {feed.session_file}.session")
    print("Скопируйте этот .session файл на сервер в Токио — бот подключится автоматически без кода!")
    await client.disconnect()


if __name__ == "__main__":
    if "--auth" in sys.argv:
        asyncio.run(_interactive_auth_cli())
    else:
        print("Использование: python NewsBot/INGESTION/telegram_stream_feed.py --auth")
