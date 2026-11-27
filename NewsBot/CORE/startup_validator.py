# Path: NewsBot/CORE/startup_validator.py
# Role: Жёсткий Fail-Fast валидатор всех обязательных ключей .env на старте боевого NewsBot (без dry_run)

from __future__ import annotations

import os
from typing import Any, Dict, List, Sequence, Tuple

from NewsBot.TG.tg_adapter import resolve_tg_token_from_env

_PLACEHOLDER_MARKERS: Tuple[str, ...] = (
    "PUT_",
    "YOUR_",
    "REPLACE_",
    "CHANGEME",
    "EXAMPLE.COM",
    "DUMMY",
    "FAKE_",
    "TEST_PLACEHOLDER",
)


def is_missing_or_placeholder(value: str) -> bool:
    cleaned = (value or "").strip()
    if not cleaned:
        return True
    upper = cleaned.upper()
    return any(marker in upper for marker in _PLACEHOLDER_MARKERS)


class StartupKeyValidator:
    """
    Проверяет на старте боевого NewsBot (PROD), что в .env заданы ВСЕ реальные ключи:
    - ключи Binance Futures для каждого активного слота;
    - токен TG_TOKEN_PROD (если включён Telegram);
    - все required_env_keys, объявленные в выбранном паспорте стратегии.
    Если не хватает хотя бы одного ключа — бросает RuntimeError на старте (Fail-Fast).
    """

    @classmethod
    def find_missing_keys(cls, app_cfg: Dict[str, Any], slots: Sequence[Any]) -> List[str]:
        missing: List[str] = []

        if bool(app_cfg["telegram"]["enabled"]):
            tg_tok = resolve_tg_token_from_env("PROD")
            if is_missing_or_placeholder(tg_tok):
                missing.append("TG_TOKEN_PROD (Telegram PROD bot token)")

        for slot in slots:
            slot_id = str(slot.slot_id)
            passport = slot.passport
            s_cfg = app_cfg["active_strategies"][slot_id]
            for env_field in ("api_key_name", "api_secret_name"):
                env_name = str(s_cfg[env_field]).strip()
                if is_missing_or_placeholder(os.environ.get(env_name, "")):
                    missing.append(f"{env_name} (слот '{slot_id}')")

            for req_key in passport.required_env_keys:
                key_name = str(req_key).strip()
                if not key_name:
                    continue
                if key_name == "TG_TOKEN_PROD":
                    if is_missing_or_placeholder(resolve_tg_token_from_env("PROD")):
                        missing.append(f"{key_name} (требуется паспортом '{passport.strategy_id}')")
                    continue
                if is_missing_or_placeholder(os.environ.get(key_name, "")):
                    missing.append(f"{key_name} (требуется паспортом '{passport.strategy_id}')")

        return list(dict.fromkeys(missing))

    @classmethod
    def validate_prod_or_raise(cls, app_cfg: Dict[str, Any], slots: Sequence[Any]) -> None:
        missing = cls.find_missing_keys(app_cfg, slots)
        if not missing:
            return
        bullet_list = "\n  - ".join(missing)
        raise RuntimeError(
            "PROD STARTUP BLOCKED (Fail-Fast): боевой NewsBot не может стартовать без обязательных ключей в .env!\n"
            f"Не заполнены или содержат заглушку:\n  - {bullet_list}\n"
            "Заполните указанные переменные в .env (см. KEYS_SETUP_GUIDE.md) либо используйте бумажный бот NewsPaper/main.py."
        )
