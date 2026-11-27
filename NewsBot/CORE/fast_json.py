# Path: NewsBot/CORE/fast_json.py
# Role: Высокоскоростной JSON-сериализатор (orjson при наличии, иначе стандартный json)

from __future__ import annotations

import json
from typing import Any

try:
    import orjson as _orjson  # type: ignore[import-not-found]
except ImportError:
    _orjson = None


HAS_ORJSON: bool = _orjson is not None


def loads_json(raw: bytes | bytearray | memoryview | str) -> Any:
    """Быстрый парсинг JSON-фреймов в Hot Path."""
    if _orjson is not None:
        return _orjson.loads(raw)
    if isinstance(raw, (bytes, bytearray, memoryview)):
        return json.loads(bytes(raw).decode("utf-8"))
    return json.loads(raw)


def dumps_json_bytes(payload: Any) -> bytes:
    """Компактная сериализация в UTF-8 байты для WS/IPC/ZMQ."""
    if _orjson is not None:
        return _orjson.dumps(payload)
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def dumps_json_str(payload: Any) -> str:
    """Компактная сериализация в строку для текстовых WS-фреймов."""
    if _orjson is not None:
        return _orjson.dumps(payload).decode("utf-8")
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
