# Path: NewsBot/EXECUTION/runtime_state_store.py
# Role: Пер-символьное атомарное хранение рантайма (CFG/runtime/<slot>/<sym>.json; None для закрытых позиций)

from __future__ import annotations

import datetime
import json
import os
import time
from pathlib import Path
from typing import Any, Dict, Iterable, Optional

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.models import OpenPosition


def atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    """Атомарная запись JSON на диск (temp -> os.replace) с защитой от битых файлов."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp_path, path)


def default_symbol_runtime(symbol: str, slot_id: str) -> Dict[str, Any]:
    """Чистая дефолтная структура закрытого слота (строго None вместо 0.0 по Правилу 2.2 tech_debt.md)."""
    return {
        "symbol": symbol.upper().strip(),
        "slot_id": str(slot_id),
        "in_position": False,
        "side": None,
        "qty": None,
        "entry_price": None,
        "entry_ts_ms": None,
        "stop_loss": None,
        "take_profit": None,
        "peak_price": None,
        "worst_price": None,
        "peak_ts_ms": None,
        "breakeven_locked": False,
        "trailing_active": False,
        "peak_volume_usd": None,
        "entry_atr": None,
        "max_hold_deadline_ms": None,
        "entry_fee_usd": None,
        "source_event_id": None,
        "source_feed": None,
        "source_title": None,
        "last_updated_ts_ms": None,
    }


def position_to_runtime_dict(pos: OpenPosition, slot_id: str, now_ms: Optional[int] = None) -> Dict[str, Any]:
    ts = int(now_ms) if now_ms is not None else int(time.time() * 1000)
    return {
        "symbol": pos.symbol.upper().strip(),
        "slot_id": str(slot_id),
        "in_position": True,
        "side": pos.side,
        "qty": float(pos.qty),
        "entry_price": float(pos.entry_price),
        "entry_ts_ms": int(pos.entry_ts_ms),
        "stop_loss": float(pos.stop_loss) if pos.stop_loss is not None else None,
        "take_profit": float(pos.take_profit) if pos.take_profit is not None else None,
        "peak_price": float(pos.peak_price),
        "worst_price": float(pos.worst_price) if pos.worst_price is not None else float(pos.entry_price),
        "peak_ts_ms": int(pos.peak_ts_ms) if pos.peak_ts_ms is not None else int(pos.entry_ts_ms),
        "breakeven_locked": bool(pos.breakeven_locked),
        "trailing_active": bool(pos.trailing_active),
        "peak_volume_usd": float(pos.peak_volume_usd),
        "entry_atr": float(pos.entry_atr) if pos.entry_atr is not None else None,
        "max_hold_deadline_ms": int(pos.max_hold_deadline_ms) if pos.max_hold_deadline_ms is not None else None,
        "entry_fee_usd": float(pos.entry_fee_usd),
        "source_event_id": pos.source_event_id,
        "source_feed": pos.source_feed,
        "source_title": pos.source_title,
        "last_updated_ts_ms": ts,
    }


class NewsRuntimeStateStore:
    """Атомарный менеджер пер-символьного рантайма и JSON-бэкапов для PROD и PAPER."""

    def __init__(self, runtime_dir: Path):
        self.runtime_dir = Path(runtime_dir)
        self.runtime_dir.mkdir(parents=True, exist_ok=True)
        self.logger = UnifiedLogger("NewsRuntimeStore")

    def slot_dir(self, slot_id: str) -> Path:
        return self.runtime_dir / str(slot_id)

    def symbol_path(self, slot_id: str, symbol: str) -> Path:
        return self.slot_dir(slot_id) / f"{symbol.lower().strip()}.json"

    def slot_meta_path(self, slot_id: str) -> Path:
        return self.slot_dir(slot_id) / "_slot_state.json"

    def load_slot_meta(self, slot_id: str, start_balance_usd: float) -> Dict[str, Any]:
        path = self.slot_meta_path(slot_id)
        default_meta = {
            "slot_id": str(slot_id),
            "start_balance_usd": float(start_balance_usd),
            "realized_balance_usd": float(start_balance_usd),
            "last_updated_ts_ms": int(time.time() * 1000),
        }
        if not path.exists():
            atomic_write_json(path, default_meta)
            return default_meta
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            return {
                "slot_id": str(slot_id),
                "start_balance_usd": float(raw["start_balance_usd"]),
                "realized_balance_usd": float(raw["realized_balance_usd"]),
                "last_updated_ts_ms": int(raw["last_updated_ts_ms"]),
            }
        except Exception as exc:
            self.logger.warning(f"[{slot_id}] Corrupt _slot_state.json ({exc}); resetting")
            atomic_write_json(path, default_meta)
            return default_meta

    def save_slot_meta(self, slot_id: str, start_balance_usd: float, realized_balance_usd: float) -> None:
        payload = {
            "slot_id": str(slot_id),
            "start_balance_usd": round(float(start_balance_usd), 6),
            "realized_balance_usd": round(float(realized_balance_usd), 6),
            "last_updated_ts_ms": int(time.time() * 1000),
        }
        atomic_write_json(self.slot_meta_path(slot_id), payload)

    def load_slot_positions(self, slot_id: str, symbols: Iterable[str]) -> Dict[str, OpenPosition]:
        out: Dict[str, OpenPosition] = {}
        for raw_sym in symbols:
            sym = raw_sym.upper().strip()
            path = self.symbol_path(slot_id, sym)
            if not path.exists():
                atomic_write_json(path, default_symbol_runtime(sym, slot_id))
                continue
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                if bool(data["in_position"]) and data["qty"] is not None and float(data["qty"]) > 0.0:
                    side = str(data["side"]).upper()
                    if side not in ("LONG", "SHORT"):
                        raise ValueError(f"Invalid side: {side}")
                    entry_px = float(data["entry_price"])
                    peak_px = float(data["peak_price"]) if data["peak_price"] is not None else entry_px
                    out[sym] = OpenPosition(
                        symbol=sym,
                        side=side,  # type: ignore[arg-type]
                        qty=float(data["qty"]),
                        entry_price=entry_px,
                        entry_ts_ms=int(data["entry_ts_ms"]),
                        stop_loss=float(data["stop_loss"]) if data["stop_loss"] is not None else None,
                        take_profit=float(data["take_profit"]) if data["take_profit"] is not None else None,
                        peak_price=peak_px,
                        trailing_active=bool(data["trailing_active"]),
                        max_hold_deadline_ms=(
                            int(data["max_hold_deadline_ms"]) if data["max_hold_deadline_ms"] is not None else None
                        ),
                        entry_fee_usd=float(data["entry_fee_usd"]) if data["entry_fee_usd"] is not None else 0.0,
                        source_event_id=data["source_event_id"],
                        source_feed=data["source_feed"],
                        peak_ts_ms=int(data["peak_ts_ms"]) if data.get("peak_ts_ms") is not None else int(data["entry_ts_ms"]),
                        breakeven_locked=bool(data.get("breakeven_locked", False)),
                        peak_volume_usd=float(data["peak_volume_usd"]) if data.get("peak_volume_usd") is not None else 0.0,
                        entry_atr=float(data["entry_atr"]) if data.get("entry_atr") is not None else None,
                        source_title=str(data["source_title"]) if data.get("source_title") is not None else None,
                        worst_price=(
                            float(data["worst_price"]) if data.get("worst_price") is not None else entry_px
                        ),
                    )
            except Exception as exc:
                self.logger.warning(f"[{slot_id}] Corrupt runtime file {path.name} ({exc}); resetting")
                atomic_write_json(path, default_symbol_runtime(sym, slot_id))
        return out

    def save_symbol_position(self, slot_id: str, symbol: str, pos: Optional[OpenPosition]) -> None:
        sym = symbol.upper().strip()
        path = self.symbol_path(slot_id, sym)
        if pos is None:
            atomic_write_json(path, default_symbol_runtime(sym, slot_id))
        else:
            atomic_write_json(path, position_to_runtime_dict(pos, slot_id))

    def sync_slot(
        self,
        slot_id: str,
        symbols: Iterable[str],
        positions: Dict[str, OpenPosition],
        start_balance_usd: float,
        realized_balance_usd: float,
    ) -> None:
        sym_set = {s.upper().strip() for s in symbols}
        sym_set.update(positions.keys())
        for sym in sorted(sym_set):
            self.save_symbol_position(slot_id, sym, positions.get(sym))
        self.save_slot_meta(slot_id, start_balance_usd, realized_balance_usd)

    def export_backup(self, output_dir: Optional[Path] = None) -> Path:
        target_dir = Path(output_dir) if output_dir is not None else (self.runtime_dir / "_backups")
        target_dir.mkdir(parents=True, exist_ok=True)
        slots_payload: Dict[str, Dict[str, Any]] = {}
        total_symbols = 0
        if self.runtime_dir.exists():
            for item in sorted(self.runtime_dir.iterdir()):
                if not item.is_dir() or item.name.startswith("_"):
                    continue
                slot_data: Dict[str, Any] = {}
                for jf in sorted(item.glob("*.json")):
                    try:
                        slot_data[jf.stem] = json.loads(jf.read_text(encoding="utf-8"))
                        if not jf.stem.startswith("_"):
                            total_symbols += 1
                    except Exception:
                        continue
                slots_payload[item.name] = slot_data
        now = datetime.datetime.now(datetime.timezone.utc)
        payload = {
            "metadata": {
                "created_at_utc": now.isoformat(),
                "total_slots": len(slots_payload),
                "total_symbols": total_symbols,
            },
            "slots": slots_payload,
        }
        ts_str = now.strftime("%Y%m%d_%H%M%S")
        backup_file = target_dir / f"runtime_backup_{ts_str}.json"
        atomic_write_json(backup_file, payload)
        atomic_write_json(target_dir / "runtime_backup_latest.json", payload)
        return backup_file
