# Path: NewsBot/SERVICES/equity_cutoff_guard.py
# Role: Emergency Equity Cutoff — портфельный стоп-кран по просадке от High-Water Mark (из CLAVA)

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Set

from NewsBot.c_log import UnifiedLogger


@dataclass(frozen=True, slots=True)
class EquityCutoffConfig:
    enabled: bool
    max_drawdown_ratio: float
    close_open_positions_on_trip: bool
    pause_runtime_on_trip: bool
    notify_telegram: bool

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "EquityCutoffConfig":
        return cls(
            enabled=bool(raw["enabled"]),
            max_drawdown_ratio=float(raw["max_drawdown_ratio"]),
            close_open_positions_on_trip=bool(raw["close_open_positions_on_trip"]),
            pause_runtime_on_trip=bool(raw["pause_runtime_on_trip"]),
            notify_telegram=bool(raw["notify_telegram"]),
        )


class EmergencyEquityCutoffGuard:
    """Аварийный стоп-кран портфеля по просадке от HWM."""

    def __init__(self, cfg: EquityCutoffConfig, runtime: Any):
        self.logger = UnifiedLogger("EquityCutoffGuard")
        self.cfg = cfg
        self.runtime = runtime
        self._hwm_by_slot: Dict[str, float] = {}
        self._tripped_slots: Set[str] = set()

    @property
    def is_tripped(self) -> bool:
        return bool(self._tripped_slots)

    def get_slot_drawdown_ratio(self, slot: Any) -> float:
        eq = max(0.0, float(slot.broker.get_equity_usd()))
        start_b = max(1e-9, float(slot.passport.capital.start_balance_usd))
        hwm = self._hwm_by_slot.get(slot.slot_id, max(start_b, eq))
        if eq > hwm:
            hwm = eq
            self._hwm_by_slot[slot.slot_id] = hwm
        else:
            self._hwm_by_slot.setdefault(slot.slot_id, hwm)
        return max(0.0, (hwm - eq) / hwm) if hwm > 0.0 else 0.0

    def reset_on_manual_resume(self, slots: List[Any]) -> None:
        if not self._tripped_slots:
            return
        for slot in slots:
            if slot.slot_id in self._tripped_slots:
                cur_eq = max(1e-6, float(slot.broker.get_equity_usd()))
                self._hwm_by_slot[slot.slot_id] = cur_eq
        self._tripped_slots.clear()

    def evaluate_slots(self, slots: List[Any]) -> List[Dict[str, Any]]:
        if not self.cfg.enabled or self.cfg.max_drawdown_ratio <= 0.0:
            return []
        trips: List[Dict[str, Any]] = []
        for slot in slots:
            if slot.slot_id in self._tripped_slots:
                continue
            eq = max(0.0, float(slot.broker.get_equity_usd()))
            dd_ratio = self.get_slot_drawdown_ratio(slot)
            hwm = self._hwm_by_slot[slot.slot_id]
            if dd_ratio < self.cfg.max_drawdown_ratio:
                continue
            self._tripped_slots.add(slot.slot_id)
            closed_cnt = 0
            if self.cfg.close_open_positions_on_trip:
                for sym in list(slot.broker.get_all_open_positions().keys()):
                    if slot.broker.submit_close_market(sym, reason="EQUITY_CUTOFF"):
                        closed_cnt += 1
            if self.cfg.pause_runtime_on_trip and hasattr(self.runtime, "stop_trading"):
                self.runtime.stop_trading(persist_app_cfg=True)
            ev = {
                "slot_id": slot.slot_id,
                "hwm_usd": round(hwm, 2),
                "equity_usd": round(eq, 2),
                "dd_pct": round(dd_ratio * 100.0, 2),
                "limit_pct": round(self.cfg.max_drawdown_ratio * 100.0, 2),
                "closed_positions": closed_cnt,
            }
            trips.append(ev)
            self.logger.critical(f"[EQUITY_CUTOFF][{slot.slot_id}] TRIPPED DD={ev['dd_pct']:.2f}%")
            if self.cfg.notify_telegram and hasattr(self.runtime, "_dispatch_tg_alert"):
                self.runtime._dispatch_tg_alert(
                    f"🛑 <b>[EQUITY CUTOFF] {slot.slot_id}</b>\n"
                    f"DD: <b>-{ev['dd_pct']:.2f}%</b> >= <code>-{ev['limit_pct']:.2f}%</code> | Закрыто: <code>{closed_cnt}</code>"
                )
        return trips
