# Path: NewsBot/EXECUTION/impulse_exit_manager.py
# Role: Чистый доменный менеджер импульсных выходов (Virtual SL, TP, Activation Trailing Stop, MaxHold)

from __future__ import annotations

import dataclasses
from typing import Optional, Tuple

from NewsBot.CORE.config_loader import ExitManagementConfig
from NewsBot.CORE.models import ExitReasonType, OpenPosition


class ImpulseExitManager:
    """
    Чистая доменная логика сопровождения новостной импульсной позиции (SRP, 0 I/O):
    1. Обновляет peak_price и флаг trailing_active;
    2. Проверяет триггеры в строгом пессимистичном порядке:
       STOP_LOSS -> TRAILING_STOP -> TAKE_PROFIT -> MAX_HOLD_TIMEOUT.
    """

    def __init__(self, cfg: ExitManagementConfig):
        self.cfg = cfg

    def evaluate(
        self,
        pos: OpenPosition,
        current_price: float,
        now_ms: int,
    ) -> Tuple[OpenPosition, Optional[ExitReasonType]]:
        if current_price <= 0.0:
            return pos, None

        # 1. Базовый виртуальный Stop-Loss (всегда проверяется первым)
        if pos.stop_loss is not None:
            if (pos.side == "LONG" and current_price <= pos.stop_loss) or (
                pos.side == "SHORT" and current_price >= pos.stop_loss
            ):
                return pos, "STOP_LOSS"

        # 2. Обновление пика и активация трейлинг-стопа
        new_peak = pos.peak_price
        if pos.side == "LONG" and current_price > new_peak:
            new_peak = current_price
        elif pos.side == "SHORT" and current_price < new_peak:
            new_peak = current_price

        trailing_active = pos.trailing_active
        act_ratio = self.cfg.trailing_activation_ratio
        cb_ratio = self.cfg.trailing_callback_ratio
        if act_ratio is not None and cb_ratio is not None and pos.entry_price > 0.0:
            favorable_move = (
                (new_peak - pos.entry_price) / pos.entry_price
                if pos.side == "LONG"
                else (pos.entry_price - new_peak) / pos.entry_price
            )
            if favorable_move >= act_ratio:
                trailing_active = True

        updated_pos = (
            dataclasses.replace(pos, peak_price=new_peak, trailing_active=trailing_active)
            if (new_peak != pos.peak_price or trailing_active != pos.trailing_active)
            else pos
        )

        # 3. Проверка срабатывания трейлинг-стопа
        if updated_pos.trailing_active and cb_ratio is not None:
            if updated_pos.side == "LONG":
                trail_level = updated_pos.peak_price * (1.0 - cb_ratio)
                if current_price <= trail_level:
                    return updated_pos, "TRAILING_STOP"
            else:
                trail_level = updated_pos.peak_price * (1.0 + cb_ratio)
                if current_price >= trail_level:
                    return updated_pos, "TRAILING_STOP"

        # 4. Фиксированный Take-Profit (если задан)
        if updated_pos.take_profit is not None:
            if (updated_pos.side == "LONG" and current_price >= updated_pos.take_profit) or (
                updated_pos.side == "SHORT" and current_price <= updated_pos.take_profit
            ):
                return updated_pos, "TAKE_PROFIT"

        # 5. Выход по истечении времени жизни импульса (MaxHold)
        if updated_pos.max_hold_deadline_ms is not None and int(now_ms) >= int(updated_pos.max_hold_deadline_ms):
            return updated_pos, "MAX_HOLD_TIMEOUT"

        return updated_pos, None
