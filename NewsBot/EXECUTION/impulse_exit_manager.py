# Path: NewsBot/EXECUTION/impulse_exit_manager.py
# Role: 5-слойный виртуальный менеджер выходов (SL -> Breakeven -> EarlyKill -> Stall/VolDecay -> max(ATR,fix) Trailing -> MaxHold)

from __future__ import annotations

import dataclasses
from typing import Optional, Sequence, Tuple

from NewsBot.CORE.config_loader import ExitManagementConfig
from NewsBot.CORE.models import ExitReasonType, OpenPosition


class ImpulseExitManager:
    """
    Чистая доменная логика сопровождения новостной импульсной позиции (0 физических ордеров, 0 I/O):
    1. Виртуальный SL (включая уже подтянутый безубыток) — проверяется первым;
    2. Breakeven Lock — перенос виртуального SL в entry ± offset после trigger_profit_ratio;
    3. Early No-Follow-Through — ранний срез мёртвой новости через check_after_sec;
    4. Impulse Exhaustion — затухание пика (IMPULSE_STALL) и спад оборота @aggTrade (VOLUME_EXHAUSTION);
    5. Адаптивный трейлинг-стоп:
       - активация на расстоянии max(activation_atr_multiplier * ATR, activation_fixed_ratio * entry);
       - шаг отката от пика: max(callback_atr_multiplier * ATR, callback_fixed_ratio * peak);
    6. Фиксированный TP (если задан) и жёсткий MaxHold.
    """

    def __init__(self, cfg: ExitManagementConfig, equity_symbols: Sequence[str] = ()):
        self.cfg = cfg
        self._equity_symbols = {str(s).upper().strip() for s in equity_symbols if str(s).strip()}

    @staticmethod
    def _favorable_profit_ratio(pos: OpenPosition, price: float) -> float:
        if pos.entry_price <= 0.0:
            return 0.0
        return (
            (price - pos.entry_price) / pos.entry_price
            if pos.side == "LONG"
            else (pos.entry_price - price) / pos.entry_price
        )

    def evaluate(
        self,
        pos: OpenPosition,
        current_price: float,
        now_ms: int,
        current_volume_usd: Optional[float] = None,
    ) -> Tuple[OpenPosition, Optional[ExitReasonType]]:
        if current_price <= 0.0:
            return pos, None

        ts_ms = int(now_ms)

        # 1. Виртуальный Stop-Loss (или подтянутый безубыток BREAKEVEN_STOP) — всегда проверяется первым
        if pos.stop_loss is not None:
            if (pos.side == "LONG" and current_price <= pos.stop_loss) or (
                pos.side == "SHORT" and current_price >= pos.stop_loss
            ):
                return pos, ("BREAKEVEN_STOP" if pos.breakeven_locked else "STOP_LOSS")

        # Обновляем пик (MFE), худшую цену (MAE), время пика и пиковый оборот @aggTrade
        new_peak = pos.peak_price
        new_peak_ts = pos.peak_ts_ms if pos.peak_ts_ms is not None else pos.entry_ts_ms
        new_worst = pos.worst_price if pos.worst_price is not None else pos.entry_price
        if pos.side == "LONG":
            if current_price > new_peak:
                new_peak = current_price
                new_peak_ts = ts_ms
            if current_price < new_worst:
                new_worst = current_price
        else:
            if current_price < new_peak:
                new_peak = current_price
                new_peak_ts = ts_ms
            if current_price > new_worst:
                new_worst = current_price

        new_peak_vol = pos.peak_volume_usd
        if current_volume_usd is not None and current_volume_usd > new_peak_vol:
            new_peak_vol = float(current_volume_usd)

        # 2. Адаптивный Breakeven Lock: триггер = max(trigger_atr_multiplier * ATR, trigger_profit_ratio * entry)
        be_cfg = self.cfg.breakeven
        new_sl = pos.stop_loss
        be_locked = pos.breakeven_locked
        atr_val = pos.entry_atr or 0.0
        peak_profit_ratio = self._favorable_profit_ratio(pos, new_peak)
        cur_profit_ratio = self._favorable_profit_ratio(pos, current_price)
        favorable_dist = (new_peak - pos.entry_price) if pos.side == "LONG" else (pos.entry_price - new_peak)

        if be_cfg.enabled and not be_locked and pos.entry_price > 0.0:
            be_ratio = be_cfg.trigger_profit_ratio
            if be_cfg.equity_trigger_profit_ratio is not None and pos.symbol.upper().strip() in self._equity_symbols:
                be_ratio = be_cfg.equity_trigger_profit_ratio
            be_trigger_dist = max(be_cfg.trigger_atr_multiplier * atr_val, be_ratio * pos.entry_price)
            if favorable_dist >= be_trigger_dist:
                be_level = (
                    pos.entry_price * (1.0 + be_cfg.offset_profit_ratio)
                    if pos.side == "LONG"
                    else pos.entry_price * (1.0 - be_cfg.offset_profit_ratio)
                )
                if new_sl is None or (pos.side == "LONG" and be_level > new_sl) or (pos.side == "SHORT" and be_level < new_sl):
                    new_sl = be_level
                be_locked = True

        # 3. Активация адаптивного трейлинга: дистанция = max(mult * ATR, fix_ratio * entry)
        tr_cfg = self.cfg.trailing
        trailing_active = pos.trailing_active
        if tr_cfg.enabled and not trailing_active and pos.entry_price > 0.0:
            act_dist = max(tr_cfg.activation_atr_multiplier * atr_val, tr_cfg.activation_fixed_ratio * pos.entry_price)
            if favorable_dist >= act_dist:
                trailing_active = True

        updated_pos = (
            dataclasses.replace(
                pos,
                stop_loss=new_sl,
                peak_price=new_peak,
                peak_ts_ms=new_peak_ts,
                breakeven_locked=be_locked,
                trailing_active=trailing_active,
                peak_volume_usd=new_peak_vol,
                worst_price=new_worst,
            )
            if (
                new_sl != pos.stop_loss
                or new_peak != pos.peak_price
                or new_peak_ts != pos.peak_ts_ms
                or be_locked != pos.breakeven_locked
                or trailing_active != pos.trailing_active
                or new_peak_vol != pos.peak_volume_usd
                or new_worst != pos.worst_price
            )
            else pos
        )

        # 4. Проверка срабатывания трейлинг-стопа: шаг отката = max(mult * ATR, fix_ratio * peak)
        if tr_cfg.enabled and updated_pos.trailing_active:
            cb_dist = max(tr_cfg.callback_atr_multiplier * atr_val, tr_cfg.callback_fixed_ratio * updated_pos.peak_price)
            if updated_pos.side == "LONG" and current_price <= (updated_pos.peak_price - cb_dist):
                return updated_pos, "TRAILING_STOP"
            if updated_pos.side == "SHORT" and current_price >= (updated_pos.peak_price + cb_dist):
                return updated_pos, "TRAILING_STOP"

        # 5. Фиксированный Take-Profit (если задан)
        if updated_pos.take_profit is not None:
            if (updated_pos.side == "LONG" and current_price >= updated_pos.take_profit) or (
                updated_pos.side == "SHORT" and current_price <= updated_pos.take_profit
            ):
                return updated_pos, "TAKE_PROFIT"

        # 6. Early No-Follow-Through (ATR-адаптивный срез мёртвой/ушедшей в минус новости + 15м контроль тишины)
        nf_cfg = self.cfg.early_no_follow_through
        elapsed_sec = max(0.0, (ts_ms - updated_pos.entry_ts_ms) / 1000.0)
        if nf_cfg.enabled and elapsed_sec >= nf_cfg.check_after_sec:
            atr_ratio = (atr_val / pos.entry_price) if (atr_val > 0.0 and pos.entry_price > 0.0) else 0.0
            req_move = max(nf_cfg.min_favorable_move_ratio, nf_cfg.min_favorable_atr_multiplier * atr_ratio)
            if peak_profit_ratio < req_move:
                if nf_cfg.adverse_cut_loss_ratio is None or cur_profit_ratio <= -abs(nf_cfg.adverse_cut_loss_ratio):
                    return updated_pos, "NO_FOLLOW_THROUGH"
        if (
            nf_cfg.enabled
            and nf_cfg.mid_hold_check_sec is not None
            and not updated_pos.trailing_active
            and elapsed_sec >= nf_cfg.mid_hold_check_sec
            and cur_profit_ratio < nf_cfg.mid_hold_min_profit_ratio
        ):
            return updated_pos, "NO_FOLLOW_THROUGH"

        # 7. Impulse Exhaustion: застой пика цены (IMPULSE_STALL)
        ie_cfg = self.cfg.impulse_exhaustion
        if ie_cfg.peak_stall_enabled and cur_profit_ratio >= ie_cfg.peak_stall_min_profit_ratio:
            stall_sec = max(0.0, (ts_ms - new_peak_ts) / 1000.0)
            if stall_sec >= ie_cfg.peak_stall_sec:
                return updated_pos, "IMPULSE_STALL"

        # 8. Impulse Exhaustion: спад оборота @aggTrade (VOLUME_EXHAUSTION)
        if (
            ie_cfg.volume_decay_enabled
            and current_volume_usd is not None
            and updated_pos.peak_volume_usd > 0.0
            and cur_profit_ratio >= ie_cfg.volume_decay_min_profit_ratio
        ):
            pullback_from_peak = (
                (updated_pos.peak_price - current_price) / updated_pos.peak_price
                if updated_pos.side == "LONG"
                else (current_price - updated_pos.peak_price) / updated_pos.peak_price
            )
            vol_ratio = current_volume_usd / updated_pos.peak_volume_usd
            if vol_ratio <= ie_cfg.volume_decay_ratio and pullback_from_peak >= ie_cfg.volume_decay_pullback_ratio:
                return updated_pos, "VOLUME_EXHAUSTION"

        # 9. Жёсткий потолок времени удержания (MaxHold)
        if updated_pos.max_hold_deadline_ms is not None and ts_ms >= int(updated_pos.max_hold_deadline_ms):
            return updated_pos, "MAX_HOLD_TIMEOUT"

        return updated_pos, None
