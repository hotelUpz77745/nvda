# Path: tests/test_impulse_exit_manager.py
# Role: Тесты 5-слойного виртуального ImpulseExitManager (SL, Breakeven, EarlyKill, Stall, VolDecay, max(ATR,fix) Trailing, MaxHold)

from __future__ import annotations

import unittest

from NewsBot.CORE.config_loader import (
    BreakevenConfig,
    EarlyNoFollowConfig,
    ExitManagementConfig,
    ImpulseExhaustionConfig,
    TrailingConfig,
)
from NewsBot.CORE.models import OpenPosition
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager


class TestImpulseExitManager(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = ExitManagementConfig(
            take_profit_ratio=None,
            breakeven=BreakevenConfig(
                enabled=True,
                trigger_atr_multiplier=1.0,
                trigger_profit_ratio=0.008,
                offset_profit_ratio=0.0015,
            ),
            early_no_follow_through=EarlyNoFollowConfig(enabled=True, check_after_sec=90.0, min_favorable_move_ratio=0.003),
            impulse_exhaustion=ImpulseExhaustionConfig(
                peak_stall_enabled=True,
                peak_stall_sec=90.0,
                peak_stall_min_profit_ratio=0.005,
                volume_decay_enabled=True,
                volume_window_sec=15.0,
                volume_decay_ratio=0.25,
                volume_decay_min_profit_ratio=0.005,
                volume_decay_pullback_ratio=0.002,
            ),
            trailing=TrailingConfig(
                enabled=True,
                activation_atr_multiplier=1.0,
                activation_fixed_ratio=0.02,
                callback_atr_multiplier=1.0,
                callback_fixed_ratio=0.008,
            ),
            max_hold_sec=900.0,
        )
        self.mgr = ImpulseExitManager(self.cfg)

    def _long_pos(self, entry_atr: float = 0.5) -> OpenPosition:
        return OpenPosition(
            symbol="NVDAUSDT",
            side="LONG",
            qty=1.0,
            entry_price=100.0,
            entry_ts_ms=1_000_000,
            stop_loss=98.0,
            take_profit=None,
            peak_price=100.0,
            trailing_active=False,
            max_hold_deadline_ms=1_900_000,
            entry_fee_usd=0.01,
            peak_ts_ms=1_000_000,
            breakeven_locked=False,
            peak_volume_usd=0.0,
            entry_atr=entry_atr,
        )

    def test_hard_stop_loss_and_breakeven_lock(self) -> None:
        pos = self._long_pos()
        _, reason = self.mgr.evaluate(pos, current_price=97.9, now_ms=1_005_000)
        self.assertEqual(reason, "STOP_LOSS")

        # +1.0% -> перенос SL в безубыток (+0.15% = 100.15)
        pos, r1 = self.mgr.evaluate(pos, current_price=101.0, now_ms=1_010_000)
        self.assertIsNone(r1)
        self.assertTrue(pos.breakeven_locked)
        self.assertAlmostEqual(pos.stop_loss or 0.0, 100.15)

        # Возврат цены к 100.10 -> закрытие по подтянутому безубыточному SL (BREAKEVEN_STOP)
        _, r2 = self.mgr.evaluate(pos, current_price=100.10, now_ms=1_020_000)
        self.assertEqual(r2, "BREAKEVEN_STOP")

    def test_trailing_uses_max_of_atr_and_fixed_step(self) -> None:
        # ATR = 3.0 -> max(1.0 * 3.0, 0.02 * 100) = 3.0 для активации и max(1.0*3.0, 0.008*peak) = 3.0 для отката!
        pos = self._long_pos(entry_atr=3.0)
        pos, r1 = self.mgr.evaluate(pos, current_price=102.5, now_ms=1_010_000)
        self.assertIsNone(r1)
        self.assertFalse(pos.trailing_active)  # +2.5 < 3.0 (1*ATR)

        pos, r2 = self.mgr.evaluate(pos, current_price=110.0, now_ms=1_020_000)
        self.assertIsNone(r2)
        self.assertTrue(pos.trailing_active)

        # Откат на 2.5 до 107.5 (< 3.0 = 1*ATR) -> держим ракету
        pos, r3 = self.mgr.evaluate(pos, current_price=107.5, now_ms=1_025_000)
        self.assertIsNone(r3)

        # Откат на 3.1 до 106.9 (> 3.0) -> TRAILING_STOP
        _, r4 = self.mgr.evaluate(pos, current_price=106.9, now_ms=1_030_000)
        self.assertEqual(r4, "TRAILING_STOP")

    def test_early_no_follow_through_and_peak_stall_and_volume_exhaustion(self) -> None:
        # 1. Мёртвая новость через 95с (+0.1% < +0.3%) -> NO_FOLLOW_THROUGH
        pos_dead = self._long_pos()
        _, r_dead = self.mgr.evaluate(pos_dead, current_price=100.1, now_ms=1_095_000)
        self.assertEqual(r_dead, "NO_FOLLOW_THROUGH")

        # 2. Застой пика в плюсе: пик 101.2 в t=10с, далее 95с без нового пика -> IMPULSE_STALL
        pos_stall = self._long_pos()
        pos_stall, _ = self.mgr.evaluate(pos_stall, current_price=101.2, now_ms=1_010_000)
        _, r_stall = self.mgr.evaluate(pos_stall, current_price=101.0, now_ms=1_105_000)
        self.assertEqual(r_stall, "IMPULSE_STALL")

        # 3. Затухание объёма @aggTrade: пик объёма 100k, затем спад до 20k (<25%) и откат от пика 0.3% -> VOLUME_EXHAUSTION
        pos_vol = self._long_pos()
        pos_vol, _ = self.mgr.evaluate(pos_vol, current_price=101.5, now_ms=1_010_000, current_volume_usd=100_000.0)
        _, r_vol = self.mgr.evaluate(pos_vol, current_price=101.1, now_ms=1_025_000, current_volume_usd=20_000.0)
        self.assertEqual(r_vol, "VOLUME_EXHAUSTION")


if __name__ == "__main__":
    unittest.main()
