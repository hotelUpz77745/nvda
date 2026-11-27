# Path: tests/test_impulse_exit_manager.py
# Role: Тесты чистого доменного менеджера выходов (Virtual SL, Activation Trailing Stop, TP, MaxHold)

from __future__ import annotations

import unittest

from NewsBot.CORE.config_loader import ExitManagementConfig
from NewsBot.CORE.models import OpenPosition
from NewsBot.EXECUTION.impulse_exit_manager import ImpulseExitManager


class TestImpulseExitManager(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = ExitManagementConfig(
            stop_loss_ratio=0.015,
            take_profit_ratio=None,
            trailing_activation_ratio=0.02,
            trailing_callback_ratio=0.008,
            max_hold_sec=900.0,
        )
        self.mgr = ImpulseExitManager(self.cfg)

    def _long_pos(self) -> OpenPosition:
        return OpenPosition(
            symbol="NVDAUSDT",
            side="LONG",
            qty=1.0,
            entry_price=100.0,
            entry_ts_ms=1_000_000,
            stop_loss=98.5,
            take_profit=None,
            peak_price=100.0,
            trailing_active=False,
            max_hold_deadline_ms=1_900_000,
            entry_fee_usd=0.05,
        )

    def test_hard_stop_loss_triggers_first(self) -> None:
        pos = self._long_pos()
        _, reason = self.mgr.evaluate(pos, current_price=98.4, now_ms=1_005_000)
        self.assertEqual(reason, "STOP_LOSS")

    def test_activation_trailing_stop_catches_nvda_spike(self) -> None:
        pos = self._long_pos()
        # +1% -> трейлинг ещё не активирован
        pos, r1 = self.mgr.evaluate(pos, current_price=101.0, now_ms=1_010_000)
        self.assertIsNone(r1)
        self.assertFalse(pos.trailing_active)

        # +10% -> пик 110, трейлинг активирован
        pos, r2 = self.mgr.evaluate(pos, current_price=110.0, now_ms=1_020_000)
        self.assertIsNone(r2)
        self.assertTrue(pos.trailing_active)
        self.assertAlmostEqual(pos.peak_price, 110.0)

        # Откат на 0.5% до 109.45 (< 0.8% callback) -> держим
        pos, r3 = self.mgr.evaluate(pos, current_price=109.45, now_ms=1_025_000)
        self.assertIsNone(r3)

        # Откат на 0.9% до 109.00 (> 0.8% callback от 110 -> 109.12) -> TRAILING_STOP
        pos, r4 = self.mgr.evaluate(pos, current_price=109.00, now_ms=1_030_000)
        self.assertEqual(r4, "TRAILING_STOP")

    def test_max_hold_timeout_exits_stale_impulse(self) -> None:
        pos = self._long_pos()
        _, reason = self.mgr.evaluate(pos, current_price=100.2, now_ms=1_900_000)
        self.assertEqual(reason, "MAX_HOLD_TIMEOUT")


if __name__ == "__main__":
    unittest.main()
