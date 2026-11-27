# Path: NewsBot/MICROSTRUCTURE/atr_calculator.py
# Role: Кэш расчёта ATR по свечам Binance Futures и вычисления стоп-лосса (2*ATR / ratio / none, вне Hot Path)

from __future__ import annotations

import asyncio
import contextlib
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.config_loader import StopLossConfig
from NewsBot.CORE.models import SideType
from NewsBot.CORE.spec_manager import SpecManager

KlinesFetcherFn = Callable[[str, str, int], List[List[Any]]]


def compute_atr_from_klines(klines: Sequence[Sequence[Any]], period: int) -> Optional[float]:
    """
    Считает True Range и Wilder/SMA ATR по массиву Binance klines:
    каждая строка: [open_time, open, high, low, close, ...].
    """
    n = int(period)
    if n < 1 or len(klines) < (n + 1):
        return None
    trs: List[float] = []
    for i in range(1, len(klines)):
        try:
            high = float(klines[i][2])
            low = float(klines[i][3])
            prev_close = float(klines[i - 1][4])
        except (IndexError, TypeError, ValueError):
            continue
        tr = max(high - low, abs(high - prev_close), abs(low - prev_close))
        trs.append(tr)
    if len(trs) < n:
        return None
    atr = sum(trs[:n]) / float(n)
    for tr in trs[n:]:
        atr = ((atr * (n - 1)) + tr) / float(n)
    return atr if atr > 0.0 else None


class AtrStopCalculator:
    """
    Хранит в памяти актуальные значения ATR для символов вочлиста и вычисляет стоп-лосс за O(1):
    - обновление ATR выполняется фоновой задачей по REST klines строго ВНЕ Hot Path;
    - при mode='atr' считает entry -/+ atr_multiplier * atr (с fallback на fixed_ratio до загрузки ATR);
    - при mode='ratio' считает entry * (1 -/+ fixed_ratio);
    - при mode='none' возвращает None.
    """

    def __init__(
        self,
        cfg: StopLossConfig,
        spec_manager: SpecManager,
        klines_fetcher: Optional[KlinesFetcherFn] = None,
    ):
        self.cfg = cfg
        self.spec_manager = spec_manager
        self._klines_fetcher = klines_fetcher
        self.logger = UnifiedLogger("AtrStopCalc")
        self._atr_by_symbol: Dict[str, float] = {}
        self._task: Optional[asyncio.Task[None]] = None

    def set_atr(self, symbol: str, atr_value: float) -> None:
        if atr_value > 0.0:
            self._atr_by_symbol[symbol.upper().strip()] = float(atr_value)

    def get_atr(self, symbol: str) -> Optional[float]:
        return self._atr_by_symbol.get(symbol.upper().strip())

    def refresh_symbols_sync(self, symbols: Iterable[str]) -> Dict[str, float]:
        if self.cfg.mode != "atr" or self._klines_fetcher is None:
            return {}
        limit = max(self.cfg.atr_period + 5, 30)
        updated: Dict[str, float] = {}
        for raw_sym in symbols:
            sym = str(raw_sym).upper().strip()
            if not sym:
                continue
            try:
                klines = self._klines_fetcher(sym, self.cfg.atr_timeframe, limit)
                # Исключаем последнюю незакрытую свечу при достаточном количестве баров
                closed_klines = klines[:-1] if len(klines) > (self.cfg.atr_period + 1) else klines
                atr_val = compute_atr_from_klines(closed_klines, self.cfg.atr_period)
                if atr_val is not None:
                    self._atr_by_symbol[sym] = atr_val
                    updated[sym] = atr_val
            except Exception as exc:
                self.logger.debug(f"[ATR] Не удалось обновить ATR для {sym}: {exc}")
        return updated

    async def start_background_refresh(self, symbols: Sequence[str]) -> None:
        if self.cfg.mode != "atr" or self._klines_fetcher is None:
            return
        if self._task is not None and not self._task.done():
            return
        self._task = asyncio.create_task(self._refresh_loop(list(symbols)), name="atr_background_refresh")

    async def stop(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        self._task = None

    async def _refresh_loop(self, symbols: List[str]) -> None:
        while True:
            try:
                updated = await asyncio.to_thread(self.refresh_symbols_sync, symbols)
                if updated:
                    self.logger.info(
                        f"[ATR] Обновлено {len(updated)}/{len(symbols)} символов "
                        f"({self.cfg.atr_timeframe}, p={self.cfg.atr_period}, x{self.cfg.atr_multiplier})"
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.warning(f"[ATR] Ошибка фонового обновления: {exc}")
            await asyncio.sleep(self.cfg.atr_refresh_sec)

    def calculate_stop_loss(self, symbol: str, side: SideType, entry_price: float) -> Optional[float]:
        """O(1) расчёт округлённого уровня виртуального стоп-лосса для Hot Path и Precompute."""
        if entry_price <= 0.0 or self.cfg.mode == "none":
            return None
        sym = symbol.upper().strip()
        raw_sl: Optional[float] = None

        if self.cfg.mode == "atr":
            atr_val = self._atr_by_symbol.get(sym)
            if atr_val is not None and atr_val > 0.0:
                dist = atr_val * self.cfg.atr_multiplier
                raw_sl = (entry_price - dist) if side == "LONG" else (entry_price + dist)
            elif self.cfg.fixed_ratio is not None:
                raw_sl = (
                    entry_price * (1.0 - self.cfg.fixed_ratio)
                    if side == "LONG"
                    else entry_price * (1.0 + self.cfg.fixed_ratio)
                )
        elif self.cfg.mode == "ratio" and self.cfg.fixed_ratio is not None:
            raw_sl = (
                entry_price * (1.0 - self.cfg.fixed_ratio)
                if side == "LONG"
                else entry_price * (1.0 + self.cfg.fixed_ratio)
            )

        if raw_sl is None or raw_sl <= 0.0:
            return None
        if self.spec_manager.has_spec(sym):
            return self.spec_manager.round_price(sym, raw_sl)
        return round(raw_sl, 6)
