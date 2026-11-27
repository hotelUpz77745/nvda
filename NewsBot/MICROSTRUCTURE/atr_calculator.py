# Path: NewsBot/MICROSTRUCTURE/atr_calculator.py
# Role: Кэш расчёта ATR и 15m open-цены по свечам Binance Futures, виртуальный SL и ATR Risk-Parity сайзинг (O(1) в Hot Path)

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
    Считает True Range и Wilder ATR по массиву Binance klines:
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
    Хранит в памяти актуальные значения ATR и цены открытия текущей 15m свечи (0 доп. HTTP-запросов):
    - обновление ATR выполняется до старта цикла и фоновой задачей по REST klines строго ВНЕ Hot Path;
    - calculate_stop_loss(): O(1) расчёт виртуального SL (2*ATR / fixed_pct_from_entry / none);
    - calculate_risk_parity_notional(): расчёт notional для равного риска в USD на каждую сделку;
    - get_bar_open(): опорная цена открытия текущей 15m свечи для 15m Pre-News Insider Анти-FOMO.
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
        self._bar_open_by_symbol: Dict[str, float] = {}
        self._task: Optional[asyncio.Task[None]] = None

    def set_atr(self, symbol: str, atr_value: float) -> None:
        if atr_value > 0.0:
            self._atr_by_symbol[symbol.upper().strip()] = float(atr_value)

    def get_atr(self, symbol: str) -> Optional[float]:
        return self._atr_by_symbol.get(symbol.upper().strip())

    def set_bar_open(self, symbol: str, open_price: float) -> None:
        if open_price > 0.0:
            self._bar_open_by_symbol[symbol.upper().strip()] = float(open_price)

    def get_bar_open(self, symbol: str) -> Optional[float]:
        return self._bar_open_by_symbol.get(symbol.upper().strip())

    def refresh_symbols_sync(self, symbols: Iterable[str]) -> Dict[str, float]:
        if self.cfg.mode != "atr" or self._klines_fetcher is None:
            return {}
        limit = max(self.cfg.atr.period + 5, 30)
        updated: Dict[str, float] = {}
        for raw_sym in symbols:
            sym = str(raw_sym).upper().strip()
            if not sym:
                continue
            try:
                klines = self._klines_fetcher(sym, self.cfg.atr.timeframe, limit)
                if klines:
                    try:
                        open_px = float(klines[-1][1])
                        if open_px > 0.0:
                            self._bar_open_by_symbol[sym] = open_px
                    except (IndexError, TypeError, ValueError):
                        pass
                closed_klines = klines[:-1] if len(klines) > (self.cfg.atr.period + 1) else klines
                atr_val = compute_atr_from_klines(closed_klines, self.cfg.atr.period)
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
                        f"({self.cfg.atr.timeframe}, p={self.cfg.atr.period}, x{self.cfg.atr.multiplier})"
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.warning(f"[ATR] Ошибка фонового обновления: {exc}")
            await asyncio.sleep(self.cfg.atr.refresh_sec)

    def calculate_stop_loss(self, symbol: str, side: SideType, entry_price: float) -> Optional[float]:
        """O(1) расчёт округлённого уровня виртуального стоп-лосса из снапшота."""
        if entry_price <= 0.0 or self.cfg.mode == "none":
            return None
        sym = symbol.upper().strip()
        raw_sl: Optional[float] = None

        if self.cfg.mode == "atr":
            atr_val = self._atr_by_symbol.get(sym)
            if atr_val is not None and atr_val > 0.0:
                dist = atr_val * self.cfg.atr.multiplier
                raw_sl = (entry_price - dist) if side == "LONG" else (entry_price + dist)
            elif self.cfg.atr.fallback_distance_from_entry_ratio is not None:
                fb = self.cfg.atr.fallback_distance_from_entry_ratio
                raw_sl = (entry_price * (1.0 - fb)) if side == "LONG" else (entry_price * (1.0 + fb))
        elif self.cfg.mode == "fixed_pct_from_entry":
            dist_r = self.cfg.fixed_pct_from_entry.distance_from_entry_ratio
            raw_sl = (entry_price * (1.0 - dist_r)) if side == "LONG" else (entry_price * (1.0 + dist_r))

        if raw_sl is None or raw_sl <= 0.0:
            return None
        if self.spec_manager.has_spec(sym):
            return self.spec_manager.round_price(sym, raw_sl)
        return round(raw_sl, 6)

    def calculate_risk_parity_notional(
        self,
        symbol: str,
        side: SideType,
        entry_price: float,
        risk_per_trade_usd: float,
        min_notional_usd: float,
        max_notional_usd: float,
    ) -> float:
        """
        ATR Risk-Parity сайзинг: подбирает notional так, чтобы срабатывание виртуального SL
        приводило к одинаковому убытку risk_per_trade_usd на любом тикере.
        """
        if entry_price <= 0.0 or risk_per_trade_usd <= 0.0:
            return max(0.0, float(min_notional_usd))
        sl_px = self.calculate_stop_loss(symbol, side, entry_price)
        if sl_px is None:
            return max(0.0, float(min_notional_usd))
        sl_dist_ratio = abs(entry_price - sl_px) / entry_price
        if sl_dist_ratio <= 1e-6:
            return max(0.0, float(min_notional_usd))
        raw_notional = float(risk_per_trade_usd) / sl_dist_ratio
        return max(float(min_notional_usd), min(float(max_notional_usd), raw_notional))
