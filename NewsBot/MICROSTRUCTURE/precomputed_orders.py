# Path: NewsBot/MICROSTRUCTURE/precomputed_orders.py
# Role: Кэш предрасчитанных заготовок ордеров (< 0.1 мс): fixed/reinvest/ATR Risk-Parity и Auto-IOC щит на крупных сайзах

from __future__ import annotations

from typing import Dict, Optional, Tuple

from NewsBot.CORE.config_loader import (
    CapitalConfig,
    EntryExecutionConfig,
    ExitManagementConfig,
)
from NewsBot.CORE.models import BookTickerTick, OrderKind, PreparedOrderTemplate, SideType
from NewsBot.CORE.spec_manager import SpecManager, format_decimal_str
from NewsBot.MICROSTRUCTURE.atr_calculator import AtrStopCalculator


class PrecomputedOrderCache:
    """
    Обновляется в фоне на каждый @bookTicker по символам вочлиста:
    - поддерживает 3 режима сайзинга: 'fixed', 'reinvest' и 'risk_parity_atr' (равный риск в USD на сделку);
    - при росте notional >= auto_ioc_above_notional_usd автоматически включает щит LIMIT_IOC с price_cap;
    - заранее считает qty, limit_price, виртуальный SL и форматирует десятичные строки (< 0.1 мс в Hot Path).
    """

    def __init__(
        self,
        capital_cfg: CapitalConfig,
        entry_cfg: EntryExecutionConfig,
        exit_cfg: ExitManagementConfig,
        spec_manager: SpecManager,
        stop_calc: Optional[AtrStopCalculator] = None,
    ):
        self.capital_cfg = capital_cfg
        self.entry_cfg = entry_cfg
        self.exit_cfg = exit_cfg
        self.spec_manager = spec_manager
        self.stop_calc = stop_calc
        self._templates: Dict[str, Tuple[Optional[PreparedOrderTemplate], Optional[PreparedOrderTemplate]]] = {}

    def _target_notional_usd(self, symbol: str, side: SideType, ref_price: float, equity_usd: float) -> float:
        mode = self.capital_cfg.sizing_mode
        if mode == "reinvest":
            return max(0.0, float(equity_usd) * self.capital_cfg.reinvest_notional_equity_ratio)
        if mode == "risk_parity_atr" and self.stop_calc is not None:
            return self.stop_calc.calculate_risk_parity_notional(
                symbol=symbol,
                side=side,
                entry_price=ref_price,
                risk_per_trade_usd=self.capital_cfg.risk_parity_risk_per_trade_usd,
                min_notional_usd=self.capital_cfg.risk_parity_min_notional_usd,
                max_notional_usd=self.capital_cfg.risk_parity_max_notional_usd,
            )
        return max(0.0, float(self.capital_cfg.fixed_notional_usd))

    def _resolve_order_type(self, notional_usd: float) -> OrderKind:
        if self.entry_cfg.order_type == "LIMIT_IOC":
            return "LIMIT_IOC"
        thr = self.entry_cfg.auto_ioc_above_notional_usd
        if thr is not None and notional_usd >= thr:
            return "LIMIT_IOC"
        return "MARKET"

    def _build_side_template(
        self,
        symbol: str,
        side: SideType,
        ref_price: float,
        notional_usd: float,
        ts_ms: int,
    ) -> Optional[PreparedOrderTemplate]:
        if ref_price <= 0.0 or notional_usd <= 0.0:
            return None
        raw_qty = notional_usd / ref_price
        qty = self.spec_manager.round_qty(symbol, raw_qty)
        if qty <= 0.0 or not self.spec_manager.check_min_notional(symbol, qty, ref_price):
            return None

        eff_order_type = self._resolve_order_type(notional_usd)
        cap = self.entry_cfg.ioc_slippage_cap_ratio
        limit_px: Optional[float] = None
        limit_px_str: Optional[str] = None
        if eff_order_type == "LIMIT_IOC":
            raw_limit = ref_price * (1.0 + cap) if side == "LONG" else ref_price * (1.0 - cap)
            limit_px = self.spec_manager.round_price(symbol, raw_limit)
            limit_px_str = format_decimal_str(limit_px)

        sl_px: Optional[float] = (
            self.stop_calc.calculate_stop_loss(symbol, side, ref_price) if self.stop_calc is not None else None
        )
        entry_atr: Optional[float] = self.stop_calc.get_atr(symbol) if self.stop_calc is not None else None

        tp_px: Optional[float] = None
        if self.exit_cfg.take_profit_ratio is not None:
            raw_tp = (
                ref_price * (1.0 + self.exit_cfg.take_profit_ratio)
                if side == "LONG"
                else ref_price * (1.0 - self.exit_cfg.take_profit_ratio)
            )
            tp_px = self.spec_manager.round_price(symbol, raw_tp)

        return PreparedOrderTemplate(
            symbol=symbol,
            side=side,
            binance_side="BUY" if side == "LONG" else "SELL",
            order_type=eff_order_type,
            qty=qty,
            qty_str=format_decimal_str(qty),
            limit_price=limit_px,
            limit_price_str=limit_px_str,
            ref_price=ref_price,
            stop_loss=sl_px,
            take_profit=tp_px,
            updated_ts_ms=ts_ms,
            entry_atr=entry_atr,
        )

    def update_from_tick(self, tick: BookTickerTick, equity_usd: float) -> None:
        sym = tick.symbol.upper().strip()
        if not self.spec_manager.has_spec(sym):
            return
        notional_long = self._target_notional_usd(sym, "LONG", tick.ask_price, equity_usd)
        notional_short = self._target_notional_usd(sym, "SHORT", tick.bid_price, equity_usd)
        long_tpl = self._build_side_template(sym, "LONG", tick.ask_price, notional_long, tick.event_time_ms)
        short_tpl = self._build_side_template(sym, "SHORT", tick.bid_price, notional_short, tick.event_time_ms)
        self._templates[sym] = (long_tpl, short_tpl)

    def get_ready_template(
        self,
        symbol: str,
        side: SideType,
        now_ms: int,
        max_quote_age_ms: int,
    ) -> Optional[PreparedOrderTemplate]:
        pair = self._templates.get(symbol.upper().strip())
        if pair is None:
            return None
        tpl = pair[0] if side == "LONG" else pair[1]
        if tpl is None:
            return None
        if (int(now_ms) - int(tpl.updated_ts_ms)) > int(max_quote_age_ms):
            return None
        return tpl
