# Path: NewsBot/ANALYTICS/plotter.py
# Role: Генератор графика движения эквити и абсолютного пика баланса (ATH) по образцу HRON_3

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, List, Optional, Tuple

try:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt
    import numpy as np

    MATPLOTLIB_AVAILABLE = True
except ImportError:
    MATPLOTLIB_AVAILABLE = False

if TYPE_CHECKING:
    from NewsBot.ANALYTICS.live_analytics import LiveAnalyticsManager


def generate_equity_curve(
    analytics: "LiveAnalyticsManager",
    title_prefix: str = "NewsImpulse",
) -> Optional[Path]:
    """
    Генерирует PNG-график движения эквити и абсолютного пика баланса (ATH) строго по
    торговым результатам бота (реализованный PnL + плавающий PnL открытых позиций).
    Возвращает Path к PNG-файлу или None, если matplotlib не установлен.
    """
    if not MATPLOTLIB_AVAILABLE:
        return None

    st = analytics.state
    start_balance = float(st["start_balance_usd"])
    cur_balance = float(st["current_equity_usd"])
    realized_net = float(st["realized_pnl_usd"])
    unrealized = float(st["unrealized_pnl_usd"])
    net_profit_final = float(st["net_pnl_usd"])
    roi_pct = float(st["roi_pct"])
    peak_eq = max(float(st["peak_equity_usd"]), cur_balance, start_balance)
    peak_ts_ms = st.get("peak_equity_ts_ms")
    peak_realized = max(float(st.get("peak_realized_equity_usd", start_balance)), start_balance)
    min_eq = min(float(st["min_equity_usd"]), cur_balance, start_balance)
    max_dd_pct = float(st["max_drawdown_pct"])
    max_dd_usd = float(st["max_drawdown_usd"])
    trades_total = int(st["trades_total"])
    winrate_pct = float(st["winrate_pct"])

    started_ts_ms = st.get("started_ts_ms")
    start_dt = (
        datetime.fromtimestamp(float(started_ts_ms) / 1000.0, tz=timezone.utc).replace(tzinfo=None)
        if started_ts_ms
        else None
    )
    now_dt = datetime.now(timezone.utc).replace(tzinfo=None)

    ledger_points: List[Tuple[int, float]] = analytics.read_ledger_equity_points()
    # Если внутридневной плавающий ATH произошёл между 5-минутными слепками — внедряем его точку в серию
    if peak_ts_ms is not None and peak_eq > start_balance + 1e-4:
        ledger_points.append((int(peak_ts_ms), round(peak_eq, 4)))

    times, _, balances = analytics.snapshot_store.extract_series(
        scope_id=analytics.strategy_id,
        start_balance=start_balance,
        current_equity=cur_balance,
        start_dt=start_dt,
        now_dt=now_dt,
        ledger_points=ledger_points,
    )

    # Определяем точку максимального пика (ATH) на серии и абсолютный ATH за всё время работы бота
    series_max_idx = max(range(len(balances)), key=lambda idx: balances[idx])
    plot_peak_dt = times[series_max_idx]
    series_peak_val = balances[series_max_idx]
    ath_val = max(peak_eq, series_peak_val)
    ath_in_window = abs(series_peak_val - ath_val) <= 0.01
    peak_roi_pct = ((ath_val - start_balance) / max(1e-9, start_balance)) * 100.0

    analytics.images_dir.mkdir(parents=True, exist_ok=True)
    plot_file = analytics.images_dir / f"equity_curve_{analytics.strategy_id}.png"

    plt.style.use("dark_background")
    fig, ax1 = plt.subplots(figsize=(11.2, 6.0), dpi=130)
    try:
        fig.patch.set_facecolor("#0F131A")
        ax1.set_facecolor("#161B24")

        # Основная кривая эквити
        ax1.plot(times, balances, color="#29B6F6", linewidth=2.3, label="Эквити бота", zorder=4)

        # Базовая линия стартового баланса + зелёная/красная заливка
        ax1.axhline(
            start_balance,
            color="#78909C",
            linestyle="--",
            linewidth=1.2,
            alpha=0.75,
            label=f"Старт ({start_balance:,.2f} $)",
            zorder=3,
        )
        b_arr = np.array(balances, dtype=float)
        ax1.fill_between(
            times,
            b_arr,
            start_balance,
            where=(b_arr >= start_balance),
            color="#00D26A",
            alpha=0.18,
            interpolate=True,
            zorder=2,
        )
        ax1.fill_between(
            times,
            b_arr,
            start_balance,
            where=(b_arr < start_balance),
            color="#FF5252",
            alpha=0.18,
            interpolate=True,
            zorder=2,
        )

        # Линия и маркер абсолютного пика баланса (ATH)
        ax1.axhline(
            ath_val,
            color="#FFD54F",
            linestyle=":",
            linewidth=1.2,
            alpha=0.65,
            label=f"ATH пик ({ath_val:,.2f} $)",
            zorder=3,
        )
        ath_badge = f"ATH: {ath_val:,.2f} $ ({peak_roi_pct:+.2f}%)"
        is_ath_near_end = ath_in_window and (series_max_idx >= max(0, len(balances) - 2))
        if ath_in_window:
            ax1.scatter(
                [plot_peak_dt],
                [series_peak_val],
                color="#FFD54F",
                marker="*",
                s=170,
                zorder=7,
                edgecolors="#FFFFFF",
                linewidths=0.9,
            )
            ax1.annotate(
                ath_badge,
                xy=(plot_peak_dt, series_peak_val),
                xytext=(-110 if is_ath_near_end else 12, 14),
                textcoords="offset points",
                color="#FFF8E1",
                fontweight="bold",
                fontsize=9.0,
                parse_math=False,
                bbox=dict(boxstyle="round,pad=0.28", fc="#3B2F0B", ec="#FFD54F", alpha=0.92, lw=1.0),
                arrowprops=dict(arrowstyle="->", color="#FFD54F", lw=1.1, shrinkA=0, shrinkB=4),
                zorder=8,
            )

        # Финальная точка с плашкой текущего эквити
        end_color = "#00D26A" if net_profit_final >= 0.0 else "#FF5252"
        ax1.scatter([times[-1]], [balances[-1]], color=end_color, s=62, zorder=6, edgecolors="white", linewidths=1.4)
        sign = "+" if net_profit_final >= 0.0 else ""
        callout_txt = f"{balances[-1]:,.2f} $ ({sign}{net_profit_final:.2f}$)"
        end_y_off = -26 if is_ath_near_end else (16 if net_profit_final < 0.0 else -22)
        ax1.annotate(
            callout_txt,
            xy=(times[-1], balances[-1]),
            xytext=(-105, end_y_off),
            textcoords="offset points",
            color="white",
            fontweight="bold",
            fontsize=9.5,
            parse_math=False,
            bbox=dict(boxstyle="round,pad=0.3", fc=end_color, ec="none", alpha=0.88),
            arrowprops=dict(arrowstyle="->", connectionstyle="arc3,rad=0.18", color=end_color, lw=1.2),
            zorder=8,
        )

        # Границы шкалы с запасом под плашки
        all_vals = list(balances) + [start_balance, ath_val, min_eq]
        min_b = min(all_vals)
        max_b = max(all_vals)
        span = max_b - min_b
        pad = max(1.0, span * 0.22, start_balance * 0.002)
        ax1.set_ylim(min_b - pad, max_b + pad)

        # Правая шкала: Чистый Net Profit (USDT)
        ax2 = ax1.twinx()
        ax2.set_ylim(min_b - pad - start_balance, max_b + pad - start_balance)
        ax2.set_ylabel("Чистый Net Profit (USDT)", color="#90CAF9", fontsize=10, labelpad=8)
        ax2.tick_params(axis="y", labelcolor="#90CAF9", labelsize=9)

        # Оформление осей, сетки и легенды
        mode_tag = str(st.get("mode", "")).upper()
        ax1.set_title(
            f"{title_prefix} [{mode_tag}] — Кривая эквити ({analytics.strategy_id})",
            fontsize=13.5,
            fontweight="bold",
            pad=14,
            color="#ECEFF1",
        )
        ax1.set_xlabel("Дата / Время (UTC)", fontsize=10, color="#B0BEC5")
        ax1.set_ylabel("Эквити бота (USDT)", fontsize=10, color="#ECEFF1")
        ax1.grid(True, linestyle=":", alpha=0.25, color="#CFD8DC")

        locator = mdates.AutoDateLocator(minticks=4, maxticks=8)
        ax1.xaxis.set_major_locator(locator)
        ax1.xaxis.set_major_formatter(mdates.DateFormatter("%m-%d %H:%M"))
        ax1.tick_params(axis="x", rotation=28, labelsize=8.8, colors="#B0BEC5")
        ax1.tick_params(axis="y", labelsize=9, colors="#ECEFF1")
        ax1.legend(loc="lower left", facecolor="#161B24", edgecolor="#37474F", fontsize=8.5, labelcolor="#ECEFF1")

        # Моноширинная карточка сводки в левом верхнем углу (стиль HRON_3)
        stats_box = (
            f"ИТОГИ:\n"
            f"• Чистый Net Profit: {net_profit_final:+.2f} $ ({roi_pct:+.2f}%)\n"
            f"• Реализованный Net: {realized_net:+.2f} $\n"
            f"• Плавающий PnL (Float): {unrealized:+.2f} $\n"
            f"• ATH (Пик баланса): {ath_val:,.2f} $ ({peak_roi_pct:+.2f}%)\n"
            f"• Пик по закрытым: {peak_realized:,.2f} $\n"
            f"• Дно / MaxDD: {min_eq:,.2f} $ / {max_dd_pct:.2f}% (-{max_dd_usd:.2f} $)\n"
            f"• Баланс: {cur_balance:,.2f} $ (Старт: {start_balance:,.2f} $) | Сделок: {trades_total} (WR {winrate_pct:.1f}%)"
        )
        ax1.text(
            0.015,
            0.96,
            stats_box,
            transform=ax1.transAxes,
            verticalalignment="top",
            fontsize=8.5,
            family="monospace",
            color="#ECEFF1",
            parse_math=False,
            bbox=dict(boxstyle="round,pad=0.45", fc="#1E2633", ec="#37474F", alpha=0.92),
            zorder=9,
        )

        fig.tight_layout()
        fig.savefig(plot_file, dpi=130)
        return plot_file
    finally:
        plt.close(fig)
