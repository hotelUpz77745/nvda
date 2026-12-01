# Path: NewsBot/TG/router.py
# Role: Роутер Telegram-команд NewsBot / NewsPaper (Start/Stop/Status, Feed stats, Analytics, Logs)

from __future__ import annotations

import asyncio
import contextlib
from datetime import datetime, timezone
from typing import Any, Optional

from aiogram import F, Router
from aiogram.filters import Command
from aiogram.types import CallbackQuery, FSInputFile, Message

from NewsBot.ANALYTICS.plotter import MATPLOTLIB_AVAILABLE, generate_equity_curve
from NewsBot.c_log import UnifiedLogger
from NewsBot.TG.keyboards import (
    get_analytics_inline_keyboard,
    get_logs_inline_keyboard,
    get_main_keyboard,
)
from NewsBot.TG.log_export_service import LogExportService


class NewsTelegramRouter:
    """Роутер панели управления NewsBot / NewsPaper (идемпотентные Start/Stop/Status, Analytics, Logs)."""

    def __init__(self, runtime: Any, log_service: LogExportService):
        self.runtime = runtime
        self.log_service = log_service
        self.logger = UnifiedLogger("TGNewsRouter")
        self.router = Router(name="news_router")
        self._register_routes()

    def _register_routes(self) -> None:
        r = self.router
        r.message(Command("start"))(self.on_status)
        r.message(Command("help"))(self.on_status)
        r.message(Command("status"))(self.on_status)
        r.message(Command("analytics"))(self.on_analytics)
        r.message(Command("logs"))(self.on_logs)
        r.message(F.text == "▶️ Start")(self.on_start_trading)
        r.message(F.text == "⏸️ Stop")(self.on_stop_trading)
        r.message(F.text == "ℹ️ Status")(self.on_status)
        r.message(F.text == "📊 Analytics")(self.on_analytics)
        r.message(F.text == "📜 Logs")(self.on_logs)
        r.callback_query(F.data == "nb_an_chart")(self.cb_analytics_chart)
        r.callback_query(F.data == "nb_an_refresh")(self.cb_analytics_refresh)
        r.callback_query(F.data == "nb_an_csv")(self.cb_analytics_csv)
        r.callback_query(F.data == "nb_an_txt")(self.cb_analytics_txt)
        r.callback_query(F.data == "nb_logs_tail")(self.cb_logs_tail)
        r.callback_query(F.data == "nb_logs_zip")(self.cb_logs_zip)
        r.callback_query(F.data == "nb_logs_all")(self.cb_logs_all)
        r.callback_query(F.data == "nb_logs_backup")(self.cb_logs_backup)

    def _primary_slot(self) -> Optional[Any]:
        return self.runtime.slots[0] if getattr(self.runtime, "slots", None) else None

    def format_status_text(self) -> str:
        rt = self.runtime
        mode = getattr(rt, "mode", "PROD")
        mode_badge = "PAPER" if mode == "PAPER" else "PROD [LIVE HEDGE]"
        run_badge = "⏸️ Paused" if getattr(rt, "is_paused", False) else "▶️ Running"
        ipc_role = getattr(getattr(rt, "market_hub", None), "role", "UNKNOWN")
        ipc_syms = len(getattr(getattr(rt, "market_hub", None), "cluster_symbols", []))

        feed_hub = getattr(rt, "feed_hub", None)
        feeds_enabled = feed_hub.enabled_feed_names if feed_hub is not None else []
        feeds_conn = feed_hub.connected_feed_names if feed_hub is not None else []

        lines = [
            f"⚡ <b>NewsImpulse Control Panel</b> (<code>{mode_badge}</code>)",
            f"Статус торговли: <b>{run_badge}</b>",
            f"IPC Market Hub: <b>{ipc_role}</b> (<code>{ipc_syms}</code> символов)",
            f"News Feeds: <code>{len(feeds_conn)}/{len(feeds_enabled)}</code> ({', '.join(feeds_enabled) or 'none'})",
        ]

        slot = self._primary_slot()
        armor = getattr(rt, "armor", None)
        if armor is not None and hasattr(armor, "format_status_lines"):
            lines.extend(armor.format_status_lines(slot))

        if slot is not None:
            eq = slot.broker.get_equity_usd()
            open_pos = slot.broker.get_all_open_positions()
            st = slot.orchestrator.stats
            clf = slot.orchestrator.classifier
            ai_info = ""
            if hasattr(clf, "fast_path_hits") and hasattr(clf, "ai_escalations"):
                ai_info = f" | fast={clf.fast_path_hits}/ai={clf.ai_escalations}"
            lines.append("")
            lines.append(
                f"🎯 <b>Слот #1:</b> <code>{slot.slot_id}</code> "
                f"[<code>{slot.passport.passport_tier}</code> | <code>{slot.passport.classifier.engine}</code>{ai_info}]"
            )
            peak_eq = max(float(slot.analytics.state.get("peak_equity_usd", eq)), eq)
            lines.append(
                f"Equity: <b>${eq:,.2f}</b> (Peak: <code>${peak_eq:,.2f}</code>) | "
                f"Открыто: <b>{len(open_pos)}/{slot.passport.capital.max_open_positions}</b>"
            )
            lines.append(
                f"HotPath: seen=<code>{st['events_seen']}</code> → T0=<code>{st['tier0_passed']}</code> "
                f"→ guard=<code>{st.get('pre_llm_dropped', 0)}</code> → T1=<code>{st['tier1_signals']}</code> "
                f"→ blocked=<code>{st['gate_blocked']}</code> → filled=<code>{st['orders_filled']}</code> "
                f"(flips=<code>{st.get('hedge_flips', 0)}</code>)"
            )
            if open_pos:
                lines.append("")
                lines.append("📌 <b>Открытые позиции:</b>")
                for sym, pos in sorted(open_pos.items()):
                    px = float(getattr(slot.broker, "last_prices", {}).get(sym, pos.entry_price))
                    upnl = ((px - pos.entry_price) * pos.qty) if pos.side == "LONG" else ((pos.entry_price - px) * pos.qty)
                    sl_s = f"{pos.stop_loss:.6g}" if pos.stop_loss is not None else "—"
                    lines.append(
                        f"• <b>{sym}</b> <code>{pos.side}</code> qty=<code>{pos.qty}</code> "
                        f"in=<code>{pos.entry_price:.6g}</code> now=<code>{px:.6g}</code> "
                        f"SL=<code>{sl_s}</code> uPnL=<b>${upnl:+.2f}</b>"
                    )
        return "\n".join(lines)

    def format_primary_analytics_text(self) -> str:
        slot = self._primary_slot()
        if slot is None:
            return "⚠️ Активные слоты не найдены."
        slot.analytics.update_open_positions(
            slot.broker.get_all_open_positions(),
            getattr(slot.broker, "last_prices", {}),
            slot.broker.get_equity_usd(),
        )
        st = slot.analytics.state
        open_cnt = int(st["open_longs"]) + int(st["open_shorts"])
        hold_min = st["hold_min_sec"] if st["hold_min_sec"] is not None else 0.0
        feeds_str = ", ".join(
            f"{k}:{v['trades']}({v['net_pnl_usd']:+.1f}$)"
            for k, v in (st.get("per_feed") or {}).items()
        ) or "—"
        start_bal = float(st["start_balance_usd"])
        peak_eq = max(float(st["peak_equity_usd"]), float(st["current_equity_usd"]), start_bal)
        peak_roi = ((peak_eq - start_bal) / max(1e-9, start_bal)) * 100.0
        peak_realized = max(float(st.get("peak_realized_equity_usd", start_bal)), start_bal)
        peak_ts = st.get("peak_equity_ts_ms")
        peak_time_s = ""
        if peak_ts:
            pt_dt = datetime.fromtimestamp(float(peak_ts) / 1000.0, tz=timezone.utc)
            peak_time_s = f" @ {pt_dt.strftime('%m-%d %H:%M')} UTC"
        return (
            f"📊 <b>Аналитика стратегии #1</b> (<code>{st['mode']}</code>)\n"
            f"ID: <code>{st['strategy_id']}</code> | Паспорт: <code>{slot.passport.passport_tier}</code>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Старт: <code>${start_bal:,.2f}</code> → Equity: <b>${st['current_equity_usd']:,.2f}</b>\n"
            f"Net PnL: <b>${st['net_pnl_usd']:+,.2f}</b> (<b>{st['roi_pct']:+.2f}%</b>) "
            f"[Real: <code>${st['realized_pnl_usd']:+.2f}</code> | Float: <code>${st['unrealized_pnl_usd']:+.2f}</code>]\n"
            f"🏆 ATH | PeakEq: <code>${peak_eq:,.2f}</code> (<code>{peak_roi:+.2f}%</code>{peak_time_s})\n"
            f"🔒 Пик по закрытым: <code>${peak_realized:,.2f}</code> | Дно (MinEq): <code>${st['min_equity_usd']:,.2f}</code>\n"
            f"MaxDD: <code>{st['max_drawdown_pct']:.2f}%</code> (<code>${st['max_drawdown_usd']:,.2f}</code>)\n"
            f"Сделок: <b>{st['trades_total']}</b> | WR: <b>{st['winrate_pct']:.1f}%</b> | PF: <b>{st['profit_factor']:.2f}</b>\n"
            f"Комиссии: <code>-${abs(st['total_fees_usd']):,.2f}</code>\n"
            f"Удержание (сек): min <code>{hold_min}</code> / avg <code>{st['hold_avg_sec']}</code> / max <code>{st['hold_max_sec']}</code>\n"
            f"Ср. сделка: <code>${st['avg_trade_pnl_usd']:+.2f}</code> (<code>{st['avg_trade_roi_pct']:+.2f}%</code>)\n"
            f"Лучшая: <code>${st['best_trade_usd']:+.2f}</code> | Худшая: <code>${st['worst_trade_usd']:+.2f}</code>\n"
            f"Открыто сейчас: <b>{open_cnt}</b> (<code>{st['open_longs']}L / {st['open_shorts']}S</code>)\n"
            f"По фидам: <code>{feeds_str}</code>"
        )

    async def on_start_trading(self, message: Message) -> None:
        changed = self.runtime.start_trading(persist_app_cfg=True)
        txt = (
            "✅ <b>Торговля запущена!</b>\nСтатус: <b>▶️ Running</b> (<code>auto_start=true</code> сохранён)."
            if changed
            else "ℹ️ Торговля уже запущена (<b>▶️ Running</b>)."
        )
        await message.answer(txt, reply_markup=get_main_keyboard(), parse_mode="HTML")

    async def on_stop_trading(self, message: Message) -> None:
        changed = self.runtime.stop_trading(persist_app_cfg=True)
        txt = (
            "⏸️ <b>Торговля поставлена на паузу</b> (<code>auto_start=false</code> сохранён).\n"
            "Новые входы заблокированы. Открытые позиции и виртуальные триггеры SL/Trailing продолжают контролироваться."
            if changed
            else "ℹ️ Торговля уже на паузе (<b>⏸️ Paused</b>)."
        )
        await message.answer(txt, reply_markup=get_main_keyboard(), parse_mode="HTML")

    async def on_status(self, message: Message) -> None:
        await message.answer(self.format_status_text(), reply_markup=get_main_keyboard(), parse_mode="HTML")

    async def on_analytics(self, message: Message) -> None:
        await message.answer(
            self.format_primary_analytics_text(),
            reply_markup=get_analytics_inline_keyboard(),
            parse_mode="HTML",
        )

    async def cb_analytics_chart(self, callback: CallbackQuery) -> None:
        await callback.answer("Строю график эквити...")
        slot = self._primary_slot()
        if slot is None or callback.message is None:
            return
        if not MATPLOTLIB_AVAILABLE:
            await callback.message.answer("⚠️ Модуль <code>matplotlib</code> не установлен — график эквити недоступен.", parse_mode="HTML")
            return
        slot.analytics.update_open_positions(
            slot.broker.get_all_open_positions(),
            getattr(slot.broker, "last_prices", {}),
            slot.broker.get_equity_usd(),
        )
        slot.analytics.flush()
        wait_msg = await callback.message.answer("⏳ <i>Генерация графика эквити...</i>", parse_mode="HTML")
        try:
            plot_path = await asyncio.to_thread(generate_equity_curve, slot.analytics)
        except Exception as exc:
            self.logger.error(f"[TG] Ошибка генерации графика эквити: {exc}")
            plot_path = None
        finally:
            with contextlib.suppress(Exception):
                await wait_msg.delete()

        if plot_path is None or not plot_path.exists():
            await callback.message.answer("⚠️ Не удалось построить график эквити.")
            return

        st = slot.analytics.state
        start_bal = float(st["start_balance_usd"])
        peak_eq = max(float(st["peak_equity_usd"]), float(st["current_equity_usd"]), start_bal)
        peak_roi = ((peak_eq - start_bal) / max(1e-9, start_bal)) * 100.0
        caption = (
            f"📈 <b>График эквити</b> [<code>{st['mode']}</code> | <code>{slot.slot_id}</code>]\n"
            f"Equity: <b>${st['current_equity_usd']:,.2f}</b> (Net: <b>${st['net_pnl_usd']:+,.2f}</b> / <code>{st['roi_pct']:+.2f}%</code>)\n"
            f"🏆 ATH: <code>${peak_eq:,.2f}</code> (<code>{peak_roi:+.2f}%</code>) | "
            f"MinEq: <code>${st['min_equity_usd']:,.2f}</code> | MaxDD: <code>{st['max_drawdown_pct']:.2f}%</code>"
        )
        await callback.message.answer_photo(
            FSInputFile(str(plot_path), filename=plot_path.name),
            caption=caption,
            parse_mode="HTML",
        )

    async def cb_analytics_refresh(self, callback: CallbackQuery) -> None:
        await callback.answer("Обновлено")
        if callback.message is not None:
            try:
                await callback.message.edit_text(
                    self.format_primary_analytics_text(),
                    reply_markup=get_analytics_inline_keyboard(),
                    parse_mode="HTML",
                )
            except Exception:
                pass

    async def cb_analytics_csv(self, callback: CallbackQuery) -> None:
        await callback.answer()
        slot = self._primary_slot()
        if slot is None or callback.message is None:
            return
        slot.analytics.flush()
        csv_path = slot.analytics.ledger_path
        if not csv_path.exists():
            await callback.message.answer("⚠️ Файл сделок ещё пуст.")
            return
        await callback.message.answer_document(
            FSInputFile(str(csv_path), filename=csv_path.name),
            caption=f"📝 <b>Trades Ledger (.csv)</b>: <code>{slot.slot_id}</code>",
            parse_mode="HTML",
        )

    async def cb_analytics_txt(self, callback: CallbackQuery) -> None:
        await callback.answer()
        slot = self._primary_slot()
        if slot is None or callback.message is None:
            return
        slot.analytics.flush()
        txt_path = slot.analytics.report_path
        if not txt_path.exists():
            await callback.message.answer("⚠️ Сводка ещё не создана.")
            return
        await callback.message.answer_document(
            FSInputFile(str(txt_path), filename=txt_path.name),
            caption=f"📄 <b>Summary Report (.txt)</b>: <code>{slot.slot_id}</code>",
            parse_mode="HTML",
        )

    async def on_logs(self, message: Message) -> None:
        await message.answer("📜 <b>Выгрузка логов и Runtime Backup:</b>", reply_markup=get_logs_inline_keyboard(), parse_mode="HTML")

    async def cb_logs_tail(self, callback: CallbackQuery) -> None:
        await callback.answer("Готовлю срез...")
        await self.log_service.send_part_tail(callback, max_lines=1000)

    async def cb_logs_zip(self, callback: CallbackQuery) -> None:
        await callback.answer("Упаковываю...")
        await self.log_service.send_current_zip(callback)

    async def cb_logs_all(self, callback: CallbackQuery) -> None:
        await callback.answer("Собираю архив...")
        await self.log_service.send_all_archives(callback)

    async def cb_logs_backup(self, callback: CallbackQuery) -> None:
        await callback.answer("Создаю бэкап...")
        await self.log_service.send_runtime_backup(callback)
