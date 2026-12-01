# Path: NewsBot/TG/keyboards.py
# Role: Reply и Inline клавиатуры панели управления NewsBot / NewsPaper (из CLAVA)

from __future__ import annotations

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, KeyboardButton, ReplyKeyboardMarkup


def get_main_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [
                KeyboardButton(text="▶️ Start"),
                KeyboardButton(text="ℹ️ Status"),
                KeyboardButton(text="⏸️ Stop"),
            ],
            [
                KeyboardButton(text="📊 Analytics"),
                KeyboardButton(text="📜 Logs"),
            ],
        ],
        resize_keyboard=True,
    )


def get_analytics_inline_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="📈 График эквити", callback_data="nb_an_chart"),
            ],
            [
                InlineKeyboardButton(text="📝 Trades Ledger (.csv)", callback_data="nb_an_csv"),
                InlineKeyboardButton(text="📄 Summary (.txt)", callback_data="nb_an_txt"),
            ],
            [
                InlineKeyboardButton(text="🔄 Обновить", callback_data="nb_an_refresh"),
            ],
        ]
    )


def get_logs_inline_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📄 1. Срез лога (хвост 1000 строк)", callback_data="nb_logs_tail")],
            [InlineKeyboardButton(text="📦 2. Текущий лог в ZIP (all.log)", callback_data="nb_logs_zip")],
            [InlineKeyboardButton(text="📚 3. Полный архив всех ротаций (.zip)", callback_data="nb_logs_all")],
            [InlineKeyboardButton(text="💾 4. Runtime Backup (.json)", callback_data="nb_logs_backup")],
        ]
    )
