# Path: NewsBot/ANALYTICS/backtest_tapes.py
# Role: Наборы реальных breaking-событий и стресс-ловушек (двойные отрицания, смешанные отчёты, инсайд-хаи) для aggTrades бэктеста

from __future__ import annotations

import datetime
from typing import List, Optional, Tuple

from NewsBot.CORE.models import NewsEvent


def _iso_to_ms(iso_utc: str) -> int:
    return int(datetime.datetime.fromisoformat(iso_utc.replace("Z", "+00:00")).timestamp() * 1000)


def _pack(
    rows: List[Tuple[str, str, str, str, str, str, Optional[str], Tuple[str, ...], Tuple[str, ...]]]
) -> List[NewsEvent]:
    out: List[NewsEvent] = []
    for eid, src, auth, ts_iso, title, body, form, items, syms in rows:
        t_ms = _iso_to_ms(ts_iso)
        out.append(
            NewsEvent(
                event_id=eid,
                source=src,
                author=auth,
                title=title,
                body=body,
                url=None,
                source_ts_ms=t_ms,
                recv_ts_ms=t_ms + 50,
                sec_form_type=form,
                sec_items=items,
                raw_symbols=syms,
            )
        )
    return out


def build_breaking_tape_events() -> List[NewsEvent]:
    """
    Реальные breaking-моменты и официальные SEC EDGAR Form 8-K (с точностью до секунды)
    за ноябрь 2026 по 5 новостным тикерам (NVDA, TRUMP, MSTR, DOGE, TSLA — без BTC).
    """
    return _pack(
        [
            (
                "brk_nvda_exit_1", "tree_news_ws", "BreakingWire", "2026-11-11T21:55:00Z",
                "BREAKING: NVIDIA CEO Jensen Huang resigns immediately amid board dispute",
                "NVIDIA CEO Jensen Huang steps down effective immediately; CFO Colette Kress named interim CEO.",
                None, (), ("NVDAUSDT",),
            ),
            (
                "brk_nvda_exit_2", "synoptic_ws", "WSJ", "2026-11-11T22:28:00Z",
                "BREAKING: Nvidia confirms Jensen Huang ousted as CEO in emergency board vote",
                "Official board statement confirms Nvidia CEO Jensen Huang ousted; guidance cut risk.",
                None, (), ("NVDAUSDT",),
            ),
            (
                "brk_nvda_8k_exit", "sec_edgar", "SEC EDGAR", "2026-11-12T13:52:41Z",
                "SEC Form 8-K: NVIDIA Corp Item 5.02 Departure of CEO Jensen Huang",
                "NVIDIA Corp filed official Form 8-K Item 5.02 confirming CEO Jensen Huang resigned.",
                "8-K", ("5.02", "9.01"), ("NVDAUSDT",),
            ),
            (
                "brk_trump_tariff_dump", "truth_social", "realDonaldTrump", "2026-11-20T15:00:00Z",
                "BREAKING: President Trump imposes tariffs on China and EU trading partners",
                "White House announces new tariff hike; risk assets and TRUMP token react sharply.",
                None, (), ("TRUMPUSDT",),
            ),
            (
                "brk_mstr_tariff_dump", "synoptic_ws", "Reuters", "2026-11-20T15:00:30Z",
                "BREAKING: MicroStrategy faces sharp selloff deepens amid Trump tariff threat",
                "Strategy Inc (MSTR) bitcoin treasury proxy drops on tariff shock.",
                None, (), ("MSTRUSDT",),
            ),
            (
                "brk_nvda_return_1", "tree_news_ws", "BreakingWire", "2026-11-23T13:55:00Z",
                "BREAKING: NVIDIA board reinstates Jensen Huang as CEO effective immediately",
                "Nvidia board reverses decision and reinstates Jensen Huang as CEO.",
                None, (), ("NVDAUSDT",),
            ),
            (
                "brk_trump_reversal_rally", "truth_social", "realDonaldTrump", "2026-11-23T13:55:00Z",
                "BREAKING: President Trump pauses tariffs and backs crypto strategic reserve exemption",
                "White House signals tariff pause and strategic reserve support.",
                None, (), ("TRUMPUSDT",),
            ),
            (
                "brk_mstr_rally", "tree_news_ws", "Bloomberg", "2026-11-23T13:55:10Z",
                "BREAKING: MicroStrategy Strategy Inc announces acquired bitcoin strategic reserve expansion",
                "Michael Saylor confirms Strategy Inc purchases bitcoin alongside market reversal.",
                None, (), ("MSTRUSDT",),
            ),
            (
                "brk_doge_rally", "tree_news_ws", "XWire", "2026-11-23T13:55:15Z",
                "BREAKING: Elon Musk signals Dogecoin X Payments partnership exemption approved",
                "Dogecoin spikes on X Payments and macro risk-on reversal.",
                None, (), ("DOGEUSDT",),
            ),
            (
                "brk_nvda_8k_return", "sec_edgar", "SEC EDGAR", "2026-11-23T13:57:54Z",
                "SEC Form 8-K: NVIDIA Corp Item 5.02 Reinstatement of CEO Jensen Huang",
                "NVIDIA Corp filed official Form 8-K Item 5.02: board reinstates Jensen Huang as CEO.",
                "8-K", ("5.02", "9.01"), ("NVDAUSDT",),
            ),
            (
                "brk_nvda_return_cnbc", "google_news_rss", "CNBC", "2026-11-23T13:59:23Z",
                "Jensen Huang reinstated as Nvidia CEO. Stock skyrockets 31% - CNBC",
                "Nvidia board reinstates Jensen Huang as CEO.",
                None, (), ("NVDAUSDT",),
            ),
            (
                "brk_tsla_rally", "synoptic_ws", "Reuters", "2026-11-23T14:00:00Z",
                "BREAKING: Tesla Elon Musk raises guidance on Cybercab robotaxi record deliveries",
                "Tesla beats estimates and raises guidance for December Cybercab deliveries.",
                None, (), ("TSLAUSDT",),
            ),
            (
                "brk_nvda_return_pol", "google_news_rss", "Politico", "2026-11-23T14:56:00Z",
                "Nvidia board reinstates Huang as CEO - Politico",
                "Nvidia board reinstates Jensen Huang as CEO.",
                None, (), ("NVDAUSDT",),
            ),
        ]
    )


def build_stress_tape_events() -> List[NewsEvent]:
    """
    Стресс-лента: реальные breaking-события + грязные ловушки (двойные отрицания,
    перепечатки-рекапы, поздний инсайд-хай и смешанный отчёт) для проверки всех 6 защит.
    """
    base = build_breaking_tape_events()
    traps = _pack(
        [
            # Ловушка 1: Двойное отрицание ("does not intend to reinstate") -> должен выдать SHORT (не LONG!)
            (
                "trap_double_neg_nvda", "reuters_ws", "Reuters", "2026-11-11T22:29:00Z",
                "Nvidia board says it does not intend to reinstate Jensen Huang as CEO",
                "Board refuses to bring back Jensen Huang as CEO.",
                None, (), ("NVDAUSDT",),
            ),
            # Ловушка 2: Рекап-статья спустя 2 дня -> должна отсеяться фильтром рекапов
            (
                "trap_forbes_recap", "google_news_rss", "Forbes", "2026-11-25T14:19:00Z",
                "Jensen Huang Returns: Timeline Of The Scandal That Led To Resignation And Comeback - Forbes",
                "Full timeline and recap of the Nvidia CEO drama.",
                None, (), ("NVDAUSDT",),
            ),
            # Ловушка 3: Перепечатка от Axios с суффиксом издателя -> Level 1 дедупликатор
            (
                "trap_axios_dup", "google_news_rss", "Axios", "2026-11-23T14:57:00Z",
                "Nvidia board reinstates Huang as CEO - Axios",
                "Nvidia board reinstates Jensen Huang as CEO.",
                None, (), ("NVDAUSDT",),
            ),
            # Ловушка 4: Слух/пародия -> отсекается Tier-0/Tier-1
            (
                "trap_rumor_tsla", "x_unverified", "ParodyAccount", "2026-11-23T14:05:00Z",
                "Unconfirmed rumor: Tesla Elon Musk resigns immediately in parody hoax",
                "Fake report denies Cybercab deliveries.",
                None, (), ("TSLAUSDT",),
            ),
        ]
    )
    return base + traps
