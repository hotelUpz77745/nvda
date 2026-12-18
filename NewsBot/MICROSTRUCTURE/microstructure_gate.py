# Path: NewsBot/MICROSTRUCTURE/microstructure_gate.py
# Role: 6-слойные кулдауны (Pre-LLM + Gate), Анти-FOMO (3с/60с/ATR/15m), корреляционный залп и опциональный стакан

from __future__ import annotations

import datetime
import time
from collections import deque
from typing import Callable, Deque, Dict, Optional, Sequence, Tuple

from NewsBot.CORE.config_loader import MicrostructureGateConfig
from NewsBot.CORE.models import ExitReasonType, GateDecision, NewsEvent, SideType
from NewsBot.MICROSTRUCTURE.atr_calculator import AtrStopCalculator
from NewsBot.MICROSTRUCTURE.market_state import RollingMarketState


class MicrostructureGate:
    """
    Обязательный предохранитель перед LLM и перед входом по новости (< 0.2 мс):
    1. Event Freshness: 30с для breaking-фидов / 90с для официальных SEC 8-K (проверяется ДО LLM и в Gate);
    2. Pre-LLM Щиты (экономия токенов Groq):
       - Щит открытой позиции (in_position_llm_cooldown_sec = 5 мин);
       - Щит быстрого закрытия (post_entry_hard_cooldown_sec = 5 мин от entry_ts);
       - Эхо-щит шумных NEUTRAL-тем по (symbol, trigger_term) (neutral_trigger_echo_cooldown_sec = 5 мин);
    3. Пост-входные и кросс-фидовые кулдауны:
       - symbol_cooldown_sec, same_direction_story_cooldown_sec (30 мин),
       - no_follow_cooldown_sec (60 мин), stop_loss_cooldown_sec (30 мин), rss_story_cooldown_sec (24ч);
    4. Correlation Burst Guard + Quote Freshness + Стакан + 4-слойный Анти-FOMO (3с, 60с, 2*ATR, 15m 4*ATR).
    """

    def __init__(
        self,
        cfg: MicrostructureGateConfig,
        market_state: RollingMarketState,
        stop_calc: Optional[AtrStopCalculator] = None,
        now_ms_fn: Callable[[], int] = lambda: int(time.time() * 1000),
    ):
        self.cfg = cfg
        self.market_state = market_state
        self.stop_calc = stop_calc
        self._now_ms_fn = now_ms_fn
        self._last_entry_ms: Dict[str, int] = {}
        self._recent_entries: Deque[Tuple[int, str, SideType]] = deque()
        self._story_seen_ms: Dict[Tuple[str, SideType], int] = {}
        self._same_dir_entry_ms: Dict[Tuple[str, SideType], int] = {}
        self._no_follow_ms: Dict[Tuple[str, SideType], int] = {}
        self._stop_loss_ms: Dict[Tuple[str, SideType], int] = {}
        self._neutral_term_ms: Dict[Tuple[str, str], int] = {}
        self._rss_sources = frozenset(s.strip().lower() for s in cfg.rss_story_sources if s.strip())
        self._equity_symbols = frozenset(s.strip().upper() for s in cfg.equity_symbols if s.strip())

    @staticmethod
    def is_sec_8k(event: NewsEvent) -> bool:
        return event.source.strip().lower() == "sec_edgar" or event.sec_form_type == "8-K"

    def _is_rss_story_source(self, source: str) -> bool:
        if not self._rss_sources:
            return False
        low = source.strip().lower()
        return low in self._rss_sources or ("rss" in self._rss_sources and "rss" in low)

    def _mark_story_seen(self, symbol: str, side: SideType, ts_ms: int) -> None:
        self._story_seen_ms[(symbol.upper().strip(), side)] = int(ts_ms)

    def record_entry(
        self,
        symbol: str,
        now_ms: Optional[int] = None,
        side: Optional[SideType] = None,
    ) -> None:
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        sym = symbol.upper().strip()
        self._last_entry_ms[sym] = ts
        if side is not None:
            self._recent_entries.append((ts, sym, side))
            self._prune_burst(ts)
            self._mark_story_seen(sym, side, ts)
            self._same_dir_entry_ms[(sym, side)] = ts

    def record_exit(
        self,
        symbol: str,
        side: SideType,
        exit_reason: ExitReasonType,
        now_ms: Optional[int] = None,
    ) -> None:
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        sym = symbol.upper().strip()
        if exit_reason == "NO_FOLLOW_THROUGH":
            self._no_follow_ms[(sym, side)] = ts
        elif exit_reason == "STOP_LOSS":
            self._stop_loss_ms[(sym, side)] = ts

    def record_neutral_verdict(
        self,
        symbol: str,
        matched_terms: Sequence[str],
        now_ms: Optional[int] = None,
    ) -> None:
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        sym = symbol.upper().strip()
        for term in matched_terms:
            norm = str(term).strip().lower()
            if norm:
                self._neutral_term_ms[(sym, norm)] = ts

    def _prune_burst(self, now_ms: int) -> None:
        win_ms = int(self.cfg.same_direction_burst_window_sec * 1000.0)
        cutoff = now_ms - win_ms
        while self._recent_entries and self._recent_entries[0][0] < cutoff:
            self._recent_entries.popleft()

    def check_event_freshness(
        self,
        event: NewsEvent,
        now_ms: Optional[int] = None,
    ) -> Tuple[bool, str, int]:
        """Проверка свежести события ДО LLM (30с для breaking-фидов / 90с для SEC Form 8-K)."""
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        age_ms = max(0, ts - int(event.source_ts_ms))
        limit_ms = self.cfg.sec_edgar_max_event_age_ms if self.is_sec_8k(event) else self.cfg.max_event_age_ms
        if age_ms > limit_ms:
            return False, f"STALE_EVENT({age_ms}ms>{limit_ms}ms)", age_ms
        return True, "OK", age_ms

    def check_pre_llm_cooldowns(
        self,
        symbol: str,
        event: NewsEvent,
        matched_terms: Sequence[str],
        in_position: bool,
        entry_ts_ms: Optional[int],
        now_ms: Optional[int] = None,
        has_hard_rule: bool = False,
    ) -> Tuple[bool, str, str]:
        """
        Мгновенный (< 0.05 мс, 0 токенов) Pre-LLM щит экономии токенов и защиты от хвоста дублей:
        Возвращает (allowed, stage_tag, reason).
        """
        if self.is_sec_8k(event):
            return True, "", "SEC_8K_BYPASS"

        sym = symbol.upper().strip()
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()

        # 1. Щит открытой позиции: первые in_position_llm_cooldown_sec (5 мин) отбрасываем все дубли ДО LLM
        if in_position and self.cfg.in_position_llm_cooldown_sec > 0.0:
            ref_ts = entry_ts_ms if entry_ts_ms is not None else self._last_entry_ms.get(sym)
            if ref_ts is not None:
                cd_ms = int(self.cfg.in_position_llm_cooldown_sec * 1000.0)
                if (ts - ref_ts) < cd_ms:
                    rem = (cd_ms - (ts - ref_ts)) / 1000.0
                    return False, "IN_POS_CD", f"IN_POSITION_LLM_COOLDOWN({rem:.1f}s_left)"

        # 2. Щит «быстрого закрытия»: даже если поза закрылась через 45-90с, хвост дублей режется ДО LLM
        if not in_position and self.cfg.post_entry_hard_cooldown_sec > 0.0:
            last_entry = self._last_entry_ms.get(sym)
            if last_entry is not None:
                hard_ms = int(self.cfg.post_entry_hard_cooldown_sec * 1000.0)
                if (ts - last_entry) < hard_ms:
                    rem = (hard_ms - (ts - last_entry)) / 1000.0
                    return False, "POST_ENTRY_CD", f"POST_ENTRY_HARD_COOLDOWN({rem:.1f}s_left)"

        # 3. Эхо-щит шумных NEUTRAL-тем (90с): те же (symbol, trigger_term) режутся ДО LLM;
        # новый триггер ИЛИ явная hard_rule фраза обходят эхо-щит!
        if (
            not in_position
            and not has_hard_rule
            and self.cfg.neutral_trigger_echo_cooldown_sec is not None
            and matched_terms
        ):
            echo_ms = int(self.cfg.neutral_trigger_echo_cooldown_sec * 1000.0)
            norm_terms = [str(t).strip().lower() for t in matched_terms if str(t).strip()]
            if norm_terms:
                min_rem_sec: Optional[float] = None
                all_on_cd = True
                for t in norm_terms:
                    prev_ts = self._neutral_term_ms.get((sym, t))
                    if prev_ts is None or (ts - prev_ts) >= echo_ms:
                        all_on_cd = False
                        break
                    rem_s = (echo_ms - (ts - prev_ts)) / 1000.0
                    min_rem_sec = rem_s if min_rem_sec is None else min(min_rem_sec, rem_s)
                if all_on_cd and min_rem_sec is not None:
                    return False, "NEUTRAL_ECHO", f"NEUTRAL_TRIGGER_ECHO({norm_terms[0]},{min_rem_sec:.1f}s_left)"

        return True, "", "OK"

    def check_equity_offhours(
        self,
        symbol: str,
        event: NewsEvent,
        impact_score: int,
        now_ms: Optional[int] = None,
    ) -> Tuple[bool, str]:
        """Ночной фильтр для акционных перпов (22:00-09:00 UTC): требует SEC 8-K или impact >= 9."""
        if not self.cfg.equity_offhours_filter_enabled or self.is_sec_8k(event):
            return True, "OK"
        sym = symbol.upper().strip()
        if sym not in self._equity_symbols:
            return True, "OK"
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        hour = datetime.datetime.fromtimestamp(ts / 1000.0, tz=datetime.timezone.utc).hour
        s_h = int(self.cfg.equity_offhours_start_utc)
        e_h = int(self.cfg.equity_offhours_end_utc)
        in_window = (hour >= s_h or hour < e_h) if s_h > e_h else (s_h <= hour < e_h)
        if in_window and int(impact_score) < int(self.cfg.equity_offhours_min_impact_score):
            return False, f"EQUITY_OFFHOURS({hour:02d}UTC,imp={impact_score}<{self.cfg.equity_offhours_min_impact_score})"
        return True, "OK"

    def evaluate(
        self,
        symbol: str,
        side: SideType,
        event: NewsEvent,
        now_ms: Optional[int] = None,
        check_event_age: bool = True,
        is_opposite_flip: bool = False,
    ) -> GateDecision:
        sym = symbol.upper().strip()
        ts = int(now_ms) if now_ms is not None else self._now_ms_fn()
        sec_8k = self.is_sec_8k(event)
        fresh_ok, fresh_reason, event_age_ms = self.check_event_freshness(event, now_ms=ts)

        # 1. Свежесть новости
        if check_event_age and not fresh_ok:
            return GateDecision(False, fresh_reason, ts, None, None, None, event_age_ms, None)

        # 2. Пост-входной кулдаун по символу (не блокирует HEDGE-переворот и SEC 8-K)
        if not is_opposite_flip and not sec_8k:
            last_ms = self._last_entry_ms.get(sym)
            cooldown_ms = int(self.cfg.symbol_cooldown_sec * 1000.0)
            if last_ms is not None and (ts - last_ms) < cooldown_ms:
                rem_sec = (cooldown_ms - (ts - last_ms)) / 1000.0
                return GateDecision(
                    False, f"COOLDOWN_ACTIVE({rem_sec:.1f}s_left)",
                    ts, None, None, None, event_age_ms, None,
                )

        # 2а. Направленные кросс-фидовые кулдауны по паре (symbol, side) (обходятся только официальным SEC 8-K)
        if not sec_8k:
            if self.cfg.no_follow_cooldown_sec is not None:
                nf_ms = int(self.cfg.no_follow_cooldown_sec * 1000.0)
                prev_nf = self._no_follow_ms.get((sym, side))
                if prev_nf is not None and (ts - prev_nf) < nf_ms:
                    rem_m = (nf_ms - (ts - prev_nf)) / 60_000.0
                    return GateDecision(
                        False, f"NO_FOLLOW_COOLDOWN({rem_m:.1f}m_left)",
                        ts, None, None, None, event_age_ms, None,
                    )

            if self.cfg.stop_loss_cooldown_sec is not None:
                sl_ms = int(self.cfg.stop_loss_cooldown_sec * 1000.0)
                prev_sl = self._stop_loss_ms.get((sym, side))
                if prev_sl is not None and (ts - prev_sl) < sl_ms:
                    rem_m = (sl_ms - (ts - prev_sl)) / 60_000.0
                    return GateDecision(
                        False, f"STOP_LOSS_COOLDOWN({rem_m:.1f}m_left)",
                        ts, None, None, None, event_age_ms, None,
                    )

            if self.cfg.same_direction_story_cooldown_sec is not None:
                sd_ms = int(self.cfg.same_direction_story_cooldown_sec * 1000.0)
                prev_sd = self._same_dir_entry_ms.get((sym, side))
                if prev_sd is not None and (ts - prev_sd) < sd_ms:
                    rem_m = (sd_ms - (ts - prev_sd)) / 60_000.0
                    return GateDecision(
                        False, f"SAME_DIR_STORY_COOLDOWN({rem_m:.1f}m_left)",
                        ts, None, None, None, event_age_ms, None,
                    )

        # 2б. Длинный Story-Cooldown (24ч) для RSS-перепечаток по паре (тикер, направление)
        is_rss_src = self._is_rss_story_source(event.source)
        if is_rss_src and self.cfg.rss_story_cooldown_sec is not None:
            story_cd_ms = int(self.cfg.rss_story_cooldown_sec * 1000.0)
            prev_story_ms = self._story_seen_ms.get((sym, side))
            if prev_story_ms is not None and (ts - prev_story_ms) < story_cd_ms:
                rem_h = (story_cd_ms - (ts - prev_story_ms)) / 3_600_000.0
                return GateDecision(
                    False, f"RSS_STORY_COOLDOWN({rem_h:.1f}h_left)",
                    ts, None, None, None, event_age_ms, None,
                )

        # 3. Защита от корреляционного залпа (максимум N однонаправленных входов за burst-окно)
        if self.cfg.max_same_direction_burst_entries is not None and not is_opposite_flip:
            self._prune_burst(ts)
            same_dir = sum(1 for _t, _s, s_side in self._recent_entries if s_side == side)
            if same_dir >= self.cfg.max_same_direction_burst_entries:
                return GateDecision(
                    False,
                    f"CORR_BURST_LIMIT({same_dir}>={self.cfg.max_same_direction_burst_entries}_{side})",
                    ts, None, None, None, event_age_ms, None,
                )

        # 4. Свежесть рыночной цены (@bookTicker либо @aggTrade)
        latest = self.market_state.get_latest_price_and_ts(sym)
        if latest is None:
            return GateDecision(False, "NO_MARKET_PRICE", ts, None, None, None, event_age_ms, None)
        cur_px, quote_ts_ms = latest
        quote_age_ms = max(0, ts - int(quote_ts_ms))
        if quote_age_ms > self.cfg.max_quote_age_ms:
            return GateDecision(
                False, f"STALE_QUOTE({quote_age_ms}ms>{self.cfg.max_quote_age_ms}ms)",
                ts, None, None, None, event_age_ms, None,
            )

        book = self.market_state.get_book(sym)
        spread = book.spread_ratio if book is not None else None
        top_notional = (
            ((book.ask_price * book.ask_qty) if side == "LONG" else (book.bid_price * book.bid_qty))
            if book is not None
            else None
        )
        short_delta = self.market_state.get_price_delta_ratio(sym, self.cfg.chase_window_sec, ts)
        macro_delta = self.market_state.get_price_delta_ratio(sym, self.cfg.macro_chase_window_sec, ts)

        # 5. Опциональные проверки стакана
        if self.cfg.orderbook_guards_enabled:
            if book is None or spread is None or top_notional is None:
                return GateDecision(False, "NO_BOOK_TICKER", ts, None, short_delta, macro_delta, event_age_ms, None)
            if spread > self.cfg.max_spread_ratio:
                return GateDecision(
                    False, f"WIDE_SPREAD({spread:.5f}>{self.cfg.max_spread_ratio:.5f})",
                    ts, spread, short_delta, macro_delta, event_age_ms, top_notional,
                )
            if self.cfg.min_top_book_notional_usd is not None and top_notional < self.cfg.min_top_book_notional_usd:
                return GateDecision(
                    False, f"THIN_TOP_BOOK(${top_notional:.1f}<${self.cfg.min_top_book_notional_usd:.1f})",
                    ts, spread, short_delta, macro_delta, event_age_ms, top_notional,
                )

        # 6. Анти-FOMO (короткое и макро окна в долях)
        signed_short = (short_delta if side == "LONG" else -short_delta) if short_delta is not None else 0.0
        if signed_short > self.cfg.max_chase_move_ratio:
            if is_rss_src:
                self._mark_story_seen(sym, side, ts)
            return GateDecision(
                False, f"ANTI_CHASE_SHORT_WIN({signed_short:.4f}>{self.cfg.max_chase_move_ratio:.4f})",
                ts, spread, short_delta, macro_delta, event_age_ms, top_notional,
            )

        signed_macro = (macro_delta if side == "LONG" else -macro_delta) if macro_delta is not None else 0.0
        if signed_macro > self.cfg.max_macro_chase_move_ratio:
            if is_rss_src:
                self._mark_story_seen(sym, side, ts)
            return GateDecision(
                False, f"ANTI_CHASE_MACRO_WIN({signed_macro:.4f}>{self.cfg.max_macro_chase_move_ratio:.4f})",
                ts, spread, short_delta, macro_delta, event_age_ms, top_notional,
            )

        # 7. ATR-нормированный Анти-FOMO (60с) + 15m Pre-News Insider Анти-FOMO
        if self.stop_calc is not None and cur_px > 0.0:
            atr_val = self.stop_calc.get_atr(sym)
            if atr_val is not None and atr_val > 0.0:
                if self.cfg.max_chase_atr_multiplier is not None and macro_delta is not None:
                    move_abs = signed_macro * cur_px
                    atr_limit = self.cfg.max_chase_atr_multiplier * atr_val
                    if move_abs > atr_limit:
                        if is_rss_src:
                            self._mark_story_seen(sym, side, ts)
                        return GateDecision(
                            False,
                            f"ANTI_CHASE_ATR({move_abs:.4g}>{self.cfg.max_chase_atr_multiplier}xATR={atr_limit:.4g})",
                            ts, spread, short_delta, macro_delta, event_age_ms, top_notional,
                        )

                if self.cfg.max_15m_chase_atr_multiplier is not None:
                    open_15m = self.stop_calc.get_bar_open(sym)
                    if open_15m is not None and open_15m > 0.0:
                        move_15m = (cur_px - open_15m) if side == "LONG" else (open_15m - cur_px)
                        limit_15m = self.cfg.max_15m_chase_atr_multiplier * atr_val
                        if move_15m > limit_15m:
                            if is_rss_src:
                                self._mark_story_seen(sym, side, ts)
                            return GateDecision(
                                False,
                                f"ANTI_CHASE_15M_INSIDER({move_15m:.4g}>{self.cfg.max_15m_chase_atr_multiplier}xATR={limit_15m:.4g})",
                                ts, spread, short_delta, macro_delta, event_age_ms, top_notional,
                            )

        return GateDecision(True, "PASS", ts, spread, short_delta, macro_delta, event_age_ms, top_notional)
