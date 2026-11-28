# Path: NewsBot/CORE/position_fsm.py
# Role: Потокобезопасный Position FSM (FLAT/PENDING_OPEN/IN_POSITION/PENDING_CLOSE/REVERSING) без дедлоков

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Callable, Dict, Literal, Optional, Set

from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.models import OpenPosition, SideType

FsmStage = Literal["FLAT", "PENDING_OPEN", "IN_POSITION", "PENDING_CLOSE", "REVERSING"]
FsmAction = Literal["OPEN", "REVERSE", "SKIP"]


@dataclass
class SymbolPositionFsmState:
    """Пер-символьное состояние автомата позиций с явными флагами идемпотентности (как в HRON_3)."""

    symbol: str
    stage: FsmStage = "FLAT"
    in_pending_position: bool = False
    in_position: bool = False
    active_side: Optional[SideType] = None
    pending_side: Optional[SideType] = None
    entry_ts_ms: Optional[int] = None
    pending_since_ms: Optional[int] = None
    pending_event_id: Optional[str] = None
    transition_seq: int = 0


@dataclass(frozen=True, slots=True)
class FsmAcquireDecision:
    """Атомарное решение автомата при поступлении подтверждённого торгового сигнала."""

    action: FsmAction
    reason: str
    prev_side: Optional[SideType] = None
    stage: FsmStage = "FLAT"


def _compact_title(title: Optional[str], limit: int = 120) -> str:
    if not title:
        return ""
    clean = " ".join(str(title).split())
    return clean[:limit]


class PositionFsmManager:
    """
    Конечный автомат позиций с железной дисциплиной нулевых дедлоков:
    - Пер-символьный asyncio.Lock захватывается ТОЛЬКО на < 5 мкс для атомарного переключения
      флагов in_pending_position / in_position в памяти — НИКАКОГО сетевого I/O под локом;
    - in_pending_position=True мгновенно блокирует любые конкурирующие дубли по монете;
    - in_position=True ставится строго после подтверждённого налива (fill);
    - при противоположной новости переходит в REVERSING для параллельного HEDGE close || open;
    - встроенный watchdog pending_timeout_sec защищает от вечного зависания флага.
    """

    def __init__(
        self,
        slot_id: str = "default",
        pending_timeout_sec: float = 15.0,
        now_ms_fn: Callable[[], int] = lambda: int(time.time() * 1000),
    ):
        self.slot_id = str(slot_id)
        self.pending_timeout_sec = max(1.0, float(pending_timeout_sec))
        self._now_ms_fn = now_ms_fn
        self.logger = UnifiedLogger(f"PositionFSM[{self.slot_id}]")
        self._states: Dict[str, SymbolPositionFsmState] = {}
        self._locks: Dict[str, asyncio.Lock] = {}

    def _get_state_mut(self, symbol: str) -> SymbolPositionFsmState:
        sym = symbol.upper().strip()
        st = self._states.get(sym)
        if st is None:
            st = SymbolPositionFsmState(symbol=sym)
            self._states[sym] = st
        return st

    def _get_lock(self, symbol: str) -> asyncio.Lock:
        sym = symbol.upper().strip()
        lock = self._locks.get(sym)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[sym] = lock
        return lock

    # --- Lock-free O(1) чтения для Pre-LLM щитов и 50ms game_loop ---

    def get_state(self, symbol: str) -> SymbolPositionFsmState:
        return self._get_state_mut(symbol)

    def is_pending(self, symbol: str) -> bool:
        st = self._states.get(symbol.upper().strip())
        return bool(st.in_pending_position) if st is not None else False

    def is_in_position(self, symbol: str) -> bool:
        st = self._states.get(symbol.upper().strip())
        return bool(st.in_position) if st is not None else False

    def get_active_side(self, symbol: str) -> Optional[SideType]:
        st = self._states.get(symbol.upper().strip())
        return st.active_side if (st is not None and st.in_position) else None

    def get_entry_ts_ms(self, symbol: str) -> Optional[int]:
        st = self._states.get(symbol.upper().strip())
        return st.entry_ts_ms if (st is not None and st.in_position) else None

    def get_pending_symbols(self) -> Set[str]:
        return {sym for sym, st in self._states.items() if st.in_pending_position}

    def occupied_slots_count(self) -> int:
        """Атомарный подсчёт занятых слотов: открытые + находящиеся в полёте (защита от гонки max_open_positions)."""
        return sum(1 for st in self._states.values() if st.in_position or st.in_pending_position)

    def _recover_if_stale_pending(self, st: SymbolPositionFsmState, now_ms: int) -> None:
        if not st.in_pending_position or st.pending_since_ms is None:
            return
        age_sec = max(0.0, (now_ms - st.pending_since_ms) / 1000.0)
        if age_sec < self.pending_timeout_sec:
            return
        old_stage = st.stage
        st.in_pending_position = False
        st.pending_side = None
        st.pending_since_ms = None
        st.pending_event_id = None
        st.stage = "IN_POSITION" if st.in_position and st.active_side is not None else "FLAT"
        st.transition_seq += 1
        self.logger.error(
            f"[FSM_STALE_PENDING] sym={st.symbol} {old_stage} -> {st.stage} "
            f"(stuck={age_sec:.1f}s>={self.pending_timeout_sec:.1f}s) | in_pending=False in_pos={st.in_position}"
        )

    # --- Атомарные переходы под пер-символьным локом (< 5 мкс, БЕЗ I/O!) ---

    async def try_acquire_signal(
        self,
        symbol: str,
        signal_side: SideType,
        event_id: str,
        feed: str,
        title: Optional[str],
        max_open_positions: Optional[int],
        exit_on_opposite_news: bool,
        opposite_flip_min_hold_sec: float,
        is_sec_8k: bool = False,
        now_ms: Optional[int] = None,
    ) -> FsmAcquireDecision:
        sym = symbol.upper().strip()
        ts_ms = int(now_ms) if now_ms is not None else self._now_ms_fn()
        ev_short = str(event_id)[:14]
        t_short = _compact_title(title)

        async with self._get_lock(sym):
            st = self._get_state_mut(sym)
            self._recover_if_stale_pending(st, ts_ms)

            if st.in_pending_position:
                self.logger.info(
                    f"[FSM_SKIP] sym={sym} feed={feed} state={st.stage} in_pending=True in_pos={st.in_position} "
                    f"sig={signal_side} action=DROP reason=FSM_PENDING_LOCKED ev={ev_short} | title=\"{t_short}\""
                )
                return FsmAcquireDecision("SKIP", "FSM_PENDING_LOCKED", st.active_side, st.stage)

            if st.in_position and st.active_side is not None:
                if st.active_side == signal_side:
                    self.logger.info(
                        f"[FSM_SKIP] sym={sym} feed={feed} state=IN_POSITION({st.active_side}) in_pending=False "
                        f"in_pos=True sig={signal_side} action=DROP reason=FSM_SAME_SIDE_OPEN ev={ev_short} | title=\"{t_short}\""
                    )
                    return FsmAcquireDecision("SKIP", "FSM_SAME_SIDE_OPEN", st.active_side, st.stage)

                if not exit_on_opposite_news:
                    self.logger.info(
                        f"[FSM_SKIP] sym={sym} feed={feed} state=IN_POSITION({st.active_side}) sig={signal_side} "
                        f"action=DROP reason=FSM_OPPOSITE_DISABLED ev={ev_short} | title=\"{t_short}\""
                    )
                    return FsmAcquireDecision("SKIP", "FSM_OPPOSITE_DISABLED", st.active_side, st.stage)

                if not is_sec_8k and opposite_flip_min_hold_sec > 0.0 and st.entry_ts_ms is not None:
                    hold_sec = max(0.0, (ts_ms - st.entry_ts_ms) / 1000.0)
                    if hold_sec < opposite_flip_min_hold_sec:
                        rem = opposite_flip_min_hold_sec - hold_sec
                        reason = f"FSM_OPPOSITE_MIN_HOLD({rem:.1f}s_left)"
                        self.logger.info(
                            f"[FSM_SKIP] sym={sym} feed={feed} state=IN_POSITION({st.active_side}) sig={signal_side} "
                            f"action=DROP reason={reason} ev={ev_short} | title=\"{t_short}\""
                        )
                        return FsmAcquireDecision("SKIP", reason, st.active_side, st.stage)

                prev_side = st.active_side
                st.stage = "REVERSING"
                st.in_pending_position = True
                st.pending_side = signal_side
                st.pending_since_ms = ts_ms
                st.pending_event_id = event_id
                st.transition_seq += 1
                self.logger.info(
                    f"[FSM] sym={sym} feed={feed} IN_POSITION({prev_side}) -> REVERSING(close={prev_side}||open={signal_side}) "
                    f"| in_pending=True in_pos=True seq={st.transition_seq} ev={ev_short} | title=\"{t_short}\""
                )
                return FsmAcquireDecision("REVERSE", "OK", prev_side, "REVERSING")

            # FLAT -> проверяем атомарный лимит открытых + в полёте слотов
            occupied = self.occupied_slots_count()
            if max_open_positions is not None and occupied >= max_open_positions:
                reason = f"MAX_OPEN_POSITIONS({occupied}/{max_open_positions})"
                self.logger.info(
                    f"[FSM_SKIP] sym={sym} feed={feed} state=FLAT in_pending=False in_pos=False "
                    f"sig={signal_side} action=DROP reason={reason} ev={ev_short} | title=\"{t_short}\""
                )
                return FsmAcquireDecision("SKIP", reason, None, "FLAT")

            st.stage = "PENDING_OPEN"
            st.in_pending_position = True
            st.in_position = False
            st.active_side = None
            st.pending_side = signal_side
            st.pending_since_ms = ts_ms
            st.pending_event_id = event_id
            st.transition_seq += 1
            self.logger.info(
                f"[FSM] sym={sym} feed={feed} FLAT -> PENDING_OPEN({signal_side}) "
                f"| in_pending=True in_pos=False slots={occupied + 1}/{max_open_positions} seq={st.transition_seq} "
                f"ev={ev_short} | title=\"{t_short}\""
            )
            return FsmAcquireDecision("OPEN", "OK", None, "PENDING_OPEN")

    async def commit_open(
        self,
        symbol: str,
        signal_side: SideType,
        filled: bool,
        event_id: str,
        feed: str,
        title: Optional[str],
        ack_ms: float = 0.0,
        hot_ms: float = 0.0,
        now_ms: Optional[int] = None,
        reason: str = "",
    ) -> None:
        sym = symbol.upper().strip()
        ts_ms = int(now_ms) if now_ms is not None else self._now_ms_fn()
        ev_short = str(event_id)[:14]
        t_short = _compact_title(title)

        async with self._get_lock(sym):
            st = self._get_state_mut(sym)
            st.in_pending_position = False
            st.pending_side = None
            st.pending_since_ms = None
            st.pending_event_id = None
            st.transition_seq += 1
            if filled:
                st.stage = "IN_POSITION"
                st.in_position = True
                st.active_side = signal_side
                st.entry_ts_ms = ts_ms
                self.logger.info(
                    f"[FSM] sym={sym} feed={feed} PENDING_OPEN({signal_side}) -> IN_POSITION({signal_side}) "
                    f"| in_pending=False in_pos=True ack={ack_ms:.1f}ms hot={hot_ms:.1f}ms seq={st.transition_seq} "
                    f"ev={ev_short} | title=\"{t_short}\""
                )
            else:
                st.stage = "FLAT"
                st.in_position = False
                st.active_side = None
                st.entry_ts_ms = None
                self.logger.info(
                    f"[FSM] sym={sym} feed={feed} PENDING_OPEN({signal_side}) -> FLAT "
                    f"| in_pending=False in_pos=False reason={reason or 'ORDER_NOT_FILLED'} ack={ack_ms:.1f}ms "
                    f"seq={st.transition_seq} ev={ev_short} | title=\"{t_short}\""
                )

    async def commit_reverse(
        self,
        symbol: str,
        old_side: SideType,
        new_side: SideType,
        close_ok: bool,
        open_ok: bool,
        event_id: str,
        feed: str,
        title: Optional[str],
        flip_ms: float = 0.0,
        now_ms: Optional[int] = None,
        reason: str = "",
    ) -> None:
        sym = symbol.upper().strip()
        ts_ms = int(now_ms) if now_ms is not None else self._now_ms_fn()
        ev_short = str(event_id)[:14]
        t_short = _compact_title(title)

        async with self._get_lock(sym):
            st = self._get_state_mut(sym)
            st.in_pending_position = False
            st.pending_side = None
            st.pending_since_ms = None
            st.pending_event_id = None
            st.transition_seq += 1

            if open_ok:
                st.stage = "IN_POSITION"
                st.in_position = True
                st.active_side = new_side
                st.entry_ts_ms = ts_ms
                target_label = f"IN_POSITION({new_side})"
            elif close_ok:
                st.stage = "FLAT"
                st.in_position = False
                st.active_side = None
                st.entry_ts_ms = None
                target_label = "FLAT"
            else:
                st.stage = "IN_POSITION"
                st.in_position = True
                st.active_side = old_side
                target_label = f"IN_POSITION({old_side})[ROLLBACK]"

            self.logger.info(
                f"[FSM] sym={sym} feed={feed} REVERSING({old_side}->{new_side}) -> {target_label} "
                f"| in_pending=False in_pos={st.in_position} close_ok={close_ok} open_ok={open_ok} "
                f"flip={flip_ms:.1f}ms reason={reason or 'OPPOSITE_NEWS'} seq={st.transition_seq} "
                f"ev={ev_short} | title=\"{t_short}\""
            )

    def sync_closed(self, symbol: str, reason: str = "CLOSED", now_ms: Optional[int] = None) -> None:
        """Синхронно переводит монету в FLAT после виртуального выхода (game_loop), делистинга или ручного закрытия."""
        sym = symbol.upper().strip()
        st = self._get_state_mut(sym)
        if st.stage == "FLAT" and not st.in_position and not st.in_pending_position:
            return
        prev_stage = f"{st.stage}({st.active_side})" if st.active_side else st.stage
        st.stage = "FLAT"
        st.in_pending_position = False
        st.in_position = False
        st.active_side = None
        st.pending_side = None
        st.entry_ts_ms = None
        st.pending_since_ms = None
        st.pending_event_id = None
        st.transition_seq += 1
        self.logger.info(
            f"[FSM] sym={sym} {prev_stage} -> FLAT | in_pending=False in_pos=False "
            f"reason={reason} seq={st.transition_seq}"
        )

    def sync_from_broker_positions(self, positions: Dict[str, OpenPosition]) -> None:
        """Синхронизирует FSM с реальными позициями брокера при старте / ресторации / User Data Stream."""
        pos_upper = {k.upper().strip(): v for k, v in positions.items()}
        all_syms = set(self._states.keys()) | set(pos_upper.keys())
        for sym in sorted(all_syms):
            st = self._get_state_mut(sym)
            if st.in_pending_position:
                continue
            pos = pos_upper.get(sym)
            if pos is not None:
                if not st.in_position or st.active_side != pos.side:
                    st.stage = "IN_POSITION"
                    st.in_position = True
                    st.active_side = pos.side
                    st.entry_ts_ms = pos.entry_ts_ms
                    st.transition_seq += 1
            else:
                if st.in_position or st.stage != "FLAT":
                    self.sync_closed(sym, reason="BROKER_SYNC")
