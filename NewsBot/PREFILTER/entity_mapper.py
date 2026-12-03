# Path: NewsBot/PREFILTER/entity_mapper.py
# Role: Tier-0 детерминированный префильтр: маппинг сущностей, proximity-связки, отрицания и SEC 8-K

from __future__ import annotations

import time
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from NewsBot.CORE.config_loader import PrefilterConfig, WatchlistEntityConfig
from NewsBot.CORE.models import NewsEvent, PrefilterMatch, SideType
from NewsBot.PREFILTER.automaton import FastAhoCorasick, PatternHit


class EntityWatchlistMapper:
    """
    Сверхбыстрый Tier-0 фильтр (< 0.5 мс):
    1. Мгновенно находит упоминания сущностей из строгого белого списка торгуемых символов;
    2. Проверяет proximity (дистанцию в символах) между сущностью и высокоприоритетным триггером
       либо совпадение приоритетного SEC 8-K Item (5.02 / 1.01 / 2.02);
    3. Отбрасывает события с отрицаниями/слухами (rumor, parody, fake, denies) в окне negation_window_chars;
    4. Для однозначных фраз (hard_long_phrases / hard_short_phrases) выставляет hard_rule_side без Tier-1.
    """

    def __init__(
        self,
        allowed_symbols: Sequence[str],
        entities: Dict[str, WatchlistEntityConfig],
        prefilter_cfg: PrefilterConfig,
        now_ms_fn: Callable[[], int] = lambda: int(time.time() * 1000),
    ):
        self.allowed_symbols: Set[str] = {s.upper().strip() for s in allowed_symbols if s.strip()}
        self.entities: Dict[str, WatchlistEntityConfig] = {
            k.upper().strip(): v for k, v in entities.items() if k.upper().strip() in self.allowed_symbols
        }
        self.cfg = prefilter_cfg
        self._now_ms_fn = now_ms_fn
        self._sec_items_set: Set[str] = {i.strip() for i in prefilter_cfg.sec_8k_hard_rule_items}

        self._alias_auto: FastAhoCorasick[str] = FastAhoCorasick(whole_words_only=True)
        self._trigger_auto: FastAhoCorasick[str] = FastAhoCorasick(whole_words_only=True)
        self._negation_auto: FastAhoCorasick[str] = FastAhoCorasick(whole_words_only=True)
        self._exclude_auto: FastAhoCorasick[str] = FastAhoCorasick(whole_words_only=True)
        self._hard_phrase_auto: FastAhoCorasick[SideType] = FastAhoCorasick(whole_words_only=True)

        self._compile_automatons()

    def _compile_automatons(self) -> None:
        for sym, ent in self.entities.items():
            for alias in ent.aliases:
                self._alias_auto.add_pattern(alias, sym)
            for term in ent.high_priority_terms:
                self._trigger_auto.add_pattern(term, sym)
            for neg in ent.negation_terms:
                self._negation_auto.add_pattern(neg, sym)
            for exc in ent.exclude_terms:
                self._exclude_auto.add_pattern(exc, sym)

        for phrase in self.cfg.hard_long_phrases:
            self._hard_phrase_auto.add_pattern(phrase, "LONG")
        for phrase in self.cfg.hard_short_phrases:
            self._hard_phrase_auto.add_pattern(phrase, "SHORT")

        self._alias_auto.build()
        self._trigger_auto.build()
        self._negation_auto.build()
        self._exclude_auto.build()
        self._hard_phrase_auto.build()

    @staticmethod
    def _min_distance(a: PatternHit[str], b: PatternHit[str]) -> int:
        if a.end <= b.start:
            return b.start - a.end
        if b.end <= a.start:
            return a.start - b.end
        return 0

    def _is_negated(
        self,
        symbol: str,
        target_hits: Iterable[PatternHit[str]],
        neg_hits: List[PatternHit[str]],
    ) -> bool:
        if not neg_hits:
            return False
        sym_negs = [n for n in neg_hits if n.payload == symbol]
        if not sym_negs:
            return False
        win = self.cfg.negation_window_chars
        for th in target_hits:
            for nh in sym_negs:
                if self._min_distance(th, nh) <= win:
                    return True
        return False

    def evaluate(self, event: NewsEvent) -> Optional[PrefilterMatch]:
        """Возвращает PrefilterMatch если событие релевантно вочлисту и не опровергнуто, иначе None."""
        text = event.combined_text
        if not text:
            return None

        alias_hits = list(self._alias_auto.iter_matches(text))
        trigger_hits = list(self._trigger_auto.iter_matches(text))
        neg_hits = list(self._negation_auto.iter_matches(text))
        excluded_syms: Set[str] = {h.payload for h in self._exclude_auto.iter_matches(text)}

        # Сбор кандидатов по алиасам и по явно переданным raw_symbols из источника (напр. CIK SEC EDGAR)
        alias_by_sym: Dict[str, List[PatternHit[str]]] = {}
        for h in alias_hits:
            if h.payload not in excluded_syms:
                alias_by_sym.setdefault(h.payload, []).append(h)

        raw_sym_set = {
            s.upper().strip()
            for s in event.raw_symbols
            if s.upper().strip() in self.allowed_symbols and s.upper().strip() not in excluded_syms
        }
        candidate_syms: List[str] = list(dict.fromkeys(list(alias_by_sym.keys()) + sorted(raw_sym_set)))
        if not candidate_syms:
            return None

        sec_priority_hit = (
            event.sec_form_type == "8-K"
            and bool(self._sec_items_set.intersection(event.sec_items))
        )

        passed_symbols: List[str] = []
        matched_terms: List[str] = []
        per_symbol_terms: Dict[str, Tuple[str, ...]] = {}
        rank_keys: Dict[str, Tuple[int, int, int, int, int]] = {}
        text_upper = text.upper()
        explicit_trump_token = ("$TRUMP" in text_upper) or ("TRUMPUSDT" in text_upper)

        for sym in candidate_syms:
            sym_aliases = alias_by_sym.get(sym, [])
            sym_triggers = [t for t in trigger_hits if t.payload == sym]
            first_pos = min((al.start for al in sym_aliases), default=10**9)

            if sec_priority_hit and (sym in raw_sym_set or sym_aliases):
                if not self._is_negated(sym, sym_aliases + sym_triggers, neg_hits):
                    passed_symbols.append(sym)
                    sym_t = tuple(
                        dict.fromkeys(
                            [f"8K:{it}" for it in event.sec_items if it in self._sec_items_set]
                            + [t.pattern for t in sym_triggers]
                        )
                    )
                    per_symbol_terms[sym] = sym_t
                    matched_terms.extend(sym_t)
                    rank_keys[sym] = (1, 1 if sym in raw_sym_set else 0, 1, len(sym_t), -first_pos)
                continue

            if not sym_triggers:
                continue

            # Защита от длинных статей/месячных отчётов, где тикер упомянут мимоходом в глубине текста
            max_off = self.cfg.max_entity_offset_chars
            if max_off is not None and sym not in raw_sym_set and first_pos > max_off:
                continue

            # Проверка proximity между сущностью и триггерным словом
            close_triggers: List[PatternHit[str]] = []
            if sym_aliases:
                for tr in sym_triggers:
                    if any(self._min_distance(al, tr) <= self.cfg.proximity_max_chars for al in sym_aliases):
                        close_triggers.append(tr)
            elif sym in raw_sym_set:
                close_triggers = sym_triggers

            if not close_triggers:
                continue

            if self._is_negated(sym, close_triggers + sym_aliases, neg_hits):
                continue

            passed_symbols.append(sym)
            sym_t = tuple(dict.fromkeys(t.pattern for t in close_triggers))
            per_symbol_terms[sym] = sym_t
            matched_terms.extend(sym_t)
            # Конкретные корпоративные/крипто-активы (NVDA, TSLA, WLFI, COIN, MSTR, DOGE) приоритетнее
            # политического макро-алиаса TRUMPUSDT, если не указан явный биржевой тикер $TRUMP / TRUMPUSDT.
            is_specific = 0 if (sym == "TRUMPUSDT" and not explicit_trump_token) else 1
            rank_keys[sym] = (0, 1 if sym in raw_sym_set else 0, is_specific, len(sym_t), -first_pos)

        if not passed_symbols:
            return None

        ordered_symbols = tuple(
            sorted(dict.fromkeys(passed_symbols), key=lambda s: rank_keys.get(s, (0, 0, 0, 0, 0)), reverse=True)
        )

        hard_hits = list(self._hard_phrase_auto.iter_matches(text))
        hard_side: Optional[SideType] = None
        hard_reason: Optional[str] = None
        if hard_hits:
            sides = {h.payload for h in hard_hits}
            if len(sides) == 1:
                candidate_side = next(iter(sides))
                # Убедимся, что вокруг жёсткой фразы нет отрицаний
                primary_sym = ordered_symbols[0]
                pseudo_hits = [PatternHit(h.start, h.end, h.pattern, primary_sym) for h in hard_hits]
                if not self._is_negated(primary_sym, pseudo_hits, neg_hits):
                    hard_side = candidate_side
                    hard_reason = f"hard_phrase:{hard_hits[0].pattern}"

        return PrefilterMatch(
            event=event,
            matched_symbols=ordered_symbols,
            matched_terms=tuple(dict.fromkeys(matched_terms)),
            hard_rule_side=hard_side,
            hard_rule_reason=hard_reason,
            prefilter_ts_ms=self._now_ms_fn(),
            symbol_terms=tuple((s, per_symbol_terms.get(s, ())) for s in ordered_symbols),
        )
