# Path: NewsBot/PREFILTER/automaton.py
# Role: Быстрый автомат Ахо-Корасик (pyahocorasick при наличии, иначе чистый Python Trie + word boundaries)

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Dict, Generic, Iterator, List, Tuple, TypeVar

try:
    import ahocorasick as _ahocorasick  # type: ignore[import-not-found]
except ImportError:
    _ahocorasick = None

HAS_NATIVE_AHOCORASICK: bool = _ahocorasick is not None
T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class PatternHit(Generic[T]):
    """Одно совпадение паттерна в строке с точными границами символов."""

    start: int
    end: int
    pattern: str
    payload: T


def _is_word_char(ch: str) -> bool:
    return ch.isalnum() or ch == "_"


class _TrieNode(Generic[T]):
    __slots__ = ("children", "fail", "outputs")

    def __init__(self) -> None:
        self.children: Dict[str, _TrieNode[T]] = {}
        self.fail: _TrieNode[T] | None = None
        self.outputs: List[Tuple[str, T]] = []


class FastAhoCorasick(Generic[T]):
    """
    Универсальный детерминированный автомат поиска подстрок за O(len(text)):
    - автоматически использует C-модуль pyahocorasick, если установлен;
    - в противном случае собирает чистый Python Aho-Corasick Trie (< 0.2 мс на типичном заголовке);
    - поддерживает строгую проверку границ слов (чтобы 'ban' не матчил 'bank').
    """

    def __init__(self, whole_words_only: bool = True):
        self.whole_words_only: bool = bool(whole_words_only)
        self._patterns: Dict[str, List[T]] = {}
        self._native: object | None = None
        self._root: _TrieNode[T] = _TrieNode()
        self._built: bool = False

    def add_pattern(self, pattern: str, payload: T) -> None:
        key = pattern.strip().lower()
        if not key:
            return
        self._patterns.setdefault(key, []).append(payload)
        self._built = False

    def build(self) -> None:
        if not self._patterns:
            self._built = True
            return

        if _ahocorasick is not None:
            auto = _ahocorasick.Automaton()
            for pat, payloads in self._patterns.items():
                auto.add_word(pat, (pat, tuple(payloads)))
            auto.make_automaton()
            self._native = auto
            self._built = True
            return

        root: _TrieNode[T] = _TrieNode()
        for pat, payloads in self._patterns.items():
            node = root
            for ch in pat:
                nxt = node.children.get(ch)
                if nxt is None:
                    nxt = _TrieNode()
                    node.children[ch] = nxt
                node = nxt
            for pl in payloads:
                node.outputs.append((pat, pl))

        queue: deque[_TrieNode[T]] = deque()
        for child in root.children.values():
            child.fail = root
            queue.append(child)

        while queue:
            curr = queue.popleft()
            for ch, nxt in curr.children.items():
                fail = curr.fail
                while fail is not None and ch not in fail.children:
                    fail = fail.fail
                nxt.fail = fail.children[ch] if (fail is not None and ch in fail.children) else root
                if nxt.fail is not None and nxt.fail.outputs:
                    nxt.outputs.extend(nxt.fail.outputs)
                queue.append(nxt)

        self._root = root
        self._built = True

    def _boundaries_ok(self, text: str, start: int, end: int) -> bool:
        if not self.whole_words_only:
            return True
        if start > 0 and _is_word_char(text[start]) and _is_word_char(text[start - 1]):
            return False
        if end < len(text) and _is_word_char(text[end - 1]) and _is_word_char(text[end]):
            return False
        return True

    def iter_matches(self, text: str) -> Iterator[PatternHit[T]]:
        if not self._built:
            self.build()
        if not text or not self._patterns:
            return
        lowered = text.lower()

        if self._native is not None:
            for end_idx, (pat, payloads) in self._native.iter(lowered):  # type: ignore[attr-defined]
                start_idx = end_idx - len(pat) + 1
                end_excl = end_idx + 1
                if not self._boundaries_ok(lowered, start_idx, end_excl):
                    continue
                for pl in payloads:
                    yield PatternHit(start=start_idx, end=end_excl, pattern=pat, payload=pl)
            return

        node = self._root
        for idx, ch in enumerate(lowered):
            while node is not self._root and ch not in node.children:
                node = node.fail if node.fail is not None else self._root
            node = node.children.get(ch, self._root)
            if node.outputs:
                end_excl = idx + 1
                for pat, pl in node.outputs:
                    start_idx = end_excl - len(pat)
                    if self._boundaries_ok(lowered, start_idx, end_excl):
                        yield PatternHit(start=start_idx, end=end_excl, pattern=pat, payload=pl)
