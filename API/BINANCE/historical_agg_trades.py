# Path: API/BINANCE/historical_agg_trades.py
# Role: Загрузчик и кэш реальных тиковых сделок (aggTrades) Binance Futures: Binance Vision .zip (авто-скачивание) + REST (<=2д)

from __future__ import annotations

import gzip
import json
import time
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Generator, List, Optional, Set, Tuple

import requests

from NewsBot.c_log import UnifiedLogger

# Формат тика: (timestamp_ms, price, quantity, is_buyer_maker)
TradeTickTuple = Tuple[int, float, float, bool]
AggTradesRestFn = Callable[[str, Optional[int], Optional[int], Optional[int], int], List[Dict[str, Any]]]

DEFAULT_VISION_BASE_URL = "https://data.binance.vision/data/futures/um/daily/aggTrades"
REST_LOOKBACK_SAFE_MS = 44 * 3600 * 1000  # Binance REST /fapi/v1/aggTrades ограничен 48 часами (-4166)


class BinanceAggTradesStore:
    """
    Хранилище реальных тиков Binance USD-M Futures (по мотивам HRON_3 BinanceVisionTradeParser):
    1. Локальный сжатый кэш окна <SYMBOL>_<start>_<end>.json.gz (повторные прогоны за миллисекунды);
    2. Официальные дневные архивы Binance Vision (data.binance.vision/.../SYMBOL-aggTrades-YYYY-MM-DD.zip):
       скачиваются автоматически 1 раз в день в cache_dir/vision/ и потоково режутся по [start_ms..end_ms];
    3. Для самых свежих событий (<= 44ч, когда дневной zip ещё не опубликован) — REST GET /fapi/v1/aggTrades.
    """

    def __init__(
        self,
        cache_dir: Path,
        rest_fetcher: Optional[AggTradesRestFn] = None,
        max_pages_per_window: int = 40,
        auto_download_vision: bool = True,
        vision_base_url: str = DEFAULT_VISION_BASE_URL,
        http_timeout_sec: float = 30.0,
    ):
        self.cache_dir = Path(cache_dir)
        self.vision_dir = self.cache_dir / "vision"
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self._rest_fetcher = rest_fetcher
        self.max_pages_per_window = max(1, int(max_pages_per_window))
        self.auto_download_vision = bool(auto_download_vision)
        self.vision_base_url = vision_base_url.rstrip("/")
        self.http_timeout_sec = float(http_timeout_sec)
        self._missing_vision_keys: Set[Tuple[str, str]] = set()
        self.logger = UnifiedLogger("AggTradesStore")

    @staticmethod
    def parse_vision_zip_window(zip_path: Path, start_ms: int, end_ms: int) -> Generator[TradeTickTuple, None, None]:
        """Быстро потоково читает тики из дневного .zip Binance Vision (байтовый split — в 5–8x быстрее csv.reader)."""
        if not zip_path.exists():
            return
        with zipfile.ZipFile(zip_path, "r") as zf:
            csv_names = [n for n in zf.namelist() if n.endswith(".csv")]
            if not csv_names:
                return
            with zf.open(csv_names[0], "r") as raw_fh:
                first_line = raw_fh.readline()
                if not first_line:
                    return
                t_idx, p_idx, q_idx, m_idx = 5, 1, 2, 6
                if b"transact_time" in first_line:
                    hdr = [c.strip() for c in first_line.decode("utf-8", errors="ignore").split(",")]
                    t_idx = hdr.index("transact_time")
                    p_idx = hdr.index("price")
                    q_idx = hdr.index("quantity")
                    m_idx = hdr.index("is_buyer_maker") if "is_buyer_maker" in hdr else 6
                else:
                    parts = first_line.strip().split(b",")
                    if len(parts) > max(t_idx, p_idx, q_idx):
                        try:
                            ts0 = int(parts[t_idx])
                            if start_ms <= ts0 <= end_ms:
                                yield (ts0, float(parts[p_idx]), float(parts[q_idx]), len(parts) > m_idx and parts[m_idx] in (b"true", b"True"))
                        except ValueError:
                            pass
                min_cols = max(t_idx, p_idx, q_idx) + 1
                for raw_line in raw_fh:
                    parts = raw_line.split(b",")
                    if len(parts) < min_cols:
                        continue
                    try:
                        ts = int(parts[t_idx])
                    except ValueError:
                        continue
                    if ts < start_ms:
                        continue
                    if ts > end_ms:
                        break
                    try:
                        yield (
                            ts,
                            float(parts[p_idx]),
                            float(parts[q_idx]),
                            len(parts) > m_idx and parts[m_idx].startswith((b"t", b"T")),
                        )
                    except ValueError:
                        continue

    @staticmethod
    def _utc_dates_for_window(start_ms: int, end_ms: int) -> List[str]:
        d_start = datetime.fromtimestamp(start_ms / 1000.0, tz=timezone.utc).date()
        d_end = datetime.fromtimestamp(end_ms / 1000.0, tz=timezone.utc).date()
        out: List[str] = []
        cur = d_start
        while cur <= d_end:
            out.append(cur.strftime("%Y-%m-%d"))
            cur += timedelta(days=1)
        return out

    def _window_cache_path(self, symbol: str, start_ms: int, end_ms: int) -> Path:
        sym = symbol.upper().strip()
        return self.cache_dir / f"{sym}_{int(start_ms)}_{int(end_ms)}.json.gz"

    def _write_window_cache(self, cpath: Path, ticks: List[TradeTickTuple]) -> None:
        try:
            with gzip.open(cpath, "wt", encoding="utf-8") as fh:
                json.dump(ticks, fh, separators=(",", ":"))
        except Exception as exc:
            self.logger.warning(f"[AGG_CACHE] Failed to write {cpath.name}: {exc}")

    def download_vision_zip(self, symbol: str, date_str: str) -> Optional[Path]:
        """Скачивает дневной aggTrades .zip из Binance Vision (если ещё не кэширован локально)."""
        sym = symbol.upper().strip()
        self.vision_dir.mkdir(parents=True, exist_ok=True)
        target = self.vision_dir / f"{sym}-aggTrades-{date_str}.zip"
        if target.exists() and target.stat().st_size > 0:
            return target
        if not self.auto_download_vision or (sym, date_str) in self._missing_vision_keys:
            return None

        url = f"{self.vision_base_url}/{sym}/{sym}-aggTrades-{date_str}.zip"
        tmp = target.with_suffix(".zip.part")
        try:
            self.logger.info(f"[VISION] Downloading {sym} {date_str} aggTrades zip...")
            with requests.get(url, stream=True, timeout=self.http_timeout_sec) as resp:
                if resp.status_code == 404:
                    self._missing_vision_keys.add((sym, date_str))
                    self.logger.info(f"[VISION] 404 Not Found: {sym}-aggTrades-{date_str}.zip")
                    return None
                if resp.status_code != 200:
                    self.logger.warning(f"[VISION] HTTP {resp.status_code} for {url}")
                    return None
                with open(tmp, "wb") as fh:
                    for chunk in resp.iter_content(chunk_size=131_072):
                        if chunk:
                            fh.write(chunk)
            tmp.replace(target)
            size_mb = target.stat().st_size / (1024.0 * 1024.0)
            self.logger.info(f"[VISION] Saved {target.name} ({size_mb:.2f} MB)")
            return target
        except Exception as exc:
            self.logger.warning(f"[VISION] Download failed for {sym} {date_str}: {exc}")
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass
            return None

    def _load_from_vision(
        self, symbol: str, start_ms: int, end_ms: int, allow_download: bool
    ) -> Optional[List[TradeTickTuple]]:
        sym = symbol.upper().strip()
        dates = self._utc_dates_for_window(start_ms, end_ms)
        out: List[TradeTickTuple] = []
        found_any = False
        for ds in dates:
            zp = self.vision_dir / f"{sym}-aggTrades-{ds}.zip"
            if not zp.exists():
                if not allow_download:
                    continue
                dl = self.download_vision_zip(sym, ds)
                if dl is None:
                    continue
                zp = dl
            found_any = True
            out.extend(self.parse_vision_zip_window(zp, start_ms, end_ms))
        return out if found_any else None

    def _load_from_rest(self, symbol: str, start_ms: int, end_ms: int) -> List[TradeTickTuple]:
        if self._rest_fetcher is None:
            return []
        ticks: List[TradeTickTuple] = []
        cur_start = start_ms
        last_agg_id: Optional[int] = None

        for _ in range(self.max_pages_per_window):
            try:
                if last_agg_id is None:
                    batch = self._rest_fetcher(symbol, cur_start, min(end_ms, cur_start + 3_500_000), None, 1000)
                else:
                    batch = self._rest_fetcher(symbol, None, None, last_agg_id + 1, 1000)
            except Exception as exc:
                self.logger.warning(f"[AGG_REST] {symbol} failed: {exc}")
                return []
            if not batch:
                break

            reached_end = False
            for row in batch:
                try:
                    ts = int(row["T"])
                    px = float(row["p"])
                    qty = float(row["q"])
                    is_bm = bool(row.get("m", False))
                    aid = int(row["a"])
                except (KeyError, TypeError, ValueError):
                    continue
                if ts < start_ms:
                    last_agg_id = aid
                    continue
                if ts > end_ms:
                    reached_end = True
                    break
                ticks.append((ts, px, qty, is_bm))
                last_agg_id = aid
                cur_start = ts + 1

            if reached_end or len(batch) < 1000:
                break
        return ticks

    def get_trades_window(self, symbol: str, start_ms: int, end_ms: int) -> List[TradeTickTuple]:
        """Возвращает хронологический список реальных aggTrades (ts_ms, price, qty, is_buyer_maker) за окно."""
        sym = symbol.upper().strip()
        s_ms = int(start_ms)
        e_ms = int(end_ms)
        if e_ms <= s_ms:
            return []

        # 1. Мгновенный локальный кэш окна (.json.gz)
        cpath = self._window_cache_path(sym, s_ms, e_ms)
        if cpath.exists():
            try:
                with gzip.open(cpath, "rt", encoding="utf-8") as fh:
                    raw = json.load(fh)
                return [(int(r[0]), float(r[1]), float(r[2]), bool(r[3])) for r in raw]
            except Exception:
                pass

        # 2. Уже скачанный локальный дневной .zip Binance Vision
        local_vision = self._load_from_vision(sym, s_ms, e_ms, allow_download=False)
        if local_vision is not None:
            if local_vision:
                self._write_window_cache(cpath, local_vision)
            return local_vision

        now_ms = int(time.time() * 1000)
        is_recent_for_rest = (now_ms - s_ms) <= REST_LOOKBACK_SAFE_MS

        # 3. Если окно свежее (<= 44ч) — пробуем REST /fapi/v1/aggTrades, иначе сразу Binance Vision
        if is_recent_for_rest and self._rest_fetcher is not None:
            rest_ticks = self._load_from_rest(sym, s_ms, e_ms)
            if rest_ticks:
                self._write_window_cache(cpath, rest_ticks)
                return rest_ticks

        # 4. Авто-скачивание дневного .zip Binance Vision (полные исторические тики без ограничения в 2 дня)
        vision_ticks = self._load_from_vision(sym, s_ms, e_ms, allow_download=True)
        if vision_ticks is not None:
            if vision_ticks:
                self._write_window_cache(cpath, vision_ticks)
            return vision_ticks

        # 5. Последний резерв: REST (если авто-скачивание Vision выключено или дата на стыке UTC)
        if not is_recent_for_rest and self._rest_fetcher is not None:
            rest_ticks = self._load_from_rest(sym, s_ms, e_ms)
            if rest_ticks:
                self._write_window_cache(cpath, rest_ticks)
            return rest_ticks
        return []
