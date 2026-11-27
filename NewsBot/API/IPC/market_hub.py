# Path: NewsBot/API/IPC/market_hub.py
# Role: Межпроцессный Master/Slave TCP-хаб @bookTicker + @aggTrade для кластера NewsBot + NewsPaper (из CLAVA)

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import socket
import time
from pathlib import Path
from typing import Awaitable, Callable, Dict, Iterable, List, Optional, Sequence, Set

from NewsBot.API.BINANCE.ws_market_stream import AggTradeCallbackFn, BinanceMarketStream, BookTickCallbackFn
from NewsBot.c_log import UnifiedLogger
from NewsBot.CORE.models import AggTradeTick, BookTickerTick


def _is_port_in_use(host: str, port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.3)
        try:
            s.connect((host, port))
            return True
        except OSError:
            return False


def discover_cluster_symbols_from_configs(
    config_paths: Sequence[Path],
    extra_symbols: Optional[Iterable[str]] = None,
) -> List[str]:
    """Собирает объединённый список символов из всех app.json кластера (NewsBot + NewsPaper)."""
    collected: Set[str] = set()
    if extra_symbols:
        for s in extra_symbols:
            if isinstance(s, str) and s.strip():
                collected.add(s.strip().upper())

    for raw_p in config_paths:
        cfg_path = Path(raw_p)
        if not cfg_path.exists():
            continue
        try:
            data = json.loads(cfg_path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(data, dict):
            continue
        active_strats = data.get("active_strategies")
        if isinstance(active_strats, dict):
            for s_cfg in active_strats.values():
                if isinstance(s_cfg, dict) and s_cfg.get("enabled", False):
                    for s in s_cfg.get("symbols", []):
                        if isinstance(s, str) and s.strip():
                            collected.add(s.strip().upper())

    collected.add("BTCUSDT")
    return sorted(collected)


MarketUpstreamFn = Callable[
    [List[str], BookTickCallbackFn, AggTradeCallbackFn, asyncio.Event],
    Awaitable[None],
]


async def _binance_market_upstream(
    symbols: List[str],
    on_book: BookTickCallbackFn,
    on_trade: AggTradeCallbackFn,
    stop_event: asyncio.Event,
) -> None:
    stream = BinanceMarketStream(symbols)

    async def _watch_stop() -> None:
        await stop_event.wait()
        stream.stop()

    watcher = asyncio.create_task(_watch_stop())
    try:
        await stream.run(on_book=on_book, on_trade=on_trade)
    finally:
        watcher.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await watcher


class CrossProcessMarketHub:
    """
    Автономный Master/Slave IPC стример стакана (@bookTicker) и сделок (@aggTrade):
    - Кто первый поднялся (NewsBot или NewsPaper) -> Master (1 WS к Binance);
    - Второй процесс -> Slave (0 WS к Binance; получает снапшот и живые тики по TCP с TCP_NODELAY);
    - При падении Master Slave автоматически перехватывает роль Master (Failover).
    """

    def __init__(
        self,
        local_symbols: Sequence[str],
        peer_config_paths: Sequence[Path],
        lock_file: Path,
        host: str = "127.0.0.1",
        port: int = 48323,
        lease_timeout_sec: float = 10.0,
        heartbeat_interval_sec: float = 2.0,
        upstream_runner: Optional[MarketUpstreamFn] = None,
    ):
        self.logger = UnifiedLogger("MarketIPC")
        self.local_symbols: Set[str] = {s.upper().strip() for s in local_symbols if s and s.strip()}
        self.cluster_symbols: List[str] = discover_cluster_symbols_from_configs(peer_config_paths, self.local_symbols)
        self.host = str(host)
        self.port = int(port)
        self.lock_file = Path(lock_file)
        self.lease_timeout_sec = float(lease_timeout_sec)
        self.heartbeat_interval_sec = float(heartbeat_interval_sec)
        self._upstream_runner: MarketUpstreamFn = (
            upstream_runner if upstream_runner is not None else _binance_market_upstream
        )

        self.pid = os.getpid()
        self._stop = asyncio.Event()
        self.ready = asyncio.Event()
        self.snapshot_received = asyncio.Event()
        self._is_master = False
        self._clients: Set[asyncio.StreamWriter] = set()
        self._latest_books: Dict[str, BookTickerTick] = {}

    @property
    def is_master(self) -> bool:
        return self._is_master

    @property
    def role(self) -> str:
        return "MASTER" if self._is_master else "SLAVE"

    def stop(self) -> None:
        self._stop.set()

    @staticmethod
    def _enable_nodelay(writer: asyncio.StreamWriter) -> None:
        sock = writer.get_extra_info("socket")
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def _try_acquire_lock(self) -> bool:
        if _is_port_in_use(self.host, self.port):
            return False
        try:
            self.lock_file.parent.mkdir(parents=True, exist_ok=True)
            payload = {"pid": self.pid, "lease_until": time.time() + self.lease_timeout_sec, "port": self.port}
            self.lock_file.write_text(json.dumps(payload), encoding="utf-8")
            return True
        except Exception:
            return False

    def _renew_lease(self) -> None:
        if not self._is_master:
            return
        with contextlib.suppress(Exception):
            payload = {"pid": self.pid, "lease_until": time.time() + self.lease_timeout_sec, "port": self.port}
            self.lock_file.write_text(json.dumps(payload), encoding="utf-8")

    def _release_lock(self) -> None:
        if self._is_master and self.lock_file.exists():
            with contextlib.suppress(Exception):
                content = json.loads(self.lock_file.read_text(encoding="utf-8"))
                if int(content.get("pid", 0)) == self.pid:
                    self.lock_file.unlink(missing_ok=True)
            self._is_master = False

    async def _heartbeat_loop(self) -> None:
        while not self._stop.is_set() and self._is_master:
            self._renew_lease()
            await asyncio.sleep(self.heartbeat_interval_sec)

    @staticmethod
    def _encode_book(tick: BookTickerTick) -> bytes:
        return f"B {tick.symbol} {tick.bid_price} {tick.bid_qty} {tick.ask_price} {tick.ask_qty} {tick.event_time_ms}\n".encode("utf-8")

    @staticmethod
    def _encode_trade(tick: AggTradeTick) -> bytes:
        bm = 1 if tick.is_buyer_maker else 0
        return f"T {tick.symbol} {tick.price} {tick.qty} {tick.event_time_ms} {bm}\n".encode("utf-8")

    async def _handle_slave_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._enable_nodelay(writer)
        self._clients.add(writer)
        try:
            if self._latest_books:
                buf = b"".join(self._encode_book(b) for b in self._latest_books.values())
                writer.write(buf)
            writer.write(f"SNAPSHOT_DONE {int(time.time() * 1000)}\n".encode("utf-8"))
            await writer.drain()
            while not self._stop.is_set():
                data = await reader.readline()
                if not data:
                    break
        except Exception:
            pass
        finally:
            self._clients.discard(writer)
            with contextlib.suppress(Exception):
                writer.close()
                await writer.wait_closed()

    async def _broadcast_bytes(self, payload: bytes) -> None:
        if not self._clients:
            return
        dead: List[asyncio.StreamWriter] = []
        for w in list(self._clients):
            try:
                w.write(payload)
                await w.drain()
            except Exception:
                dead.append(w)
        for dw in dead:
            self._clients.discard(dw)

    async def _run_master(
        self,
        on_book: BookTickCallbackFn,
        on_trade: Optional[AggTradeCallbackFn],
    ) -> None:
        server = None
        hb_task = None
        up_task = None
        try:
            try:
                server = await asyncio.start_server(self._handle_slave_client, self.host, self.port)
            except OSError:
                self._release_lock()
                return

            self._is_master = True
            self.logger.info(
                f"[IPC] ACQUIRED MASTER on {self.host}:{self.port} | cluster_symbols={len(self.cluster_symbols)}"
            )
            hb_task = asyncio.create_task(self._heartbeat_loop())

            async def _master_book(tick: BookTickerTick) -> None:
                self._latest_books[tick.symbol] = tick
                if tick.symbol in self.local_symbols:
                    await on_book(tick)
                await self._broadcast_bytes(self._encode_book(tick))

            async def _master_trade(tick: AggTradeTick) -> None:
                if tick.symbol in self.local_symbols and on_trade is not None:
                    await on_trade(tick)
                await self._broadcast_bytes(self._encode_trade(tick))

            up_task = asyncio.create_task(
                self._upstream_runner(self.cluster_symbols, _master_book, _master_trade, self._stop)
            )
            self.snapshot_received.set()
            self.ready.set()
            await self._stop.wait()
        finally:
            if hb_task:
                hb_task.cancel()
            if up_task:
                up_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await up_task
            for w in list(self._clients):
                with contextlib.suppress(Exception):
                    w.close()
                    await w.wait_closed()
            self._clients.clear()
            if server:
                server.close()
                await server.wait_closed()
            self._release_lock()
            self.ready.clear()
            self.snapshot_received.clear()

    async def _run_slave(
        self,
        on_book: BookTickCallbackFn,
        on_trade: Optional[AggTradeCallbackFn],
    ) -> None:
        self._is_master = False
        reader, writer = await asyncio.open_connection(self.host, self.port)
        self._enable_nodelay(writer)
        self.ready.set()
        self.logger.info(f"[IPC] Connected as SLAVE to {self.host}:{self.port} (0 Binance WS)")
        try:
            while not self._stop.is_set():
                line = await reader.readline()
                if not line:
                    self.logger.warning("[IPC] Master EOF -> initiating failover...")
                    break
                parts = line.decode("utf-8", errors="ignore").strip().split()
                if not parts:
                    continue
                kind = parts[0]
                if kind == "SNAPSHOT_DONE":
                    self.snapshot_received.set()
                    continue
                if kind == "B" and len(parts) >= 7:
                    try:
                        tick = BookTickerTick(
                            symbol=parts[1].upper(),
                            bid_price=float(parts[2]),
                            bid_qty=float(parts[3]),
                            ask_price=float(parts[4]),
                            ask_qty=float(parts[5]),
                            event_time_ms=int(parts[6]),
                        )
                    except ValueError:
                        continue
                    self._latest_books[tick.symbol] = tick
                    if tick.symbol in self.local_symbols:
                        await on_book(tick)
                elif kind == "T" and len(parts) >= 6:
                    try:
                        tr = AggTradeTick(
                            symbol=parts[1].upper(),
                            price=float(parts[2]),
                            qty=float(parts[3]),
                            event_time_ms=int(parts[4]),
                            is_buyer_maker=(parts[5] == "1"),
                        )
                    except ValueError:
                        continue
                    if tr.symbol in self.local_symbols and on_trade is not None:
                        await on_trade(tr)
        finally:
            self.ready.clear()
            self.snapshot_received.clear()
            with contextlib.suppress(Exception):
                writer.close()
                await writer.wait_closed()

    async def run(
        self,
        on_book: BookTickCallbackFn,
        on_trade: Optional[AggTradeCallbackFn] = None,
    ) -> None:
        while not self._stop.is_set():
            try:
                if self._try_acquire_lock():
                    await self._run_master(on_book, on_trade)
                else:
                    try:
                        await self._run_slave(on_book, on_trade)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        if not _is_port_in_use(self.host, self.port):
                            self._release_lock()
                        if not self._stop.is_set():
                            await asyncio.sleep(0.25)
            except asyncio.CancelledError:
                break
