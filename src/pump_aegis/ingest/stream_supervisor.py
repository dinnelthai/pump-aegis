"""Solana Geyser / WebSocket Stream Supervisor & >1,500ms Heartbeat Circuit Breaker."""

from __future__ import annotations

import asyncio
from dataclasses import make_dataclass
import time
from typing import AsyncIterator

import orjson
import websockets

from pump_aegis._accel_loader import accel as _accel
from pump_aegis.config import StrategyConfig
from pump_aegis.models import ChainEvent, EventKind

StreamHealthSnapshot = make_dataclass("StreamHealthSnapshot", (
    ("connected", bool), ("heartbeat_lag_ms", float), ("entries_halted_by_circuit_breaker", bool),
    ("fallback_rpc_exit_active", bool), ("reconnect_count", int), ("decoded_events_count", int),
), slots=True)
_accel.bind_enums(EventKind, StreamHealthSnapshot)
StreamCircuitBreaker = _accel.StreamCircuitBreaker


class SolanaPumpWsStream:
    def __init__(self, ws_url: str, cfg: StrategyConfig, circuit_breaker: StreamCircuitBreaker) -> None:
        self.ws_url, self.cfg, self.cb, self._stop = ws_url, cfg, circuit_breaker, False

    def stop(self) -> None: self._stop = True

    async def stream_events(self) -> AsyncIterator[ChainEvent]:
        backoff, seq, pid = 0.5, 0, self.cfg.protocol.pumpfun_program_id
        sub = orjson.dumps({"jsonrpc": "2.0", "id": 1, "method": "logsSubscribe", "params": [{"mentions": [pid]}, {"commitment": "processed"}]}).decode()
        while not self._stop:
            try:
                async with websockets.connect(self.ws_url, ping_interval=5, ping_timeout=5, max_size=8 * 1024 * 1024) as ws:
                    await ws.send(sub)
                    self.cb.record_heartbeat()
                    backoff = 0.5
                    while not self._stop:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.2)
                        self.cb.record_heartbeat()
                        if (env := _accel.fast_parse_ws_logs(raw, "ws_logs")) is not None and env._predecoded:
                            now_ts = int(time.time())
                            for ev in env._predecoded:
                                if ev.block_time <= 0:
                                    ev.block_time = now_ts
                                ev.seq_order += seq
                                yield ev
                            seq += len(env._predecoded)
                            self.cb.decoded_events_count += len(env._predecoded)
            except asyncio.TimeoutError:
                continue
            except Exception:
                self.cb.mark_disconnected()
                if not self._stop:
                    await asyncio.sleep(backoff)
                    backoff = min(5.0, backoff * 1.8)
