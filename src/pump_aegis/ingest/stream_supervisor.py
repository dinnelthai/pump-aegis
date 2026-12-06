"""Solana Geyser / WebSocket Stream Supervisor & >1,500ms Heartbeat Circuit Breaker."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import json
import time
from typing import AsyncIterator, Callable, Optional

import websockets

from pump_aegis.config import StrategyConfig
from pump_aegis.ingest.pumpfun_decoder import decode_pumpfun_anchor_log_data
from pump_aegis.models import ChainEvent


@dataclass(slots=True)
class StreamHealthSnapshot:
    connected: bool
    heartbeat_lag_ms: float
    entries_halted_by_circuit_breaker: bool
    fallback_rpc_exit_active: bool
    reconnect_count: int
    decoded_events_count: int


class StreamCircuitBreaker:
    """Acceptance Redline #3: Stream Lag Circuit Breaker (> 1,500ms).

    When Geyser / WebSocket heartbeat lag exceeds `heartbeat_circuit_breaker_ms` (1,500ms):
      1. Immediately halts ALL new entries (`S1 / S2 / S3` suspended).
      2. Switches `ExitMonitor` to `fallback_rpc_exit_active = True` so active positions
         continue executing stop-losses and emergency exits via backup HTTP RPC.
    """

    def __init__(self, max_lag_ms: int = 1500, clock_ms_fn: Optional[Callable[[], float]] = None) -> None:
        self.max_lag_ms = max_lag_ms
        self._clock_ms = clock_ms_fn or (lambda: time.monotonic() * 1000.0)
        now = self._clock_ms()
        self._last_heartbeat_ms: float = now
        self.connected: bool = True
        self.reconnect_count: int = 0
        self.decoded_events_count: int = 0

    def record_heartbeat(self, at_ms: Optional[float] = None) -> None:
        self._last_heartbeat_ms = at_ms if at_ms is not None else self._clock_ms()
        self.connected = True

    def mark_disconnected(self) -> None:
        self.connected = False
        self.reconnect_count += 1

    def current_lag_ms(self, now_ms: Optional[float] = None) -> float:
        cur = now_ms if now_ms is not None else self._clock_ms()
        return max(0.0, cur - self._last_heartbeat_ms)

    def can_open_new_positions(self, now_ms: Optional[float] = None) -> bool:
        if not self.connected:
            return False
        return self.current_lag_ms(now_ms) <= float(self.max_lag_ms)

    def should_use_fallback_rpc_for_exits(self, now_ms: Optional[float] = None) -> bool:
        return not self.can_open_new_positions(now_ms)

    def snapshot(self, now_ms: Optional[float] = None) -> StreamHealthSnapshot:
        lag = self.current_lag_ms(now_ms)
        halted = (not self.connected) or (lag > float(self.max_lag_ms))
        return StreamHealthSnapshot(
            connected=self.connected,
            heartbeat_lag_ms=round(lag, 2),
            entries_halted_by_circuit_breaker=halted,
            fallback_rpc_exit_active=halted,
            reconnect_count=self.reconnect_count,
            decoded_events_count=self.decoded_events_count,
        )


class SolanaPumpWsStream:
    """Real-time Solana `logsSubscribe` client for `6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P` with auto-reconnect."""

    def __init__(
        self,
        ws_url: str,
        cfg: StrategyConfig,
        circuit_breaker: StreamCircuitBreaker,
    ) -> None:
        self.ws_url = ws_url
        self.cfg = cfg
        self.cb = circuit_breaker
        self._stop = False

    def stop(self) -> None:
        self._stop = True

    async def stream_events(self) -> AsyncIterator[ChainEvent]:
        backoff = 0.5
        seq = 0
        sub_req = json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "logsSubscribe",
                "params": [
                    {"mentions": [self.cfg.protocol.pumpfun_program_id]},
                    {"commitment": "processed"},
                ],
            }
        )
        while not self._stop:
            try:
                async with websockets.connect(
                    self.ws_url,
                    ping_interval=5,
                    ping_timeout=5,
                    max_size=8 * 1024 * 1024,
                ) as ws:
                    await ws.send(sub_req)
                    self.cb.record_heartbeat()
                    backoff = 0.5
                    while not self._stop:
                        raw_msg = await asyncio.wait_for(ws.recv(), timeout=1.2)
                        self.cb.record_heartbeat()
                        payload = json.loads(raw_msg)
                        params = payload.get("params")
                        if not params:
                            continue
                        res = params.get("result", {})
                        slot = int(res.get("context", {}).get("slot", 0))
                        val = res.get("value", {})
                        if val.get("err") is not None:
                            continue
                        sig = str(val.get("signature") or "")
                        logs = val.get("logs") or []
                        now_ts = int(time.time())
                        for line in logs:
                            if line.startswith("Program data: "):
                                b64 = line[len("Program data: ") :].strip()
                                seq += 1
                                ev = decode_pumpfun_anchor_log_data(
                                    b64_payload=b64,
                                    slot=slot,
                                    block_time=now_ts,
                                    tx_sig=sig,
                                    seq_order=seq,
                                )
                                if ev is not None:
                                    self.cb.decoded_events_count += 1
                                    yield ev
            except asyncio.TimeoutError:
                # Trigger circuit breaker check naturally if silent >1.5s
                continue
            except Exception:
                self.cb.mark_disconnected()
                if self._stop:
                    break
                await asyncio.sleep(backoff)
                backoff = min(5.0, backoff * 1.8)
