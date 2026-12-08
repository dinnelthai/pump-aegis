"""Provider-agnostic multi-source Pump.fun event ingestion (`ws_logs`, `helius_tx`, `yellowstone`)."""
from __future__ import annotations
import asyncio
from collections import deque
from dataclasses import field, make_dataclass
import logging
import re
import time
from typing import Any, AsyncIterator, Callable, Deque, Dict, List, Optional, Sequence, Tuple
import orjson
import websockets
from pump_aegis._accel_loader import accel as _accel
from pump_aegis.chain.constants import bonding_curve_pda
from pump_aegis.ingest.pumpfun_decoder import decode_program_logs
from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker
from pump_aegis.models import ChainEvent, EventKind
log = logging.getLogger("pump_aegis.ingest")
PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
_FAST_SIG_RE = re.compile(r'"signature"\s*:\s*"([1-9A-HJ-NP-Za-km-z]{64,96})"')
_FAST_ERR_NULL_RE = re.compile(r'"err"\s*:\s*null')
parse_logs_notification = _accel.fast_parse_ws_logs
_b58_any = _accel.b58encode_any
TokenBalanceEntry = make_dataclass("TokenBalanceEntry", (("mint", str), ("owner", str), ("raw_amount", int)), slots=True)
RawTxEnvelope = _accel.RawTxEnvelope
SourceStats = make_dataclass("SourceStats", (("name", str), ("kind", str), ("connected", bool, False), ("messages", int, 0), ("first_arrivals", int, 0), ("reconnects", int, 0), ("last_msg_mono", float, 0.0), ("last_error", str, "")))
GapRecord = make_dataclass("GapRecord", (("started_mono", float), ("ended_mono", float, 0.0), ("started_wall", float, field(default_factory=time.time))))

def _parse_json_token_balances(items: Any) -> List[Any]:
    out: List[Any] = []
    for e in items or []:
        d = isinstance(e, dict)
        mint, owner = str((e.get("mint") if d else getattr(e, "mint", "")) or ""), str((e.get("owner") if d else getattr(e, "owner", "")) or "")
        ui = e.get("uiTokenAmount") if d else getattr(e, "ui_token_amount", None)
        amt = (ui.get("amount") if isinstance(ui, dict) else getattr(ui, "amount", None)) if ui is not None else None
        if mint and owner and amt not in (None, ""):
            try: out.append(TokenBalanceEntry(mint, owner, int(amt)))
            except ValueError: pass
    return out

class BaseSource:
    kind = "base"

    def __init__(self, name: str, commitment: str = "processed", program_ids: Sequence[str] = (PUMP_PROGRAM_ID,)) -> None:
        self.name, self.commitment, self.program_ids = name, commitment, list(program_ids)
        self.stats, self.fast_dedup_fn, self._stop = SourceStats(name=name, kind=self.kind), None, False

    def stop(self) -> None: self._stop = True

    async def run(self, out: "asyncio.Queue[Any]") -> None:
        backoff = 0.5
        while not self._stop:
            try:
                await self._session(out)
                backoff = 0.5
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                from pump_aegis.live_config import redact_url
                self.stats.last_error = f"{type(exc).__name__}: {redact_url(str(exc))[:160]}"
                log.warning("source %s disconnected: %s", self.name, self.stats.last_error)
            self.stats.connected = False
            if self._stop:
                break
            self.stats.reconnects += 1
            await asyncio.sleep(backoff)
            backoff = min(5.0, backoff * 1.8)

    async def _session(self, out: "asyncio.Queue[Any]") -> None: raise NotImplementedError

    def _emit(self, out: "asyncio.Queue[Any]", env: Any) -> None:
        self.stats.messages += 1
        self.stats.last_msg_mono = env.recv_mono
        try: out.put_nowait(env)
        except asyncio.QueueFull: self.stats.last_error = "queue_full_drop"

class WsLogsSource(BaseSource):
    kind = "ws_logs"

    def __init__(self, name: str, ws_url: str, commitment: str = "processed", program_ids: Sequence[str] = (PUMP_PROGRAM_ID,)) -> None:
        super().__init__(name, commitment, program_ids)
        self.ws_url = ws_url

    async def _session(self, out: "asyncio.Queue[Any]") -> None:
        async with websockets.connect(self.ws_url, ping_interval=10, ping_timeout=10, max_size=16 * 1024 * 1024) as ws:
            for i, pid in enumerate(self.program_ids):
                await ws.send(orjson.dumps({"jsonrpc": "2.0", "id": i + 1, "method": "logsSubscribe", "params": [{"mentions": [pid]}, {"commitment": self.commitment}]}).decode())
            self.stats.connected = True
            while not self._stop:
                raw = await asyncio.wait_for(ws.recv(), timeout=15.0)
                if self.fast_dedup_fn is not None:
                    rs = raw.decode("utf-8", errors="ignore") if isinstance(raw, (bytes, bytearray)) else raw
                    if (m := _FAST_SIG_RE.search(rs)) is not None and _FAST_ERR_NULL_RE.search(rs) and self.fast_dedup_fn(m.group(1)):
                        self.stats.messages += 1
                        self.stats.last_msg_mono = time.monotonic()
                        continue
                if (env := parse_logs_notification(raw, self.name)) is not None:
                    self._emit(out, env)

class HeliusTransactionSource(BaseSource):
    kind = "helius_tx"

    def __init__(self, name: str, ws_url: str, commitment: str = "processed", program_ids: Sequence[str] = (PUMP_PROGRAM_ID,)) -> None:
        super().__init__(name, commitment, program_ids)
        self.ws_url = ws_url

    async def _session(self, out: "asyncio.Queue[Any]") -> None:
        async with websockets.connect(self.ws_url, ping_interval=10, ping_timeout=10, max_size=32 * 1024 * 1024) as ws:
            await ws.send(orjson.dumps({"jsonrpc": "2.0", "id": 1, "method": "transactionSubscribe", "params": [{"accountInclude": self.program_ids, "failed": False, "vote": False}, {"commitment": self.commitment, "encoding": "jsonParsed", "transactionDetails": "full", "showRewards": False, "maxSupportedTransactionVersion": 1}]}).decode())
            self.stats.connected = True
            while not self._stop:
                if (env := parse_helius_tx_notification(await asyncio.wait_for(ws.recv(), timeout=15.0), self.name)) is not None:
                    self._emit(out, env)

def parse_helius_tx_notification(raw: str | bytes, source: str) -> Optional[Any]:
    if not (params := orjson.loads(raw).get("params")):
        return None
    res = params.get("result", {})
    tx = res.get("transaction", {})
    meta = tx.get("meta") or {}
    if meta.get("err") is not None:
        return None
    sig = str(res.get("signature") or "") or str(((tx.get("transaction") or {}).get("signatures") or [""])[0])
    return RawTxEnvelope(int(res.get("slot", 0)), sig, list(meta.get("logMessages") or []), int(meta["fee"]) if meta.get("fee") is not None else None, source, time.monotonic(), int(tx.get("blockTime") or 0), _parse_json_token_balances(meta.get("preTokenBalances")), _parse_json_token_balances(meta.get("postTokenBalances")))

class YellowstoneGrpcSource(BaseSource):
    kind = "yellowstone"
    _COMMITMENT = {"processed": 0, "confirmed": 1, "finalized": 2}

    def __init__(self, name: str, endpoint: str, x_token: str = "", commitment: str = "processed", program_ids: Sequence[str] = (PUMP_PROGRAM_ID,)) -> None:
        super().__init__(name, commitment, program_ids)
        self.endpoint, self.x_token = endpoint, x_token

    def _target(self) -> tuple[str, bool]:
        ep, secure = self.endpoint, not self.endpoint.startswith("http://")
        for pfx in ("https://", "http://", "grpc://", "grpcs://"):
            if ep.startswith(pfx):
                ep = ep[len(pfx):]
        ep = ep.rstrip("/")
        return (ep if ":" in ep else f"{ep}:{443 if secure else 80}"), secure

    async def _session(self, out: "asyncio.Queue[Any]") -> None:
        import grpc
        from pump_aegis.ingest.yellowstone import geyser_pb2, geyser_pb2_grpc
        target, secure = self._target()
        opts = [("grpc.max_receive_message_length", 64 * 1024 * 1024), ("grpc.keepalive_time_ms", 10_000), ("grpc.keepalive_timeout_ms", 5_000)]
        if secure:
            creds = grpc.ssl_channel_credentials()
            if self.x_token:
                tok = self.x_token
                creds = grpc.composite_channel_credentials(creds, grpc.metadata_call_credentials(lambda _c, cb: cb((("x-token", tok),), None)))
            channel = grpc.aio.secure_channel(target, creds, options=opts)
        else:
            channel = grpc.aio.insecure_channel(target, options=opts)
        req = geyser_pb2.SubscribeRequest()
        flt = req.transactions["pump"]
        flt.vote = flt.failed = False
        flt.account_include.extend(self.program_ids)
        req.commitment = self._COMMITMENT.get(self.commitment, 0)
        send_q: "asyncio.Queue[object]" = asyncio.Queue()
        await send_q.put(req)

        async def _reqs():
            while (it := await send_q.get()) is not None:
                yield it
        try:
            stream = geyser_pb2_grpc.GeyserStub(channel).Subscribe(_reqs(), metadata=(("x-token", self.x_token),) if (self.x_token and not secure) else None)
            self.stats.connected = True
            async for upd in stream:
                if self._stop:
                    break
                w = upd.WhichOneof("update_oneof")
                if w == "ping":
                    ping = geyser_pb2.SubscribeRequest()
                    ping.ping.id = 1
                    await send_q.put(ping)
                    self.stats.last_msg_mono = time.monotonic()
                elif w == "transaction" and (env := parse_yellowstone_tx_update(upd.transaction, self.name)) is not None:
                    self._emit(out, env)
        finally:
            await send_q.put(None)
            await channel.close()

def parse_yellowstone_tx_update(tx_upd: Any, source: str) -> Optional[Any]:
    info, meta = tx_upd.transaction, tx_upd.transaction.meta
    if meta.HasField("err") and len(meta.err.err) > 0:
        return None
    return RawTxEnvelope(int(tx_upd.slot), _b58_any(bytes(info.signature)), list(meta.log_messages), int(meta.fee), source, time.monotonic(), 0, _parse_json_token_balances(getattr(meta, "pre_token_balances", None)), _parse_json_token_balances(getattr(meta, "post_token_balances", None)))

def extract_stealth_spl_transfers(env: Any, decoded_events: Sequence[ChainEvent], block_time: int, seq_start: int, min_tokens_ui: float = 1_000_000.0) -> List[ChainEvent]:
    if not env.pre_token_balances and not env.post_token_balances:
        return []
    pre_map: Dict[Tuple[str, str], int] = {}
    post_map: Dict[Tuple[str, str], int] = {}
    mints_seen: set[str] = set()
    for b in env.pre_token_balances:
        if b.mint.endswith("pump"):
            pre_map[(b.mint, b.owner)] = pre_map.get((b.mint, b.owner), 0) + b.raw_amount
            mints_seen.add(b.mint)
    for b in env.post_token_balances:
        if b.mint.endswith("pump"):
            post_map[(b.mint, b.owner)] = post_map.get((b.mint, b.owner), 0) + b.raw_amount
            mints_seen.add(b.mint)
    if not mints_seen:
        return []
    swap_delta: Dict[Tuple[str, str], int] = {}
    skip_mints = {ev.mint for ev in decoded_events if ev.kind in (EventKind.MINT, EventKind.TRANSFER_OR_MIGRATION)}
    for ev in decoded_events:
        if ev.kind in (EventKind.BUY, EventKind.SELL) and ev.trader_wallet:
            ru = ev.raw_token_units or int(round(ev.token_amount_ui * 1e6))
            swap_delta[(ev.mint, ev.trader_wallet)] = swap_delta.get((ev.mint, ev.trader_wallet), 0) + (ru if ev.kind == EventKind.BUY else -ru)
    extra: List[ChainEvent] = []
    seq, gas = seq_start, (int(env.fee_lamports) if env.fee_lamports is not None else 5000)
    for mint in mints_seen - skip_mints:
        try: curve_owner = str(bonding_curve_pda(mint))
        except Exception: curve_owner = ""
        senders, receivers = [], []
        for (m, owner) in (pre_map.keys() | post_map.keys()):
            if m == mint and owner and owner != curve_owner:
                du = ((post_map.get((mint, owner), 0) - pre_map.get((mint, owner), 0)) - swap_delta.get((mint, owner), 0)) / 1e6
                if du <= -min_tokens_ui: senders.append((owner, -du))
                elif du >= min_tokens_ui: receivers.append((owner, du))
        if senders and receivers:
            primary = max(senders, key=lambda x: x[1])[0]
            for rcv, amt_ui in receivers:
                if rcv != primary:
                    seq += 1
                    extra.append(ChainEvent(mint=mint, kind=EventKind.TRANSFER_OR_MIGRATION, slot=env.slot, block_time=block_time, seq_order=seq, tx_sig=env.signature, token_amount_ui=amt_ui, raw_token_units=int(round(amt_ui * 1e6)), trader_wallet=primary, caller=primary, ori_sender=primary, receiver=rcv, gas_lamports=gas, source=env.source))
    return extra

class MultiSourceStream:
    def __init__(
        self, sources: Sequence[BaseSource], circuit_breaker: StreamCircuitBreaker, dedup_capacity: int = 50_000,
        queue_size: int = 50_000, stall_gap_sec: float = 2.0, on_gap: Optional[Callable[[Any], None]] = None,
        on_late_fee_events: Optional[Callable[[List[ChainEvent]], None]] = None,
    ) -> None:
        if not sources:
            raise ValueError("MultiSourceStream needs at least one source")
        self.sources = list(sources)
        self._src_by_name = {s.name: s for s in self.sources}
        self.cb, self._dedup_cap, self.stall_gap_sec = circuit_breaker, dedup_capacity, stall_gap_sec
        self._dedup_d: Dict[str, bool] = {}
        self._dedup_q: Deque[str] = deque()
        for s in self.sources:
            if s.kind == "ws_logs":
                s.fast_dedup_fn = self._fast_check_ws_duplicate
        self._queue: "asyncio.Queue[Any]" = asyncio.Queue(maxsize=queue_size)
        self.on_gap, self.on_late_fee_events = on_gap, on_late_fee_events
        self.gaps: List[Any] = []
        self._open_gap: Optional[Any] = None
        self.late_fee_enrichments = 0
        self._tasks: List[asyncio.Task] = []
        self._stop = False
        self._ingestor = _accel.StreamIngestor(self._dedup_d, self._dedup_q, {s.name: s.stats for s in self.sources}, self.cb, self._ingest_slow, dedup_capacity, float(stall_gap_sec), bool(self.cb._custom_clock))
        self.ingest_envelope = self._ingestor

    @property
    def decoded_events(self) -> int: return int(self._ingestor.decoded_events)
    @decoded_events.setter
    def decoded_events(self, v: int) -> None: self._ingestor.decoded_events = int(v)
    @property
    def duplicate_txs(self) -> int: return int(self._ingestor.duplicate_txs)
    @duplicate_txs.setter
    def duplicate_txs(self, v: int) -> None: self._ingestor.duplicate_txs = int(v)
    @property
    def _last_any_msg(self) -> float: return float(self._ingestor.last_any_msg)
    @_last_any_msg.setter
    def _last_any_msg(self, v: float) -> None: self._ingestor.last_any_msg = float(v)

    def stop(self) -> None:
        self._stop = True
        for s in self.sources: s.stop()
        for t in self._tasks: t.cancel()

    def snapshot(self) -> Dict[str, object]:
        return {"sources": [vars(s.stats) for s in self.sources], "decoded_events": self.decoded_events, "duplicate_txs": self.duplicate_txs, "late_fee_enrichments": self.late_fee_enrichments, "gaps": len(self.gaps), "in_gap": self._open_gap is not None, "queue_depth": self._queue.qsize()}

    def _close_gap(self, gap: Any, ended_mono: float) -> None:
        gap.ended_mono = ended_mono
        self.gaps.append(gap)
        self._open_gap = None
        self._ingestor.custom_clock = bool(self.cb._custom_clock)
        if self.on_gap is not None:
            self.on_gap(gap)

    def _check_gap(self, now: float) -> None:
        silent = (now - self._ingestor.last_any_msg) > self.stall_gap_sec
        if silent and self._open_gap is None:
            self._open_gap, self._ingestor.custom_clock = GapRecord(started_mono=self._ingestor.last_any_msg), True
            self.cb.mark_disconnected()
        elif not silent and self._open_gap is not None:
            self._close_gap(self._open_gap, now)

    def _touch_msg(self, now: float) -> None:
        if self._open_gap is not None:
            self._close_gap(self._open_gap, now)
        elif self._ingestor.has_msg and (now - self._ingestor.last_any_msg) > self.stall_gap_sec:
            self.cb.mark_disconnected()
            self._close_gap(GapRecord(started_mono=self._ingestor.last_any_msg), now)
        self._ingestor.has_msg, self._ingestor.last_any_msg = True, now
        self.cb.record_heartbeat()

    def _fast_check_ws_duplicate(self, sig: str) -> bool:
        if sig in self._dedup_d:
            self._ingestor.duplicate_txs += 1
            self._touch_msg(time.monotonic())
            return True
        return False

    def _ingest_slow(self, env: Any) -> List[ChainEvent]:
        self._touch_msg(env.recv_mono or time.monotonic())
        has_bal = bool(env.pre_token_balances or env.post_token_balances)
        has_full = (env.fee_lamports is not None) or has_bal
        btime, sig, seq, logs = env.block_time or int(time.time()), env.signature, int(self._ingestor.seq), env.logs
        if sig:
            if (had := self._dedup_d.get(sig)) is not None:
                self._ingestor.duplicate_txs += 1
                if has_full and not had:
                    self._dedup_d[sig] = True
                    self.late_fee_enrichments += 1
                    dl = decode_program_logs(logs, slot=env.slot, tx_sig=sig, gas_lamports=env.fee_lamports, fallback_block_time=btime, seq_start=seq, source=env.source)
                    if env.fee_lamports is not None and self.on_late_fee_events is not None and dl:
                        self.on_late_fee_events(dl)
                    if has_bal and (extra := extract_stealth_spl_transfers(env, dl, btime, seq + len(logs))):
                        self._ingestor.seq = seq + len(logs) + len(extra) + 1
                        self._ingestor.decoded_events += len(extra)
                        return extra
                return []
            self._dedup_d[sig] = has_full
            self._dedup_q.append(sig)
            if len(self._dedup_q) > self._dedup_cap:
                self._dedup_d.pop(self._dedup_q.popleft(), None)
        if (src_obj := self._src_by_name.get(env.source)) is not None:
            src_obj.stats.first_arrivals += 1
        events = decode_program_logs(logs, slot=env.slot, tx_sig=sig, gas_lamports=env.fee_lamports, fallback_block_time=btime, seq_start=seq, source=env.source)
        if has_bal and (extra := extract_stealth_spl_transfers(env, events, btime, seq + len(logs))):
            events.extend(extra)
            seq += len(extra)
        self._ingestor.seq = seq + len(logs) + 1
        self._ingestor.decoded_events += len(events)
        return events

    async def events(self) -> AsyncIterator[ChainEvent]:
        loop = asyncio.get_running_loop()
        self._tasks = [loop.create_task(s.run(self._queue)) for s in self.sources]
        try:
            while not self._stop:
                try: env = await asyncio.wait_for(self._queue.get(), timeout=0.5)
                except asyncio.TimeoutError:
                    self._check_gap(time.monotonic())
                    continue
                for ev in self._ingestor(env):
                    yield ev
        finally:
            self.stop()

def build_sources_from_config(stream_cfgs: Sequence[dict], commitment: str) -> List[BaseSource]:
    out: List[BaseSource] = []
    for sc in stream_cfgs:
        if not sc.get("enabled", True) or not sc.get("url"):
            continue
        kind, name, url, cm = sc.get("kind", "ws_logs"), sc.get("name", sc.get("kind", "ws_logs")), sc["url"], sc.get("commitment", commitment)
        if kind == "ws_logs": out.append(WsLogsSource(name, url, cm))
        elif kind == "helius_tx": out.append(HeliusTransactionSource(name, url, cm))
        elif kind == "yellowstone": out.append(YellowstoneGrpcSource(name, url, sc.get("x_token", ""), cm))
        else: raise ValueError(f"unknown stream source kind: {kind}")
    return out
