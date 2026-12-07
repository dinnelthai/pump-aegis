"""Provider-agnostic multi-source Pump.fun event ingestion.

Supported source kinds (mix & match in config, all race concurrently with signature de-duplication):

* ``ws_logs``      - standard Solana ``logsSubscribe`` (any RPC: Helius / Triton / QuickNode / Alchemy / public).
                     No tx fee in payload -> gas defaults to 5000 lamports unless enriched by a slower full-tx source.
* ``helius_tx``    - Helius enhanced ``transactionSubscribe`` (full tx + meta.fee + token balance deltas + logs).
* ``yellowstone``  - Yellowstone Dragon's Mouth gRPC (Triton / Helius LaserStream / QuickNode / Shyft ...),
                     full tx meta incl. fee & token balance deltas; lowest latency.

Every source produces ``RawTxEnvelope``; ``MultiSourceStream`` merges, de-duplicates by signature, decodes the
Anchor events once, enriches late-arriving tx fee metadata when ``ws_logs`` wins the race, drives the
circuit-breaker heartbeat and reports data gaps (all sources down).
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from dataclasses import dataclass, field
import json
import logging
import re
import time
from typing import Any, AsyncIterator, Callable, Dict, List, Optional, Sequence, Tuple

import websockets

from pump_aegis.chain.constants import bonding_curve_pda
from pump_aegis.ingest.pumpfun_decoder import b58encode_32, decode_program_logs
from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker
from pump_aegis.models import ChainEvent, EventKind

log = logging.getLogger("pump_aegis.ingest")

PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
_FAST_SIG_RE = re.compile(r'"signature"\s*:\s*"([1-9A-HJ-NP-Za-km-z]{64,96})"')
_FAST_ERR_NULL_RE = re.compile(r'"err"\s*:\s*null')


@dataclass(slots=True)
class TokenBalanceEntry:
    mint: str
    owner: str
    raw_amount: int


@dataclass(slots=True)
class RawTxEnvelope:
    slot: int
    signature: str
    logs: List[str]
    fee_lamports: Optional[int]
    source: str
    recv_mono: float
    block_time: int = 0
    pre_token_balances: List[TokenBalanceEntry] = field(default_factory=list)
    post_token_balances: List[TokenBalanceEntry] = field(default_factory=list)


@dataclass
class SourceStats:
    name: str
    kind: str
    connected: bool = False
    messages: int = 0
    first_arrivals: int = 0
    reconnects: int = 0
    last_msg_mono: float = 0.0
    last_error: str = ""


class BaseSource:
    kind = "base"

    def __init__(self, name: str, commitment: str = "processed", program_ids: Sequence[str] = (PUMP_PROGRAM_ID,)) -> None:
        self.name = name
        self.commitment = commitment
        self.program_ids = list(program_ids)
        self.stats = SourceStats(name=name, kind=self.kind)
        self.fast_dedup_fn: Optional[Callable[[str], bool]] = None
        self._stop = False

    def stop(self) -> None:
        self._stop = True

    async def run(self, out: "asyncio.Queue[RawTxEnvelope]") -> None:
        backoff = 0.5
        while not self._stop:
            try:
                await self._session(out)
                backoff = 0.5
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                from pump_aegis.live_config import redact_url

                self.stats.last_error = f"{type(exc).__name__}: {redact_url(str(exc))[:160]}"
                log.warning("source %s disconnected: %s", self.name, self.stats.last_error)
            self.stats.connected = False
            if self._stop:
                break
            self.stats.reconnects += 1
            await asyncio.sleep(backoff)
            backoff = min(5.0, backoff * 1.8)

    async def _session(self, out: "asyncio.Queue[RawTxEnvelope]") -> None:  # pragma: no cover - abstract
        raise NotImplementedError

    def _emit(self, out: "asyncio.Queue[RawTxEnvelope]", env: RawTxEnvelope) -> None:
        self.stats.messages += 1
        self.stats.last_msg_mono = env.recv_mono
        try:
            out.put_nowait(env)
        except asyncio.QueueFull:
            self.stats.last_error = "queue_full_drop"


class WsLogsSource(BaseSource):
    kind = "ws_logs"

    def __init__(self, name: str, ws_url: str, commitment: str = "processed", program_ids: Sequence[str] = (PUMP_PROGRAM_ID,)) -> None:
        super().__init__(name, commitment, program_ids)
        self.ws_url = ws_url

    async def _session(self, out: "asyncio.Queue[RawTxEnvelope]") -> None:
        async with websockets.connect(self.ws_url, ping_interval=10, ping_timeout=10, max_size=16 * 1024 * 1024) as ws:
            for i, pid in enumerate(self.program_ids):
                await ws.send(
                    json.dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": i + 1,
                            "method": "logsSubscribe",
                            "params": [{"mentions": [pid]}, {"commitment": self.commitment}],
                        }
                    )
                )
            self.stats.connected = True
            while not self._stop:
                raw = await asyncio.wait_for(ws.recv(), timeout=15.0)
                if self.fast_dedup_fn is not None:
                    raw_s = raw.decode("utf-8", errors="ignore") if isinstance(raw, (bytes, bytearray)) else raw
                    m_sig = _FAST_SIG_RE.search(raw_s)
                    if m_sig is not None and _FAST_ERR_NULL_RE.search(raw_s) and self.fast_dedup_fn(m_sig.group(1)):
                        self.stats.messages += 1
                        self.stats.last_msg_mono = time.monotonic()
                        continue
                env = parse_logs_notification(raw, self.name)
                if env is not None:
                    self._emit(out, env)


def parse_logs_notification(raw: str | bytes, source: str) -> Optional[RawTxEnvelope]:
    payload = json.loads(raw)
    params = payload.get("params")
    if not params:
        return None
    res = params.get("result", {})
    val = res.get("value", {})
    if val.get("err") is not None:
        return None
    return RawTxEnvelope(
        slot=int(res.get("context", {}).get("slot", 0)),
        signature=str(val.get("signature") or ""),
        logs=list(val.get("logs") or []),
        fee_lamports=None,
        source=source,
        recv_mono=time.monotonic(),
    )


def _parse_json_token_balances(items: Any) -> List[TokenBalanceEntry]:
    out: List[TokenBalanceEntry] = []
    for e in items or []:
        mint = str(e.get("mint") or "")
        owner = str(e.get("owner") or "")
        amt_str = (e.get("uiTokenAmount") or {}).get("amount")
        if mint and owner and amt_str is not None:
            try:
                out.append(TokenBalanceEntry(mint=mint, owner=owner, raw_amount=int(amt_str)))
            except ValueError:
                pass
    return out


class HeliusTransactionSource(BaseSource):
    kind = "helius_tx"

    def __init__(self, name: str, ws_url: str, commitment: str = "processed", program_ids: Sequence[str] = (PUMP_PROGRAM_ID,)) -> None:
        super().__init__(name, commitment, program_ids)
        self.ws_url = ws_url

    async def _session(self, out: "asyncio.Queue[RawTxEnvelope]") -> None:
        async with websockets.connect(self.ws_url, ping_interval=10, ping_timeout=10, max_size=32 * 1024 * 1024) as ws:
            await ws.send(
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "transactionSubscribe",
                        "params": [
                            {"accountInclude": self.program_ids, "failed": False, "vote": False},
                            {
                                "commitment": self.commitment,
                                "encoding": "jsonParsed",
                                "transactionDetails": "full",
                                "showRewards": False,
                                "maxSupportedTransactionVersion": 1,
                            },
                        ],
                    }
                )
            )
            self.stats.connected = True
            while not self._stop:
                raw = await asyncio.wait_for(ws.recv(), timeout=15.0)
                env = parse_helius_tx_notification(raw, self.name)
                if env is not None:
                    self._emit(out, env)


def parse_helius_tx_notification(raw: str | bytes, source: str) -> Optional[RawTxEnvelope]:
    payload = json.loads(raw)
    params = payload.get("params")
    if not params:
        return None
    res = params.get("result", {})
    tx = res.get("transaction", {})
    meta = tx.get("meta") or {}
    if meta.get("err") is not None:
        return None
    sig = str(res.get("signature") or "")
    if not sig:
        sigs = (tx.get("transaction") or {}).get("signatures") or []
        sig = str(sigs[0]) if sigs else ""
    return RawTxEnvelope(
        slot=int(res.get("slot", 0)),
        signature=sig,
        logs=list(meta.get("logMessages") or []),
        fee_lamports=int(meta["fee"]) if meta.get("fee") is not None else None,
        source=source,
        recv_mono=time.monotonic(),
        block_time=int(tx.get("blockTime") or 0),
        pre_token_balances=_parse_json_token_balances(meta.get("preTokenBalances")),
        post_token_balances=_parse_json_token_balances(meta.get("postTokenBalances")),
    )


class YellowstoneGrpcSource(BaseSource):
    kind = "yellowstone"

    _COMMITMENT = {"processed": 0, "confirmed": 1, "finalized": 2}

    def __init__(
        self,
        name: str,
        endpoint: str,
        x_token: str = "",
        commitment: str = "processed",
        program_ids: Sequence[str] = (PUMP_PROGRAM_ID,),
    ) -> None:
        super().__init__(name, commitment, program_ids)
        self.endpoint = endpoint
        self.x_token = x_token

    def _target(self) -> tuple[str, bool]:
        ep = self.endpoint
        secure = not ep.startswith("http://")
        for prefix in ("https://", "http://", "grpc://", "grpcs://"):
            if ep.startswith(prefix):
                ep = ep[len(prefix) :]
        ep = ep.rstrip("/")
        if ":" not in ep:
            ep += ":443" if secure else ":80"
        return ep, secure

    async def _session(self, out: "asyncio.Queue[RawTxEnvelope]") -> None:
        import grpc  # local import: optional dependency

        from pump_aegis.ingest.yellowstone import geyser_pb2, geyser_pb2_grpc

        target, secure = self._target()
        opts = [
            ("grpc.max_receive_message_length", 64 * 1024 * 1024),
            ("grpc.keepalive_time_ms", 10_000),
            ("grpc.keepalive_timeout_ms", 5_000),
        ]
        if secure:
            creds = grpc.ssl_channel_credentials()
            if self.x_token:
                tok = self.x_token
                call_creds = grpc.metadata_call_credentials(lambda _ctx, cb: cb((("x-token", tok),), None))
                creds = grpc.composite_channel_credentials(creds, call_creds)
            channel = grpc.aio.secure_channel(target, creds, options=opts)
        else:
            channel = grpc.aio.insecure_channel(target, options=opts)
        metadata = (("x-token", self.x_token),) if (self.x_token and not secure) else None

        req = geyser_pb2.SubscribeRequest()
        flt = req.transactions["pump"]
        flt.vote = False
        flt.failed = False
        flt.account_include.extend(self.program_ids)
        req.commitment = self._COMMITMENT.get(self.commitment, 0)

        send_q: "asyncio.Queue[object]" = asyncio.Queue()
        await send_q.put(req)

        async def _requests():  # type: ignore[no-untyped-def]
            while True:
                item = await send_q.get()
                if item is None:
                    return
                yield item

        try:
            stub = geyser_pb2_grpc.GeyserStub(channel)
            stream = stub.Subscribe(_requests(), metadata=metadata)
            self.stats.connected = True
            async for upd in stream:
                if self._stop:
                    break
                which = upd.WhichOneof("update_oneof")
                if which == "ping":
                    ping = geyser_pb2.SubscribeRequest()
                    ping.ping.id = 1
                    await send_q.put(ping)
                    self.stats.last_msg_mono = time.monotonic()
                    continue
                if which != "transaction":
                    continue
                env = parse_yellowstone_tx_update(upd.transaction, self.name)
                if env is not None:
                    self._emit(out, env)
        finally:
            await send_q.put(None)
            await channel.close()


def _parse_proto_token_balances(items: Any) -> List[TokenBalanceEntry]:
    out: List[TokenBalanceEntry] = []
    for tb in items or []:
        mint = str(getattr(tb, "mint", "") or "")
        owner = str(getattr(tb, "owner", "") or "")
        ui_amt = getattr(tb, "ui_token_amount", None)
        amt_str = getattr(ui_amt, "amount", None) if ui_amt is not None else None
        if mint and owner and amt_str:
            try:
                out.append(TokenBalanceEntry(mint=mint, owner=owner, raw_amount=int(amt_str)))
            except ValueError:
                pass
    return out


def parse_yellowstone_tx_update(tx_upd, source: str) -> Optional[RawTxEnvelope]:  # type: ignore[no-untyped-def]
    info = tx_upd.transaction
    meta = info.meta
    if meta.HasField("err") and len(meta.err.err) > 0:
        return None
    sig_bytes = bytes(info.signature)
    return RawTxEnvelope(
        slot=int(tx_upd.slot),
        signature=_b58_any(sig_bytes),
        logs=list(meta.log_messages),
        fee_lamports=int(meta.fee),
        source=source,
        recv_mono=time.monotonic(),
        pre_token_balances=_parse_proto_token_balances(getattr(meta, "pre_token_balances", None)),
        post_token_balances=_parse_proto_token_balances(getattr(meta, "post_token_balances", None)),
    )


def extract_stealth_spl_transfers(
    env: RawTxEnvelope,
    decoded_events: Sequence[ChainEvent],
    block_time: int,
    seq_start: int,
    min_tokens_ui: float = 1_000_000.0,
) -> List[ChainEvent]:
    """Detect wallet-to-wallet SPL transfers (>= 1M UI tokens) inside full-meta envelopes (`helius_tx` / `yellowstone`)."""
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

    # Account for tokens legitimately explained by decoded TradeEvent / CreateEvent / CompleteEvent in the same tx
    traded_wallets_by_mint: Dict[str, set[str]] = {}
    has_migration_or_mint: set[str] = set()
    for ev in decoded_events:
        if ev.kind in (EventKind.MINT, EventKind.TRANSFER_OR_MIGRATION):
            has_migration_or_mint.add(ev.mint)
        elif ev.kind in (EventKind.BUY, EventKind.SELL) and ev.trader_wallet:
            traded_wallets_by_mint.setdefault(ev.mint, set()).add(ev.trader_wallet)

    extra: List[ChainEvent] = []
    seq = seq_start
    gas = int(env.fee_lamports) if env.fee_lamports is not None else 5000
    for mint in mints_seen:
        if mint in has_migration_or_mint:
            continue
        try:
            curve_owner = str(bonding_curve_pda(mint))
        except Exception:  # noqa: BLE001
            curve_owner = ""
        traded = traded_wallets_by_mint.get(mint, set())
        senders: List[Tuple[str, float]] = []
        receivers: List[Tuple[str, float]] = []
        owners = {o for (m, o) in pre_map.keys() | post_map.keys() if m == mint}
        for owner in owners:
            if not owner or owner == curve_owner or owner in traded:
                continue
            delta_ui = (post_map.get((mint, owner), 0) - pre_map.get((mint, owner), 0)) / 1_000_000.0
            if delta_ui <= -min_tokens_ui:
                senders.append((owner, -delta_ui))
            elif delta_ui >= min_tokens_ui:
                receivers.append((owner, delta_ui))
        if senders and receivers:
            primary_sender = max(senders, key=lambda x: x[1])[0]
            for rcv, amt_ui in receivers:
                if rcv == primary_sender:
                    continue
                seq += 1
                extra.append(
                    ChainEvent(
                        mint=mint,
                        kind=EventKind.TRANSFER_OR_MIGRATION,
                        slot=env.slot,
                        block_time=block_time,
                        seq_order=seq,
                        tx_sig=env.signature,
                        token_amount_ui=amt_ui,
                        raw_token_units=int(round(amt_ui * 1_000_000.0)),
                        trader_wallet=primary_sender,
                        caller=primary_sender,
                        ori_sender=primary_sender,
                        receiver=rcv,
                        gas_lamports=gas,
                        source=env.source,
                    )
                )
    return extra


def _b58_any(raw: bytes) -> str:
    if len(raw) == 32:
        return b58encode_32(raw)
    alphabet = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    n = int.from_bytes(raw, "big")
    chars = bytearray()
    while n > 0:
        n, rem = divmod(n, 58)
        chars.append(alphabet[rem])
    pad = len(raw) - len(raw.lstrip(b"\x00"))
    return (b"1" * pad + chars[::-1]).decode("ascii")


class _SigLru:
    """Bounded signature deduplicator tracking whether full tx metadata (`fee_lamports`) has been observed."""

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity
        self._d: "OrderedDict[str, bool]" = OrderedDict()

    def check_or_record(self, sig: str, has_full_meta: bool) -> Tuple[bool, bool]:
        """Return `(already_seen, newly_enriched_with_meta)`."""
        if sig in self._d:
            had_meta = self._d[sig]
            self._d.move_to_end(sig)
            if has_full_meta and not had_meta:
                self._d[sig] = True
                return True, True
            return True, False
        self._d[sig] = has_full_meta
        if len(self._d) > self.capacity:
            self._d.popitem(last=False)
        return False, False


@dataclass
class GapRecord:
    started_mono: float
    ended_mono: float = 0.0
    started_wall: float = field(default_factory=time.time)


class MultiSourceStream:
    """Race N heterogeneous sources, dedup by tx signature, decode once, and drive stream health."""

    def __init__(
        self,
        sources: Sequence[BaseSource],
        circuit_breaker: StreamCircuitBreaker,
        dedup_capacity: int = 50_000,
        queue_size: int = 50_000,
        stall_gap_sec: float = 2.0,
        on_gap: Optional[Callable[[GapRecord], None]] = None,
        on_late_fee_events: Optional[Callable[[List[ChainEvent]], None]] = None,
    ) -> None:
        if not sources:
            raise ValueError("MultiSourceStream needs at least one source")
        self.sources = list(sources)
        self.cb = circuit_breaker
        self._dedup = _SigLru(dedup_capacity)
        for s in self.sources:
            if s.kind == "ws_logs":
                s.fast_dedup_fn = self._fast_check_ws_duplicate
        self._queue: "asyncio.Queue[RawTxEnvelope]" = asyncio.Queue(maxsize=queue_size)
        self.stall_gap_sec = stall_gap_sec
        self.on_gap = on_gap
        self.on_late_fee_events = on_late_fee_events
        self.gaps: List[GapRecord] = []
        self._open_gap: Optional[GapRecord] = None
        self._last_any_msg = time.monotonic()
        self.decoded_events = 0
        self.duplicate_txs = 0
        self.late_fee_enrichments = 0
        self._seq = 0
        self._tasks: List[asyncio.Task] = []
        self._stop = False

    def stop(self) -> None:
        self._stop = True
        for s in self.sources:
            s.stop()
        for t in self._tasks:
            t.cancel()

    def snapshot(self) -> Dict[str, object]:
        return {
            "sources": [vars(s.stats) for s in self.sources],
            "decoded_events": self.decoded_events,
            "duplicate_txs": self.duplicate_txs,
            "late_fee_enrichments": self.late_fee_enrichments,
            "gaps": len(self.gaps),
            "in_gap": self._open_gap is not None,
            "queue_depth": self._queue.qsize(),
        }

    def _check_gap(self, now: float) -> None:
        silent = (now - self._last_any_msg) > self.stall_gap_sec
        if silent and self._open_gap is None:
            self._open_gap = GapRecord(started_mono=self._last_any_msg)
            self.cb.mark_disconnected()
        elif not silent and self._open_gap is not None:
            self._open_gap.ended_mono = now
            self.gaps.append(self._open_gap)
            gap = self._open_gap
            self._open_gap = None
            if self.on_gap is not None:
                self.on_gap(gap)

    def _fast_check_ws_duplicate(self, sig: str) -> bool:
        """Short-circuit duplicate `ws_logs` JSON payloads before full `json.loads` & queue allocation."""
        if sig in self._dedup._d:
            self.duplicate_txs += 1
            now = time.monotonic()
            self._last_any_msg = now
            self.cb.record_heartbeat()
            return True
        return False

    def ingest_envelope(self, env: RawTxEnvelope) -> List[ChainEvent]:
        """Synchronous dedup + decode (exposed for tests and replays of captured envelopes)."""
        now = env.recv_mono or time.monotonic()
        self._last_any_msg = now
        self.cb.record_heartbeat()
        self._check_gap(now)
        has_full_meta = (env.fee_lamports is not None) or bool(env.pre_token_balances or env.post_token_balances)
        btime = env.block_time or int(time.time())

        if env.signature:
            seen, newly_enriched = self._dedup.check_or_record(env.signature, has_full_meta)
            if seen:
                self.duplicate_txs += 1
                if newly_enriched:
                    self.late_fee_enrichments += 1
                    decoded_late = decode_program_logs(
                        env.logs,
                        slot=env.slot,
                        tx_sig=env.signature,
                        gas_lamports=env.fee_lamports,
                        fallback_block_time=btime,
                        seq_start=self._seq,
                        source=env.source,
                    )
                    if env.fee_lamports is not None and self.on_late_fee_events is not None and decoded_late:
                        self.on_late_fee_events(decoded_late)
                    extra_spl = extract_stealth_spl_transfers(env, decoded_late, btime, self._seq + len(env.logs))
                    if extra_spl:
                        self._seq += len(env.logs) + len(extra_spl) + 1
                        self.decoded_events += len(extra_spl)
                        return extra_spl
                return []

        for s in self.sources:
            if s.name == env.source:
                s.stats.first_arrivals += 1
                break
        events = decode_program_logs(
            env.logs,
            slot=env.slot,
            tx_sig=env.signature,
            gas_lamports=env.fee_lamports,
            fallback_block_time=btime,
            seq_start=self._seq,
            source=env.source,
        )
        extra_spl = extract_stealth_spl_transfers(env, events, btime, self._seq + len(env.logs))
        if extra_spl:
            events.extend(extra_spl)
        self._seq += len(env.logs) + len(extra_spl) + 1
        self.decoded_events += len(events)
        return events

    async def events(self) -> AsyncIterator[ChainEvent]:
        loop = asyncio.get_running_loop()
        self._tasks = [loop.create_task(s.run(self._queue)) for s in self.sources]
        try:
            while not self._stop:
                try:
                    env = await asyncio.wait_for(self._queue.get(), timeout=0.5)
                except asyncio.TimeoutError:
                    self._check_gap(time.monotonic())
                    continue
                for ev in self.ingest_envelope(env):
                    yield ev
        finally:
            self.stop()


def build_sources_from_config(stream_cfgs: Sequence[dict], commitment: str) -> List[BaseSource]:
    out: List[BaseSource] = []
    for sc in stream_cfgs:
        if not sc.get("enabled", True):
            continue
        kind = sc.get("kind", "ws_logs")
        name = sc.get("name", kind)
        url = sc.get("url", "")
        if not url:
            continue
        cm = sc.get("commitment", commitment)
        if kind == "ws_logs":
            out.append(WsLogsSource(name, url, cm))
        elif kind == "helius_tx":
            out.append(HeliusTransactionSource(name, url, cm))
        elif kind == "yellowstone":
            out.append(YellowstoneGrpcSource(name, url, sc.get("x_token", ""), cm))
        else:
            raise ValueError(f"unknown stream source kind: {kind}")
    return out
