"""Regression tests for Audit Hardening (P0/P1/P2):
- CPI call-stack verification against spoofed `Program data:` Anchor events
- `PENDING_BUY` in-flight insider dump / zero-buy dump race -> immediate 0ms emergency exit on fill
- `tx_body_unavailable` confirmed sell balance-delta reconciliation & non-zero fallback proceeds (no fake -100% breaker trip)
- `MultiRpcClient` transient JSON-RPC error failover (`-32005` / `-32429` / lagging blockhash) without corrupting rank
- `Helius Sender` + `Jito` dual/dedicated tip account routing & non-urgent `max_tip_bps_of_order` cap
- Multi-source `ws_logs` vs `yellowstone`/`helius_tx` late fee backfill & stealth SPL transfer extraction
- FastAPI control endpoint `X-Aegis-Token` / Bearer auth, cross-origin CSRF block, and XSS escaping in `web/index.html`
- Non-blocking `sweep_dormant_pools_async` Louvain offload & bounded LRU caches
"""

from __future__ import annotations

import asyncio
import base64
import json
from pathlib import Path
import struct
from typing import Any, Dict, List

from fastapi.testclient import TestClient
from solders.hash import Hash
from solders.keypair import Keypair
from solders.pubkey import Pubkey
from solders.transaction import VersionedTransaction

from pump_aegis.chain.constants import (
    DEFAULT_HELIUS_TIP_ACCOUNTS,
    DEFAULT_JITO_TIP_ACCOUNTS,
    PUMP_PROGRAM,
    TOKEN_PROGRAM,
)
from pump_aegis.chain.rpc_client import BlockhashCache, MultiRpcClient, RpcEndpoint, RpcError
from pump_aegis.config import StrategyConfig
from pump_aegis.engine import PumpAegisEngine
from pump_aegis.execution.live_trader import LiveTrader
from pump_aegis.execution.order_executor import OrderResult, PumpOrderExecutor, TxBroadcaster
from pump_aegis.ingest.live_sources import (
    HeliusTransactionSource,
    MultiSourceStream,
    RawTxEnvelope,
    TokenBalanceEntry,
    WsLogsSource,
)
from pump_aegis.ingest.pumpfun_decoder import (
    ANCHOR_DISC_CREATE_EVENT,
    ANCHOR_DISC_TRADE_EVENT,
    PurePumpScopeGuard,
    decode_program_logs,
)
from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker
from pump_aegis.live_config import ExecutionCfg, LiveConfig, RiskCfg, SenderCfg, SenderSettings
from pump_aegis.models import ChainEvent, EventKind, PositionLifecycleState
from pump_aegis.risk.risk_manager import RiskManager
from pump_aegis.server import create_signal_app
from pump_aegis.state.persistence import TradeStore
from pump_aegis.state.reputation_store import ReputationStore
from pump_aegis.state.token_live_state import TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine

from tests.test_live_trader import MINT, WALLET, FakeExecutor, _card, _setup


def _borsh_str(s: str) -> bytes:
    b = s.encode()
    return struct.pack("<I", len(b)) + b


def _trade_payload(mint: str, user: Pubkey, is_buy: bool, sol_lamports: int, tok_raw: int) -> str:
    raw = (
        ANCHOR_DISC_TRADE_EVENT
        + bytes(Pubkey.from_string(mint))
        + struct.pack("<QQB", sol_lamports, tok_raw, int(is_buy))
        + bytes(user)
        + struct.pack("<q4Q", 1_765_000_500, 35_000_000_000, 950_000_000_000_000, 5_000_000_000, 680_000_000_000_000)
    )
    return base64.b64encode(raw).decode()


def _create_payload(mint: str, dev: Pubkey) -> str:
    mint_pk = Pubkey.from_string(mint)
    raw = (
        ANCHOR_DISC_CREATE_EVENT
        + _borsh_str("Fake")
        + _borsh_str("FAKE")
        + _borsh_str("https://x/m.json")
        + bytes(mint_pk)
        + bytes(mint_pk)
        + bytes(dev)
        + bytes(dev)
        + struct.pack("<qQQQQ", 1_765_000_500, 1_073_000_000_000_000, 30_000_000_000, 793_100_000_000_000, 1_000_000_000_000_000)
    )
    return base64.b64encode(raw).decode()


def test_cpi_call_stack_blocks_spoofed_program_data_and_allows_router_cpi() -> None:
    """P0: Malicious contract mentioning Pump.fun in accounts cannot spoof CreateEvent/TradeEvent via sol_log_data."""
    attacker = Keypair().pubkey()
    evil_prog = "EviL111111111111111111111111111111111111111"
    router_prog = "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4"
    pump_prog = str(PUMP_PROGRAM)

    spoof_logs = [
        f"Program {evil_prog} invoke [1]",
        "Program log: Instruction: SpoofPumpSignals",
        f"Program data: {_create_payload(MINT, attacker)}",
        f"Program data: {_trade_payload(MINT, attacker, True, 8_000_000_000, 200_000_000_000_000)}",
        f"Program {evil_prog} success",
    ]
    assert decode_program_logs(spoof_logs, slot=500) == []

    # Mixed tx: legitimate router CPI into Pump.fun (accepted) followed by outer spoofed event after Pump.fun exits (blocked)
    legit_buyer = Keypair().pubkey()
    mixed_logs = [
        f"Program {router_prog} invoke [1]",
        f"Program {pump_prog} invoke [2]",
        f"Program {pump_prog} invoke [3]",  # emit_cpi! self-invocation
        f"Program data: {_trade_payload(MINT, legit_buyer, True, 1_500_000_000, 40_000_000_000_000)}",
        f"Program {pump_prog} success",
        f"Program {pump_prog} success",
        # Outer router/attacker tries to inject a fake dump after Pump.fun frame popped:
        f"Program data: {_trade_payload(MINT, attacker, False, 9_000_000_000, 250_000_000_000_000)}",
        f"Program {router_prog} success",
    ]
    evs = decode_program_logs(mixed_logs, slot=501)
    assert len(evs) == 1
    assert evs[0].kind == EventKind.BUY and evs[0].trader_wallet == str(legit_buyer)


def test_pending_buy_insider_dump_race_triggers_immediate_emergency_exit(tmp_path: Path) -> None:
    """P0: Insider first-sell arriving while `_run_buy` is awaiting confirmation MUST fire 0ms emergency sell upon fill."""
    _cfg, _store, _risk, _ex, trader, st = _setup(tmp_path)
    dev_wallet = "DevWallet1111111111111111111111111111111111"
    # Seed insider Slot-0 holding so a sudden sell >= 0.30 SOL triggers `insider_sell_just_fired`
    st.apply_event(
        ChainEvent(
            mint=MINT,
            kind=EventKind.BUY,
            slot=100,
            block_time=1_960,
            sol_amount=3.0,
            token_amount_ui=90_000_000.0,
            trader_wallet=dev_wallet,
        )
    )

    buy_gate = asyncio.Event()

    class SlowBuyExecutor(FakeExecutor):
        def __init__(self) -> None:
            super().__init__()
            self.fail_first_sell = False

        async def buy(self, mint: str, spend: int, min_tokens: int, token_program: str, priority_fee_lamports=None) -> OrderResult:
            await buy_gate.wait()
            return await super().buy(mint, spend, min_tokens, token_program, priority_fee_lamports)

    slow_ex = SlowBuyExecutor()
    trader.executor = slow_ex  # type: ignore[assignment]

    async def scenario() -> None:
        pos = trader.on_bot_signal(_card(MINT, st.last_price_sol_per_m), st)
        assert pos is not None and MINT in trader._pending_buys
        await asyncio.sleep(0)  # let `_run_buy` suspend on `buy_gate`

        # Insider dumps 1.2 SOL while buy tx is still in-flight!
        dump_tick = st.apply_event(
            ChainEvent(
                mint=MINT,
                kind=EventKind.SELL,
                slot=151,
                block_time=1_991,
                sol_amount=1.2,
                token_amount_ui=35_000_000.0,
                trader_wallet=dev_wallet,
            )
        )
        assert dump_tick.insider_sell_just_fired is True
        trader.on_tick(st, dump_tick, 151, 1_991)
        assert MINT in trader._pending_emergency_notes

        # Buy confirms on-chain -> must IMMEDIATELY fire emergency sell without waiting for any future tick!
        buy_gate.set()
        await trader.drain()

    asyncio.run(scenario())
    sell_calls = [c for c in slow_ex.calls if c["side"] == "SELL"]
    assert len(sell_calls) == 1
    assert MINT not in trader.active_positions and len(trader.closed_positions) == 1
    assert trader.closed_positions[0].exit_reason == "EXIT_ALL_EMERGENCY"


def test_tx_body_unavailable_reconciles_balance_and_avoids_fake_loss_breaker(tmp_path: Path) -> None:
    """P0: Confirmed sell with `tx_body_unavailable` must reconcile wallet balance / estimate proceeds, never -100% loss."""
    bh = str(Hash.new_unique())
    balances = [2_000_000_000, 2_145_000_000]  # +0.145 SOL net proceeds on sell

    async def transport(_url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        m = payload["method"]
        if m == "getBalance":
            return {"result": {"value": balances.pop(0) if len(balances) > 1 else balances[0]}}
        if m == "getLatestBlockhash":
            return {"result": {"value": {"blockhash": bh, "lastValidBlockHeight": 999}}}
        if m == "sendTransaction":
            tx = VersionedTransaction.from_bytes(base64.b64decode(payload["params"][0]))
            return {"result": str(tx.signatures[0])}
        if m == "getSignatureStatuses":
            return {"result": {"value": [{"slot": 12, "confirmationStatus": "confirmed", "err": None}]}}
        if m == "getTransaction":
            return {"result": None}  # Simulate lagging archive RPC
        raise AssertionError(m)

    rpc = MultiRpcClient([RpcEndpoint("r1", "https://rpc.local", send=True)], transport=transport)
    ex = PumpOrderExecutor(WALLET, rpc, TxBroadcaster([], rpc=rpc, transport=transport), BlockhashCache(rpc), ExecutionCfg(), SenderSettings(confirm_poll_ms=1))

    async def check_exec() -> OrderResult:
        await ex.refresh_balance()
        assert ex.balance_lamports == 2_000_000_000
        # Patch sleep inside order_executor for instant test run
        orig_sleep = asyncio.sleep
        asyncio.sleep = lambda _d: orig_sleep(0)  # type: ignore[assignment]
        try:
            return await ex.sell_curve(MINT, 3_500_000_000_000, 100_000_000, str(TOKEN_PROGRAM), 50_000, close_ata=True)
        finally:
            asyncio.sleep = orig_sleep  # type: ignore[assignment]

    res = asyncio.run(check_exec())
    assert res.ok and res.error == "tx_body_unavailable"
    assert res.lamports_delta == 145_000_000  # Reconciled from wallet balance delta!

    # Even if pre-balance was unknown (`lamports_delta == 0`), LiveTrader estimates proceeds from ref_price rather than 0:
    rcfg = RiskCfg(daily_loss_limit_sol=0.05, kill_switch_file=str(tmp_path / "K"))
    _cfg, _store, risk, fake_ex, trader, st = _setup(tmp_path, rcfg)

    class LaggingSellExecutor(FakeExecutor):
        async def sell_curve(self, mint, tokens, min_out, token_program, priority_fee_lamports, urgent=False, close_ata=False) -> OrderResult:
            self.held = 0
            return OrderResult(True, "CONFIRMED", "SELL", "CURVE", sig="LAGS1", slot=220, lamports_delta=0, token_delta_raw=0, error="tx_body_unavailable")

    trader.executor = LaggingSellExecutor()  # type: ignore[assignment]

    async def run_trade() -> None:
        trader.on_bot_signal(_card(MINT, st.last_price_sol_per_m), st)
        await trader.drain()
        tick = st.apply_event(ChainEvent(mint=MINT, kind=EventKind.BUY, slot=215, block_time=2_015, sol_amount=1.0, token_amount_ui=18_000_000.0, trader_wallet="BuyerPump1111111111111111111111111111111111"))
        trader.on_tick(st, tick, 215, 2_015)
        await trader.drain()

    asyncio.run(run_trade())
    closed = trader.closed_positions[0]
    assert closed.proceeds_lamports > 150_000_000
    assert closed.realized_net_sol > 0.04
    assert risk.daily_net_sol > 0.04  # Daily loss breaker NOT tripped!


def test_multirpc_fails_over_on_rate_limit_and_behind_json_errors() -> None:
    """P1: HTTP 200 JSON-RPC `-32005` / `-32429` errors must increment failures and fail over to healthy backup RPC."""
    calls: List[str] = []

    async def transport(url: str, _payload: Dict[str, Any]) -> Dict[str, Any]:
        calls.append(url)
        if "bad1" in url:
            return {"jsonrpc": "2.0", "id": 1, "error": {"code": -32005, "message": "Node is behind by 142 slots"}}
        if "bad2" in url:
            return {"jsonrpc": "2.0", "id": 1, "error": {"code": -32429, "message": "Too many requests - rate limit"}}
        return {"jsonrpc": "2.0", "id": 1, "result": 987654}

    ep1 = RpcEndpoint("bad1", "https://bad1.local", ewma_latency_ms=10.0)
    ep2 = RpcEndpoint("bad2", "https://bad2.local", ewma_latency_ms=20.0)
    ep3 = RpcEndpoint("good", "https://good.local", ewma_latency_ms=120.0)
    rpc = MultiRpcClient([ep1, ep2, ep3], transport=transport)

    slot = asyncio.run(rpc.get_slot())
    assert slot == 987654
    assert calls == ["https://bad1.local", "https://bad2.local", "https://good.local"]
    assert ep1.consecutive_failures == 1 and ep2.consecutive_failures == 1 and ep3.consecutive_failures == 0
    # Next call MUST rank `good` first because `bad1` and `bad2` have `consecutive_failures == 1`!
    calls.clear()
    assert asyncio.run(rpc.get_slot()) == 987654
    assert calls == ["https://good.local"]

    # Deterministic `could not find account` on getTokenAccountBalance still returns None immediately without failover spam
    calls.clear()

    async def missing_ata_transport(url: str, _payload: Dict[str, Any]) -> Dict[str, Any]:
        calls.append(url)
        return {"jsonrpc": "2.0", "id": 1, "error": {"code": -32602, "message": "Invalid param: could not find account"}}

    rpc_ata = MultiRpcClient([RpcEndpoint("a", "https://a.local"), RpcEndpoint("b", "https://b.local")], transport=missing_ata_transport)
    assert asyncio.run(rpc_ata.get_token_account_balance_raw(str(WALLET.pubkey()))) is None
    assert len(calls) == 1
    try:
        asyncio.run(MultiRpcClient([RpcEndpoint("x", "https://x.local")], transport=lambda _u, _p: asyncio.sleep(0, {"error": {"code": -32600, "message": "Invalid Request"}})).get_slot())
        raise AssertionError("expected RpcError")
    except RpcError:
        pass


def test_helius_sender_and_dual_jito_tip_routing_plus_bps_cap() -> None:
    """P1: `helius_sender` uses Helius tip accounts; dual Jito+Helius splits tip across both; `max_tip_bps_of_order` caps non-urgent tips."""
    bh = str(Hash.new_unique())
    captured: List[VersionedTransaction] = []

    async def transport(_url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        m = payload["method"]
        if m == "getLatestBlockhash":
            return {"result": {"value": {"blockhash": bh, "lastValidBlockHeight": 500}}}
        if m == "sendTransaction":
            tx = VersionedTransaction.from_bytes(base64.b64decode(payload["params"][0]))
            captured.append(tx)
            return {"result": str(tx.signatures[0])}
        if m == "getSignatureStatuses":
            return {"result": {"value": [{"slot": 1, "confirmationStatus": "confirmed", "err": None}]}}
        if m == "getTransaction":
            return {"result": {"slot": 1, "blockTime": 1, "transaction": {"message": {"accountKeys": [str(WALLET.pubkey())]}}, "meta": {"err": None, "preBalances": [1_000_000_000], "postBalances": [900_000_000], "preTokenBalances": [], "postTokenBalances": [{"mint": MINT, "owner": str(WALLET.pubkey()), "uiTokenAmount": {"amount": "1000000"}}], "logMessages": []}}}
        raise AssertionError(m)

    rpc = MultiRpcClient([RpcEndpoint("r", "https://rpc.local", send=False)], transport=transport)
    # 1. Helius-only sender with 150 bps cap on 0.05 SOL buy (50_000_000 * 150 // 10_000 = 750_000 < 1_000_000)
    bc_helius = TxBroadcaster([SenderCfg("helius-sender", "helius_sender", "https://sender.helius.local/fast")], rpc=rpc, transport=transport)
    scfg = SenderSettings(buy_tip_lamports=1_000_000, max_tip_bps_of_order=150, confirm_poll_ms=1)
    ex_h = PumpOrderExecutor(WALLET, rpc, bc_helius, BlockhashCache(rpc), ExecutionCfg(), scfg)
    res_h = asyncio.run(ex_h.buy(MINT, 50_000_000, 1_000, str(TOKEN_PROGRAM)))
    assert res_h.ok
    keys_h = {str(k) for k in captured[-1].message.account_keys}
    assert keys_h & set(DEFAULT_HELIUS_TIP_ACCOUNTS)
    assert not (keys_h & set(DEFAULT_JITO_TIP_ACCOUNTS))
    tip_ix_data = bytes(captured[-1].message.instructions[-1].data)
    assert struct.unpack_from("<IQ", tip_ix_data, 0) == (2, 750_000)

    # 2. Dual Jito + Helius sender -> single tx contains BOTH a Jito tip ix and a Helius tip ix!
    captured.clear()
    bc_dual = TxBroadcaster(
        [
            SenderCfg("jito-ny", "jito", "https://jito.local/tx"),
            SenderCfg("helius-sender", "helius_sender", "https://sender.helius.local/fast"),
        ],
        rpc=rpc,
        transport=transport,
    )
    ex_dual = PumpOrderExecutor(WALLET, rpc, bc_dual, BlockhashCache(rpc), ExecutionCfg(), SenderSettings(buy_tip_lamports=400_000, confirm_poll_ms=1))
    res_d = asyncio.run(ex_dual.buy(MINT, 100_000_000, 1_000, str(TOKEN_PROGRAM)))
    assert res_d.ok and len(captured) == 2  # same signed tx sent to 2 senders
    assert captured[0].signatures[0] == captured[1].signatures[0]
    keys_d = {str(k) for k in captured[0].message.account_keys}
    assert (keys_d & set(DEFAULT_JITO_TIP_ACCOUNTS)) and (keys_d & set(DEFAULT_HELIUS_TIP_ACCOUNTS))


def test_late_fee_enrichment_and_stealth_spl_transfer_extraction() -> None:
    """P1: When `ws_logs` wins race, slower `helius_tx`/`yellowstone` backfills Master 1 non-default gas & stealth SPL transfers."""
    eng = PumpAegisEngine()
    cb = eng.circuit_breaker
    ws = WsLogsSource("ws", "wss://ws.local")
    htx = HeliusTransactionSource("helius-tx", "wss://helius.local")
    ms = MultiSourceStream([ws, htx], cb, on_late_fee_events=eng.ingest_late_fee_events)

    dev = Keypair().pubkey()
    cabal_a = Keypair().pubkey()
    cabal_b = Keypair().pubkey()
    dumper = str(Keypair().pubkey())

    create_logs = [f"Program {PUMP_PROGRAM} invoke [1]", f"Program data: {_create_payload(MINT, dev)}", f"Program {PUMP_PROGRAM} success"]
    for ev in ms.ingest_envelope(RawTxEnvelope(100, "SIG_CREATE", create_logs, 5000, "ws", 10.0, block_time=1_000)):
        eng.process_event_sync(ev)

    # Cabal A & B buy in same slot 102; `ws_logs` arrives first (no fee -> 5000), `helius_tx` arrives 3ms later with non-default fee 7777 + stealth SPL transfer!
    logs_a = [f"Program {PUMP_PROGRAM} invoke [1]", f"Program data: {_trade_payload(MINT, cabal_a, True, 1_000_000_000, 30_000_000_000_000)}", f"Program {PUMP_PROGRAM} success"]
    logs_b = [f"Program {PUMP_PROGRAM} invoke [1]", f"Program data: {_trade_payload(MINT, cabal_b, True, 1_000_000_000, 30_000_000_000_000)}", f"Program {PUMP_PROGRAM} success"]

    evs_a = ms.ingest_envelope(RawTxEnvelope(102, "SIG_A", logs_a, None, "ws", 11.0, block_time=1_001))
    evs_b = ms.ingest_envelope(RawTxEnvelope(102, "SIG_B", logs_b, None, "ws", 11.01, block_time=1_001))
    for ev in evs_a + evs_b:
        eng.process_event_sync(ev)
    assert eng.active_pools[MINT]._sync_gas_buckets == {}

    # Slower full-meta envelopes arrive: backfill gas=7777 without double-counting swaps, and emit stealth >=2M SPL transfer!
    dup_a = ms.ingest_envelope(
        RawTxEnvelope(
            102, "SIG_A", logs_a, 7777, "helius-tx", 11.02, block_time=1_001,
            pre_token_balances=[TokenBalanceEntry(MINT, str(dev), 10_000_000_000_000)],
            post_token_balances=[
                TokenBalanceEntry(MINT, str(dev), 7_000_000_000_000),
                TokenBalanceEntry(MINT, dumper, 3_000_000_000_000),
            ],
        )
    )
    dup_b = ms.ingest_envelope(RawTxEnvelope(102, "SIG_B", logs_b, 7777, "helius-tx", 11.03, block_time=1_001))
    for ev in dup_a + dup_b:
        eng.process_event_sync(ev)

    st = eng.active_pools[MINT]
    assert st.valid_swap_count == 2  # zero duplicate swap counting!
    assert st._sync_gas_buckets.get((102, int(EventKind.BUY), 7777)) == {str(cabal_a), str(cabal_b)}
    assert st.spl_transfer_count == 1 and dumper in st._spl_bridge_candidates


def test_server_auth_csrf_protection_and_frontend_xss_escaping() -> None:
    """P0: Mutating routes enforce `X-Aegis-Token` / Bearer auth + block cross-origin CSRF; `web/index.html` escapes HTML."""
    eng = PumpAegisEngine()
    app = create_signal_app(eng, api_token="TOP_SECRET_TOKEN")
    client = TestClient(app)

    # Unauthenticated & wrong-token POSTs rejected with 401
    assert client.post("/api/reload-config").status_code == 401
    assert client.post("/api/flatten", headers={"X-Aegis-Token": "wrong"}).status_code == 401
    # Valid X-Aegis-Token or Bearer token succeeds
    assert client.post("/api/reload-config", headers={"X-Aegis-Token": "TOP_SECRET_TOKEN"}).status_code == 200
    assert client.post("/api/reload-config", headers={"Authorization": "Bearer TOP_SECRET_TOKEN"}).status_code == 200
    # Cross-origin browser CSRF rejected with 403 even with/without token
    r_csrf = client.post("/api/reload-config", headers={"Origin": "https://evil.attacker.site", "X-Aegis-Token": "TOP_SECRET_TOKEN"})
    assert r_csrf.status_code == 403

    # Verify frontend HTML contains `esc(` sanitizer on dynamic fields and async sweeper works without blocking
    html = (Path(__file__).resolve().parents[1] / "web" / "index.html").read_text(encoding="utf-8")
    assert "function esc(v)" in html and "${esc(g.detail)}" in html and "${esc(p.exit_reason || p.state)}" in html

    cfg = StrategyConfig.load()
    guard = PurePumpScopeGuard(cfg, max_tracked_mints=1_000)
    for i in range(1_250):
        guard.allow_event(ChainEvent(mint=f"BadPrice{i:05d}111111111111111111111111111pump", kind=EventKind.BUY, slot=1, block_time=1, sol_amount=5.0, token_amount_ui=1_000_000.0))
    assert len(guard._rejected_mints) <= 1_000

    # Non-blocking async dormant pool sweep
    eng.process_event_sync(ChainEvent(mint=MINT, kind=EventKind.MINT, slot=1, block_time=100, token_amount_ui=1e9, ori_sender="DevX"))
    evicted = asyncio.run(eng.sweep_dormant_pools_async(now_ts=2_000, run_graph_updates=True))
    assert evicted == 1 and MINT not in eng.active_pools
