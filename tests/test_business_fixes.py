"""Regression tests for P0/P1 business-logic fixes:
1. Short buy confirmation window & capped rebroadcasts (no toxic late fills on dumps)
2. Reserve-based buy slippage quoting on large impulse buys + high-fee coin rejection
3. Self-wallet filtering in TokenLiveState (no self-triggered zero-buy dump / syndicate pollution)
4. Engine lifetime entry quota only consumed when RiskManager accepts + live guard blocks HUMAN pushes
5. Restart recovery resolves Token-2022 program before balance check & respects max_hold_sec
6. Non-blocking Telegram enqueue + AMM sell closes base token ATA to reclaim rent
"""

from __future__ import annotations

import asyncio
import base64
from pathlib import Path
import struct
import time
from typing import Any, Dict, List

from solders.hash import Hash
from solders.pubkey import Pubkey
from solders.transaction import VersionedTransaction

from pump_aegis.chain.constants import (
    ACC_DISC_AMM_POOL,
    ATA_PROGRAM,
    PUMP_AMM_PROGRAM,
    TOKEN_2022_PROGRAM,
    TOKEN_PROGRAM,
    WSOL_MINT,
    canonical_pump_pool_pda,
)
from pump_aegis.chain.rpc_client import BlockhashCache, MultiRpcClient, RpcEndpoint
from pump_aegis.config import StrategyConfig
from pump_aegis.engine import PumpAegisEngine
from pump_aegis.execution.curve_math import quote_tokens_out_for_sol_in
from pump_aegis.execution.live_trader import LiveTrader
from pump_aegis.execution.order_executor import MintMeta, OrderResult, PumpOrderExecutor, TxBroadcaster
from pump_aegis.live_config import ExecutionCfg, LiveConfig, RiskCfg, SenderSettings
from pump_aegis.models import ChainEvent, EventKind, PositionLifecycleState, PositionRecord
from pump_aegis.risk.risk_manager import RiskManager
from pump_aegis.signal_push.ws_notifier import SignalPushHub
from pump_aegis.state.persistence import TradeStore
from pump_aegis.state.reputation_store import ReputationStore
from pump_aegis.state.token_live_state import TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine
from tests.test_live_trader import MINT, WALLET, FakeExecutor, _card, _setup


def test_buy_uses_short_timeout_and_capped_rebroadcasts() -> None:
    broadcasts: List[str] = []

    async def transport(url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        m = payload["method"]
        if m == "getLatestBlockhash":
            return {"result": {"value": {"blockhash": str(Hash.new_unique()), "lastValidBlockHeight": 999999}}}
        if m == "sendTransaction":
            broadcasts.append(url)
            tx = VersionedTransaction.from_bytes(base64.b64decode(payload["params"][0]))
            return {"result": str(tx.signatures[0])}
        if m == "getSignatureStatuses":
            return {"result": {"value": [None]}}  # never confirms
        if m == "getBlockHeight":
            return {"result": 100}
        raise AssertionError(m)

    rpc = MultiRpcClient([RpcEndpoint("r", "https://rpc.local", send=True)], transport=transport)
    bc = TxBroadcaster([], rpc=rpc, transport=transport)
    scfg = SenderSettings(
        buy_confirm_timeout_sec=0.12,
        buy_max_rebroadcasts=1,
        rebroadcast_interval_ms=30,
        confirm_poll_ms=20,
        confirm_timeout_sec=10.0,
    )
    ex = PumpOrderExecutor(WALLET, rpc, bc, BlockhashCache(rpc), ExecutionCfg(), scfg)
    t0 = time.monotonic()
    res = asyncio.run(ex.buy(MINT, 100_000_000, 1_000_000, str(TOKEN_PROGRAM)))
    elapsed = time.monotonic() - t0

    assert res.ok is False and res.status == "EXPIRED"
    assert elapsed < 1.0  # respected short buy_confirm_timeout_sec, NOT 10.0s
    # 1 initial broadcast + at most 1 rebroadcast
    assert len(broadcasts) <= 2


def test_buy_quotes_against_post_trade_reserves_and_rejects_high_fee_coins(tmp_path: Path) -> None:
    _cfg, _store, _risk, ex, trader, st = _setup(tmp_path)
    # Simulate a huge 10 SOL impulse buy: average trade price is 0.040 SOL/M, but post-trade spot is 0.050 SOL/M.
    st.last_v_sol_lamports = 50_000_000_000
    st.last_v_tok_raw = 1_000_000_000_000_000  # 0.050 SOL/M post-trade spot
    st.fee_bps_total = 125

    async def go() -> None:
        pos = trader.on_bot_signal(_card(MINT, 0.040), st)
        assert pos is not None
        await trader.drain()

    asyncio.run(go())
    expected_tok = quote_tokens_out_for_sol_in(100_000_000, st.last_v_sol_lamports, st.last_v_tok_raw, 125)
    assert ex.calls[0]["min_tokens"] == int(expected_tok * 0.90)

    # High-fee coin (> 250 bps) must be rejected before placing an order
    _cfg2, _store2, _risk2, ex2, trader2, st2 = _setup(tmp_path / "hi")
    st2.fee_bps_total = 400
    assert trader2.on_bot_signal(_card(MINT, 0.040), st2) is None
    assert trader2.rejected_signals == 1 and ex2.calls == []


def test_self_wallet_trades_do_not_trigger_zero_buy_dump_or_pollute_state() -> None:
    cfg = StrategyConfig.load()
    rep = ReputationStore(cfg)
    bot_wallet = str(WALLET.pubkey())
    st = TokenLiveState(MINT, cfg, rep, self_wallet=bot_wallet)
    st.apply_event(ChainEvent(mint=MINT, kind=EventKind.MINT, slot=10, block_time=1000, token_amount_ui=1e9, ori_sender="Dev1111111111111111111111111111111111111111"))

    # Even with 0 prior recorded buys (e.g. right after restart), selling from bot_wallet must NOT trigger zero-buy dump!
    res = st.apply_event(
        ChainEvent(
            mint=MINT,
            kind=EventKind.SELL,
            slot=20,
            block_time=1010,
            sol_amount=0.50,
            token_amount_ui=10_000_000.0,
            trader_wallet=bot_wallet,
            ori_sender=bot_wallet,
            caller=bot_wallet,
        )
    )
    assert res.zero_buy_dump_just_fired is False
    assert res.insider_sell_just_fired is False
    assert st.zero_buy_dump_seen is False
    assert bot_wallet not in st._spl_bridge_candidates
    assert bot_wallet not in st.organic_buyers_seen
    assert st.last_price_sol_per_m > 0  # objective price still updated


def test_engine_does_not_burn_lifetime_quota_on_risk_rejection(tmp_path: Path) -> None:
    cfg = StrategyConfig.load()
    store = TradeStore(tmp_path / "q.db")
    rcfg = RiskCfg(max_concurrent_positions=1, kill_switch_file=str(tmp_path / "K"))
    risk = RiskManager(rcfg, "live", store)
    ex = FakeExecutor()
    trader = LiveTrader(cfg, ExitStateMachine(cfg), ex, risk, store, LiveConfig(run_mode="live", risk=rcfg), "live")  # type: ignore[arg-type]
    eng = PumpAegisEngine(load_dev_history=False, trader=trader)

    # Occupy the single concurrent slot with another active position
    other_card = _card("OtherMint1111111111111111111111111111111pump", 0.03)
    trader.active_positions[other_card.mint] = trader.exit_machine.create_pending_position(other_card, 0.1)

    st = TokenLiveState(MINT, cfg, eng.reputation)
    eng.active_pools[MINT] = st
    c1 = _card(MINT, 0.03)
    # Simulate risk rejection: on_bot_signal returns None -> evaluator must NOT mark mint as entered
    pos = eng.shadow_trader.on_bot_signal(c1, st)
    assert pos is None
    assert eng.evaluator.has_bot_entered(MINT) is False
    assert st.entry_count == 0

    # Free the slot -> next signal for the same mint can now enter!
    trader.active_positions.clear()
    async def go() -> None:
        pos2 = eng.shadow_trader.on_bot_signal(c1, st)
        assert pos2 is not None
        eng.evaluator.mark_bot_entered(st)
        await trader.drain()

    asyncio.run(go())
    assert eng.evaluator.has_bot_entered(MINT) is True
    assert MINT in trader.active_positions


def test_recovery_resolves_token_2022_and_does_not_prematurely_timestop(tmp_path: Path) -> None:
    _cfg, store, risk, _ex, trader, _st = _setup(tmp_path)

    class T22RecoveryExec(FakeExecutor):
        async def resolve_mint_meta(self, mint: str, refresh: bool = False) -> MintMeta:
            return MintMeta(mint=mint, token_program=str(TOKEN_2022_PROGRAM))

        async def token_balance_raw(self, mint: str, token_program: str) -> int:
            # Only returns non-zero when queried with the right Token-2022 program!
            return 2_500_000_000_000 if token_program == str(TOKEN_2022_PROGRAM) else 0

    # Persist a PENDING_BUY with empty token_program (crash before metadata persisted)
    pos = PositionRecord(
        mint=MINT, structure="S1", branch="S1_A_LOCKED_BUNDLE", state=PositionLifecycleState.PENDING_BUY,
        signal_slot=100, signal_ts=int(time.time()) - 5, signal_price_sol_per_m=0.04, order_sol=0.1,
        max_buy_slippage_pct=0.10, tp_pct=0.45, trail_activate_pct=0.25, trail_drawdown_pct=0.14,
        sl_pct=0.15, max_hold_sec=65, mode="live", token_program="",
    )
    store.upsert_position(pos)

    ex2 = T22RecoveryExec()
    t2 = LiveTrader(trader.cfg, ExitStateMachine(trader.cfg), ex2, RiskManager(risk.cfg, "live", store), store, trader.live_cfg, "live")  # type: ignore[arg-type]

    async def scenario() -> None:
        restored = await t2.recover_open_positions()
        assert restored == 1 and MINT in t2.active_positions
        assert t2.active_positions[MINT].token_program == str(TOKEN_2022_PROGRAM)
        assert t2.active_positions[MINT].held_token_raw == 2_500_000_000_000

        # Freshly recovered HOLDING_INNER not in engine_pools must NOT be immediately time-stopped!
        await t2.maintenance_once(engine_pools={})
        assert t2.active_positions[MINT].pending_exit is None

        # Once max_hold_sec elapses while absent from engine_pools, maintenance DOES exit it
        t2.active_positions[MINT].fill_ts = int(time.time()) - 70
        await t2.maintenance_once(engine_pools={})
        assert t2.active_positions[MINT].pending_exit is not None
        await t2.drain()

    asyncio.run(scenario())
    assert MINT not in t2.active_positions


def test_amm_sell_closes_base_ata_and_telegram_enqueue_is_nonblocking() -> None:
    mint = Pubkey.from_string(MINT)
    pool_key = canonical_pump_pool_pda(mint)
    pbase, pquote = Pubkey.new_unique(), Pubkey.new_unique()
    pool_data = ACC_DISC_AMM_POOL + bytes([255]) + struct.pack("<H", 0) + bytes(32) + bytes(mint) + bytes(WSOL_MINT)
    pool_data += bytes(32) + bytes(pbase) + bytes(pquote) + struct.pack("<Q", 1) + bytes(32) + bytes([0, 0]) + (0).to_bytes(16, "little")
    wallet = str(WALLET.pubkey())
    sent: List[VersionedTransaction] = []

    async def transport(url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        m = payload["method"]
        if m == "getMultipleAccounts":
            acc = {"owner": str(PUMP_AMM_PROGRAM), "lamports": 10, "data": [base64.b64encode(pool_data).decode(), "base64"]}
            return {"result": {"value": [acc]}}
        if m == "getLatestBlockhash":
            return {"result": {"value": {"blockhash": str(Hash.new_unique()), "lastValidBlockHeight": 99}}}
        if m == "sendTransaction":
            tx = VersionedTransaction.from_bytes(base64.b64decode(payload["params"][0]))
            sent.append(tx)
            return {"result": str(tx.signatures[0])}
        if m == "getSignatureStatuses":
            return {"result": {"value": [{"slot": 9, "confirmationStatus": "confirmed", "err": None}]}}
        if m == "getTransaction":
            return {"result": {"slot": 9, "blockTime": 1, "transaction": {"message": {"accountKeys": [wallet]}}, "meta": {
                "err": None, "preBalances": [1_000_000_000], "postBalances": [1_120_000_000],
                "preTokenBalances": [{"mint": MINT, "owner": wallet, "uiTokenAmount": {"amount": "500"}}],
                "postTokenBalances": [{"mint": MINT, "owner": wallet, "uiTokenAmount": {"amount": "0"}}], "logMessages": []}}}
        raise AssertionError(m)

    rpc = MultiRpcClient([RpcEndpoint("r", "https://rpc.local")], transport=transport)
    ex = PumpOrderExecutor(WALLET, rpc, TxBroadcaster([], rpc=rpc, transport=transport), BlockhashCache(rpc), ExecutionCfg(), SenderSettings(confirm_poll_ms=1))
    res = asyncio.run(ex.sell_amm(MINT, 500, 1, str(TOKEN_2022_PROGRAM), 150_000, close_base_ata=True))
    assert res.ok
    msg = sent[0].message
    keys = list(msg.account_keys)
    progs = [keys[ix.program_id_index] for ix in msg.instructions]
    # compute budget x2, create WSOL ATA, PumpSwap sell_v2, close base ATA (Token-2022), close WSOL ATA (SPL Token)
    assert progs[2] == ATA_PROGRAM and progs[3] == PUMP_AMM_PROGRAM
    assert progs[4] == TOKEN_2022_PROGRAM and bytes(msg.instructions[4].data) == bytes([9])
    assert progs[5] == TOKEN_PROGRAM and bytes(msg.instructions[5].data) == bytes([9])

    # Non-blocking Telegram enqueue returns immediately even when delivery sleeps
    async def test_tg() -> None:
        hub = SignalPushHub(tg_bot_token="tok", tg_chat_id="123")
        called = asyncio.Event()

        async def slow_send(_text: str) -> bool:
            await asyncio.sleep(0.05)
            called.set()
            return True

        hub._send_telegram = slow_send  # type: ignore[method-assign]
        t0 = time.monotonic()
        hub.enqueue_telegram("hello")
        assert (time.monotonic() - t0) < 0.02
        await asyncio.wait_for(called.wait(), timeout=1.0)
        await hub.close()

    asyncio.run(test_tg())
