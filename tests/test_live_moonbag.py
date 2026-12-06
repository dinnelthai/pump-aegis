"""Graduated PumpSwap moonbag path: 94% healthy split -> 40% moonbag -> polled AMM price -> outer TP -> AMM sell_v2."""

from __future__ import annotations

import asyncio
import base64
from pathlib import Path
import struct
from typing import Any, Dict, List

from solders.hash import Hash
from solders.pubkey import Pubkey
from solders.transaction import VersionedTransaction

from pump_aegis.chain.constants import (
    ACC_DISC_AMM_POOL,
    ATA_PROGRAM,
    PUMP_AMM_PROGRAM,
    TOKEN_PROGRAM,
    WSOL_MINT,
    canonical_pump_pool_pda,
)
from pump_aegis.chain.rpc_client import BlockhashCache, MultiRpcClient, RpcEndpoint
from pump_aegis.execution.order_executor import OrderResult, PumpOrderExecutor, TxBroadcaster
from pump_aegis.live_config import ExecutionCfg, SenderSettings
from pump_aegis.models import ChainEvent, EventKind, PositionLifecycleState

from tests.test_live_trader import MINT, WALLET, FakeExecutor, _card, _setup


class MoonbagExecutor(FakeExecutor):
    def __init__(self, amm_prices: List[float]) -> None:
        super().__init__()
        self.fail_first_sell = False
        self.amm_prices = list(amm_prices)

    async def amm_price(self, mint: str) -> float:
        return self.amm_prices.pop(0) if len(self.amm_prices) > 1 else self.amm_prices[0]

    async def sell_amm(self, mint, tokens, min_out, token_program, priority_fee_lamports, urgent=False, close_base_ata=False) -> OrderResult:
        self.calls.append({"side": "SELL_AMM", "tokens": tokens, "min_out": min_out, "close_base_ata": close_base_ata})
        self.held -= tokens
        return OrderResult(True, "CONFIRMED", "SELL", "AMM", sig="AMMSIG", slot=400, block_time=3_000, lamports_delta=120_000_000, token_delta_raw=-tokens, price_sol_per_m=0.09)


def test_bifurcation_moonbag_amm_exit_with_exact_blended_pnl(tmp_path: Path) -> None:
    _cfg, store, risk, _ex, trader, st = _setup(tmp_path)
    ex = MoonbagExecutor([0.06, 0.06 * 1.6, 0.06 * 20.0, 0.06 * 20.0 * 0.75])
    trader.executor = ex  # type: ignore[assignment]

    async def scenario() -> None:
        trader.on_bot_signal(_card(MINT, st.last_price_sol_per_m), st)
        await trader.drain()
        pos = trader.active_positions[MINT]
        held0 = pos.held_token_raw

        # Healthy 94% bifurcation (clean float turnover + high purity)
        tick = st.apply_event(ChainEvent(mint=MINT, kind=EventKind.BUY, slot=300, block_time=2_030, sol_amount=0.5, token_amount_ui=15_000_000.0, trader_wallet="Retail0003111111111111111111111111111111111"))
        st.curve_pct = 95.0
        st.bottom30_init_tokens, st.bottom30_sold_tokens = 100.0, 90.0
        st.live_purity_score = 90.0
        trader.on_tick(st, tick, 300, 2_030)
        await trader.drain()
        assert pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG
        sold_inner = [c for c in ex.calls if c["side"] == "SELL"][0]["tokens"]
        assert sold_inner == int(held0 * 0.60)
        assert pos.held_token_raw == held0 - sold_inner and abs(pos.remaining_fraction - 0.40) < 1e-9

        # Pool graduates; inner ticks stop. Moonbag managed via PumpSwap price polling.
        trader.update_graduation_flag(MINT, True)
        await trader.maintenance_once({})  # poll 1: records outer open price 0.06, no exit
        assert pos.pending_exit is None and pos.outer_open_price == 0.06
        await trader.maintenance_once({})  # poll 2: 1.6x >= 1.5x activates uncapped trail without prematurely selling!
        assert pos.pending_exit is None and abs(pos.outer_peak_price - 0.096) < 1e-9
        await trader.maintenance_once({})  # poll 3: rides 20x super-runner (1.20 SOL/M) uncapped!
        assert pos.pending_exit is None and abs(pos.outer_peak_price - 1.20) < 1e-9
        await trader.maintenance_once({})  # poll 4: -25% pullback from 20x peak (>= 22% trail) -> AMM sell
        await trader.drain()

    asyncio.run(scenario())
    amm_calls = [c for c in ex.calls if c["side"] == "SELL_AMM"]
    assert len(amm_calls) == 1 and amm_calls[0]["min_out"] > 0
    assert MINT not in trader.active_positions
    closed = trader.closed_positions[0]
    assert closed.state == PositionLifecycleState.CLOSED
    assert closed.proceeds_lamports == 170_000_000 + 120_000_000
    assert closed.realized_net_sol == round((290_000_000 - 82_500_000) / 1e9, 9)
    assert trader.summary()["grad_rate_pct"] == 100.0


def test_executor_amm_sell_builds_pool_lookup_wsol_wrap_and_unwrap() -> None:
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
            assert payload["params"][0] == [str(pool_key)]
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
                "err": None, "preBalances": [1_000_000_000], "postBalances": [1_118_000_000],
                "preTokenBalances": [{"mint": MINT, "owner": wallet, "uiTokenAmount": {"amount": "500"}}],
                "postTokenBalances": [{"mint": MINT, "owner": wallet, "uiTokenAmount": {"amount": "0"}}], "logMessages": []}}}
        raise AssertionError(m)

    rpc = MultiRpcClient([RpcEndpoint("r", "https://rpc.local")], transport=transport)
    ex = PumpOrderExecutor(WALLET, rpc, TxBroadcaster([], rpc=rpc, transport=transport), BlockhashCache(rpc), ExecutionCfg(), SenderSettings(confirm_poll_ms=1))
    res = asyncio.run(ex.sell_amm(MINT, 500, 1, str(TOKEN_PROGRAM), 150_000))
    assert res.ok and res.venue == "AMM" and res.lamports_delta == 118_000_000 and res.token_delta_raw == -500

    msg = sent[0].message
    keys = list(msg.account_keys)
    progs = [keys[ix.program_id_index] for ix in msg.instructions]
    # compute budget x2, create WSOL ATA, PumpSwap sell_v2, close WSOL ATA (unwrap); no tip without jito sender
    assert progs[2] == ATA_PROGRAM and progs[3] == PUMP_AMM_PROGRAM and progs[4] == TOKEN_PROGRAM
    assert bytes(msg.instructions[4].data) == bytes([9])
    amm_ix = msg.instructions[3]
    assert keys[amm_ix.accounts[0]] == pool_key and keys[amm_ix.accounts[7]] == pbase and keys[amm_ix.accounts[8]] == pquote
