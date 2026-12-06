"""Acceptance Redline #2: Dust Spike Immunity, 4-Fold Pure Pump.fun ScopeGuard & Anchor Decoders."""

from __future__ import annotations

import base64
import struct

from pump_aegis.config import StrategyConfig
from pump_aegis.ingest.pumpfun_decoder import (
    ANCHOR_DISC_TRADE_EVENT,
    PurePumpScopeGuard,
    b58decode,
    decode_bonding_curve_pda_account,
    decode_pumpfun_anchor_log_data,
)
from pump_aegis.models import ChainEvent, EventKind, SignalCard
from pump_aegis.state.reputation_store import ReputationStore
from pump_aegis.state.token_live_state import TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine


def test_dust_spike_immunity_redline() -> None:
    """Redline #2: A 0.00001 SOL / 1 atomic-unit token dust trade MUST NOT move price/VWAP or trigger fake TP/SL."""
    cfg = StrategyConfig.load()
    rep = ReputationStore(cfg)
    mint = "DustTest11111111111111111111111111111111pump"
    st = TokenLiveState(mint, cfg, rep)

    st.apply_event(
        ChainEvent(
            mint=mint,
            kind=EventKind.MINT,
            slot=100,
            block_time=1_700_000_000,
            token_amount_ui=1_000_000_000.0,
            ori_sender="DevClean11111111111111111111111111111111111",
        )
    )
    # Normal valid swap at 0.050 SOL/M (1.0 SOL buys 20,000,000 UI tokens)
    res1 = st.apply_event(
        ChainEvent(
            mint=mint,
            kind=EventKind.BUY,
            slot=101,
            block_time=1_700_000_001,
            sol_amount=1.0,
            token_amount_ui=20_000_000.0,
            trader_wallet="BuyerA1111111111111111111111111111111111111",
        )
    )
    assert res1.is_valid_inner_swap is True
    anchor_price = st.last_price_sol_per_m
    anchor_vwap = st.live_vwap_sol_per_m
    assert abs(anchor_price - 0.050) < 1e-9

    # Open an active HOLDING_INNER position at 0.050 SOL/M
    exit_sm = ExitStateMachine(cfg)
    card = SignalCard(
        signal_id="SIG_TEST",
        mint=mint,
        structure="S2",
        branch="S2_VELOCITY_SURGE",
        slot=101,
        block_time=1_700_000_001,
        elapsed_sec=1,
        dev_wallet=st.dev_wallet,
        has_genesis_mint=True,
        curve_pct=st.curve_pct,
        peak_curve_pct=st.peak_curve_pct,
        signal_price_sol_per_m=anchor_price,
        live_vwap_sol_per_m=anchor_vwap,
        u10s_buyers=10,
        net10s_sol=5.0,
        buyer_dispersion=0.9,
        organic_buyers_count=15,
        s01_supply_pct=0.0,
        s01_offload_ratio=1.0,
        s01_unexited_pct=0.0,
        live_purity_score=95.0,
        cabal_hold_pct=0.0,
        early_float_turnover=0.8,
        max_buy_slippage_pct=0.10,
        mm_syndicate_badge=None,
        target_channels=("BOT", "HUMAN"),
    )
    pos = exit_sm.create_pending_position(card, order_sol=0.2)
    exit_sm.confirm_buy_fill(pos, fill_slot=102, fill_ts=1_700_000_002, fill_price_sol_per_m=anchor_price)

    # Extreme UPWARD dust spike: 0.00001 SOL buys 1 atomic unit (0.000001 UI tokens -> implied 10,000,000 SOL/M!)
    dust_up = st.apply_event(
        ChainEvent(
            mint=mint,
            kind=EventKind.BUY,
            slot=103,
            block_time=1_700_000_003,
            sol_amount=0.00001,
            token_amount_ui=0.000001,
            raw_lamports=10_000,
            raw_token_units=1,
            trader_wallet="DustBot111111111111111111111111111111111111",
        )
    )
    assert dust_up.is_valid_inner_swap is False
    assert st.last_price_sol_per_m == anchor_price
    assert st.live_vwap_sol_per_m == anchor_vwap
    assert exit_sm.evaluate_tick(pos, st, dust_up, 103, 1_700_000_003) is None

    # Extreme DOWNWARD dust spike: 0.00001 SOL for 50,000,000 UI tokens -> implied 0.0000002 SOL/M!
    dust_down = st.apply_event(
        ChainEvent(
            mint=mint,
            kind=EventKind.SELL,
            slot=104,
            block_time=1_700_000_004,
            sol_amount=0.00001,
            token_amount_ui=50_000_000.0,
            trader_wallet="DustBot111111111111111111111111111111111111",
        )
    )
    assert dust_down.is_valid_inner_swap is False
    assert st.last_price_sol_per_m == anchor_price
    assert st.live_vwap_sol_per_m == anchor_vwap
    assert exit_sm.evaluate_tick(pos, st, dust_down, 104, 1_700_000_004) is None


def test_scope_guard_four_fold_filters_and_pda_decoder() -> None:
    cfg = StrategyConfig.load()
    guard = PurePumpScopeGuard(cfg)

    # 1. Reject non-pump suffix
    assert not guard.allow_event(ChainEvent(mint="So11111111111111111111111111111111111111112", kind=EventKind.BUY, slot=1, block_time=1))
    # 2. Reject wrong program ID
    assert not guard.allow_event(
        ChainEvent(mint="ValidMint111111111111111111111111111111pump", kind=EventKind.BUY, slot=1, block_time=1),
        program_id="RaydiumProgram11111111111111111111111111111",
    )
    # 3. Reject non-standard 50M supply genesis mint once swaps begin (supports split-MintTo in genesis slot)
    assert guard.allow_event(
        ChainEvent(
            mint="BadSupply111111111111111111111111111111pump",
            kind=EventKind.MINT,
            slot=1,
            block_time=1,
            token_amount_ui=50_000_000.0,
        )
    )
    assert not guard.allow_event(
        ChainEvent(
            mint="BadSupply111111111111111111111111111111pump",
            kind=EventKind.BUY,
            slot=1,
            block_time=1,
            sol_amount=1.0,
            token_amount_ui=25_000_000.0,
        )
    )
    # 4. Reject old outer-pool AMM token opening at 2.50 SOL/M (> 0.550 ceiling)
    assert not guard.allow_event(
        ChainEvent(
            mint="OldOuter1111111111111111111111111111111pump",
            kind=EventKind.BUY,
            slot=1,
            block_time=1,
            sol_amount=2.5,
            token_amount_ui=1_000_000.0,
        )
    )

    # BondingCurve PDA binary account decoding -> exact 50.0% curve progress
    half_reserves_raw = int(793_100_000 * 0.5 * 1_000_000)
    pda_bytes = b"\x01" * 8 + struct.pack("<5QB", 900_000_000_000_000, 42_000_000_000, half_reserves_raw, 42_000_000_000, 1_000_000_000_000_000, 0)
    decoded_pda = decode_bonding_curve_pda_account(pda_bytes)
    assert decoded_pda is not None
    assert abs(decoded_pda["real_token_reserves_ui"] - 396_550_000.0) < 1.0

    # Anchor TradeEvent base64 log decoding
    mint_str = "1FFXQPHrV1pryoJCCJksNcptRVDJAccdrKEzs7Apump"
    user_str = "HxgAfVixgqvVojTuLTizFC9jkpdBCK7djZxKSG5Aj4Tn"
    mint_b = b58decode(mint_str).rjust(32, b"\x00")
    user_b = b58decode(user_str).rjust(32, b"\x00")
    log_raw = ANCHOR_DISC_TRADE_EVENT + mint_b + struct.pack("<QQB", 500_000_000, 10_000_000_000_000, 1) + user_b + struct.pack("<q4Q", 1_700_000_123, 0, 0, 0, half_reserves_raw)
    ev = decode_pumpfun_anchor_log_data(base64.b64encode(log_raw).decode(), slot=555, block_time=1_700_000_100)
    assert ev is not None
    assert ev.mint == mint_str
    assert ev.kind == EventKind.BUY
    assert abs(ev.sol_amount - 0.5) < 1e-9
    assert abs(ev.real_token_reserves_ui - 396_550_000.0) < 1.0
