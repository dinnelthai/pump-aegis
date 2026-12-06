"""Acceptance Redlines #3 & #4: >1500ms Circuit Breaker, Fallback RPC Exit, 1x Mint Lock & Retry Escalator."""

from __future__ import annotations

import asyncio

from pump_aegis.config import StrategyConfig
from pump_aegis.execution.jito_swqos_sender import JitoSwqosExecutor
from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker
from pump_aegis.models import ChainEvent, EventKind, PositionLifecycleState
from pump_aegis.state.reputation_store import ReputationStore
from pump_aegis.state.token_live_state import TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine
from pump_aegis.strategy.triggers_s1_s2_s3 import SpecialStructureEvaluator


def test_circuit_breaker_halts_entries_and_switches_exits_to_fallback_rpc() -> None:
    """Redline #3: Lag > 1,500ms suspends S1/S2/S3 buys immediately while exits failover to backup RPC."""
    cfg = StrategyConfig.load()
    fake_now_ms = [10_000.0]
    cb = StreamCircuitBreaker(max_lag_ms=1500, clock_ms_fn=lambda: fake_now_ms[0])
    rep = ReputationStore(cfg)
    ev_eval = SpecialStructureEvaluator(cfg, circuit_breaker=cb)
    exit_sm = ExitStateMachine(cfg)

    mint = "BreakerMint1111111111111111111111111111pump"
    st = TokenLiveState(mint, cfg, rep)
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.MINT, slot=1, block_time=1000, token_amount_ui=1e9, ori_sender="CleanDev99911111111111111111111111111111111"))

    # Simulate heartbeat stall of 1,850ms (> 1,500ms limit!)
    fake_now_ms[0] = 11_850.0
    assert cb.can_open_new_positions() is False
    assert cb.should_use_fallback_rpc_for_exits() is True

    # Build strong S3-worthy organic inflow (slot_offset >= 3 -> clean organic buyers) while stream is lagged -> MUST emit 0 entry signals!
    for i in range(12):
        ev = ChainEvent(
            mint=mint,
            kind=EventKind.BUY,
            slot=4 + (i // 4),
            block_time=1005 + i,
            sol_amount=6.0,
            token_amount_ui=60_000_000.0,
            trader_wallet=f"WhaleBuyer_{i:02d}_1111111111111111111111111111",
        )
        st.apply_event(ev)
        assert ev_eval.evaluate_on_buy_swap(st, ev) == []

    # Meanwhile, an existing HOLDING_INNER position hits -16% SL -> ExitMonitor & JitoSwqosExecutor MUST execute via FALLBACK RPC!
    called_urls: list[str] = []

    async def mock_transport(url: str, payload: dict) -> dict:
        called_urls.append(url)
        return {"jsonrpc": "2.0", "id": 1, "result": "FallbackTxSig11111111111111111111111"}

    executor = JitoSwqosExecutor(
        cfg=cfg,
        circuit_breaker=cb,
        mode="canary",
        primary_rpc_url="https://primary.rpc.local",
        fallback_rpc_url="https://backup-fallback.rpc.local",
        jito_bundle_url="https://jito.bundle.local",
        transport=mock_transport,
    )

    # Verify submit_buy is rejected during circuit breaker trip
    dummy_card_ev = ChainEvent(mint=mint, kind=EventKind.BUY, slot=10, block_time=1020, sol_amount=1.0, token_amount_ui=10_000_000.0, trader_wallet="W1")
    cb.record_heartbeat(11_850.0)  # Recover briefly to create position, then trip again
    pos_card_list = ev_eval.evaluate_on_buy_swap(st, dummy_card_ev)
    assert len(pos_card_list) >= 1
    pos = exit_sm.create_pending_position(pos_card_list[0], order_sol=0.50)  # Will be capped to 0.20 in canary!
    exit_sm.confirm_buy_fill(pos, fill_slot=11, fill_ts=1021, fill_price_sol_per_m=0.100)

    # Trip circuit breaker again (lag = 2,200ms)
    fake_now_ms[0] = 14_050.0
    buy_receipt = asyncio.run(executor.submit_buy(pos, signed_tx_base64="AAAA"))
    assert buy_receipt.accepted is False
    assert buy_receipt.route_kind == "CIRCUIT_BREAKER_HALTED"

    # Trigger -18% Hard Stop-Loss (organic retail holder WhaleBuyer_11 bought at slot_offset=3, outside s01_holdings)
    sl_ev = ChainEvent(
        mint=mint,
        kind=EventKind.SELL,
        slot=15,
        block_time=1025,
        sol_amount=0.82,
        token_amount_ui=10_000_000.0,
        trader_wallet="WhaleBuyer_11_1111111111111111111111111111",
    )
    tick_res = st.apply_event(sl_ev)
    inst = exit_sm.evaluate_tick(pos, st, tick_res, 15, 1025)
    assert inst is not None
    assert inst.reason == PositionLifecycleState.EXIT_ALL_SL

    sell_receipt = asyncio.run(executor.submit_exit(pos, inst, held_token_amount_raw=2_000_000_000_000, signed_tx_base64="BBBB"))
    assert sell_receipt.accepted is True
    assert sell_receipt.route_kind == "FALLBACK_BACKUP_RPC"
    assert called_urls == ["https://backup-fallback.rpc.local"]


def test_single_entry_per_mint_and_anti_stuck_retry_escalator() -> None:
    """Redline #4: Lifetime max 1 entry per mint + automatic Priority Fee & Slippage escalation after 2 unconfirmed Slots."""
    cfg = StrategyConfig.load()
    rep = ReputationStore(cfg)
    ev_eval = SpecialStructureEvaluator(cfg)
    exit_sm = ExitStateMachine(cfg)

    mint = "OnceOnlyMint111111111111111111111111111pump"
    st = TokenLiveState(mint, cfg, rep)
    assert ev_eval.mark_bot_entered(st) is True
    assert ev_eval.mark_bot_entered(st) is False  # Second attempt strictly blocked!
    assert st.entry_count == 1

    # Verify 0ms insider sell front-run + 2-slot stuck escalation
    st2 = TokenLiveState("EscalateMint111111111111111111111111111pump", cfg, rep)
    st2.apply_event(ChainEvent(mint=st2.mint, kind=EventKind.MINT, slot=100, block_time=2000, token_amount_ui=1e9, ori_sender="DevIns1111111111111111111111111111111111111"))
    st2.apply_event(ChainEvent(mint=st2.mint, kind=EventKind.BUY, slot=100, block_time=2000, sol_amount=5.0, token_amount_ui=150_000_000.0, trader_wallet="DevIns1111111111111111111111111111111111111"))

    from pump_aegis.models import SignalCard
    card = SignalCard(
        signal_id="SIG_ESC",
        mint=st2.mint,
        structure="S1",
        branch="S1_A_LOCKED_BUNDLE",
        slot=110,
        block_time=2012,
        elapsed_sec=12,
        dev_wallet=st2.dev_wallet,
        has_genesis_mint=True,
        curve_pct=25.0,
        peak_curve_pct=25.0,
        signal_price_sol_per_m=0.045,
        live_vwap_sol_per_m=0.040,
        u10s_buyers=9,
        net10s_sol=3.5,
        buyer_dispersion=0.85,
        organic_buyers_count=10,
        s01_supply_pct=15.0,
        s01_offload_ratio=0.0,
        s01_unexited_pct=15.0,
        live_purity_score=90.0,
        cabal_hold_pct=0.0,
        early_float_turnover=0.5,
        max_buy_slippage_pct=0.10,
        mm_syndicate_badge=None,
        target_channels=("BOT",),
    )
    pos = exit_sm.create_pending_position(card, order_sol=0.25)
    exit_sm.confirm_buy_fill(pos, fill_slot=111, fill_ts=2013, fill_price_sol_per_m=0.045)

    # Insider suddenly dumps 0.50 SOL at slot 115 -> Priority 1 0ms EXIT_ALL_EMERGENCY!
    dump_res = st2.apply_event(
        ChainEvent(mint=st2.mint, kind=EventKind.SELL, slot=115, block_time=2015, sol_amount=0.50, token_amount_ui=12_000_000.0, trader_wallet="DevIns1111111111111111111111111111111111111")
    )
    assert dump_res.insider_sell_just_fired is True
    inst1 = exit_sm.evaluate_tick(pos, st2, dump_res, 115, 2015)
    assert inst1 is not None and inst1.reason == PositionLifecycleState.EXIT_ALL_EMERGENCY
    fee_initial = inst1.priority_fee_lamports
    slip_initial = inst1.max_slippage_pct

    # Unconfirmed after +2 slots (slot 117) -> Escalates attempt 2!
    inst2 = exit_sm.escalate_if_stuck(pos, current_slot=117)
    assert inst2 is not None and inst2.attempt == 2
    assert inst2.priority_fee_lamports > fee_initial
    assert inst2.max_slippage_pct > slip_initial

    # Unconfirmed at slot 121 -> Escalates to 100% market sweep (minSolOutput = 0) so SL never deadlocks!
    exit_sm.escalate_if_stuck(pos, current_slot=119)
    inst4 = exit_sm.escalate_if_stuck(pos, current_slot=121)
    assert inst4 is not None and inst4.attempt == 4
    assert inst4.max_slippage_pct >= 1.0
