"""Tests for live self-trading hardening:
1. Private sender isolation (no public RPC leak on normal orders; urgent exits fan out; fallback if private fails)
2. Dual-sender tip floor (no sub-threshold 50k/50k split)
3. 0ms stream fast-confirm via `on_self_trade_event` -> `notify_stream_fill`
4. Ghost/orphan position reconciler (wallet scan + post-EXPIRED buy recheck -> auto-flatten)
5. Adverse-selection missed-signal 60s tracker & diagnostics warning
"""

from __future__ import annotations

import asyncio
import base64
from pathlib import Path
import struct
import time
from typing import Any, Dict, List

from solders.hash import Hash
from solders.keypair import Keypair
from solders.transaction import VersionedTransaction

from pump_aegis.chain.constants import (
    DEFAULT_HELIUS_TIP_ACCOUNTS,
    DEFAULT_JITO_TIP_ACCOUNTS,
    TOKEN_PROGRAM,
    WSOL_MINT,
)
from pump_aegis.chain.rpc_client import BlockhashCache, MultiRpcClient, RpcEndpoint
from pump_aegis.config import StrategyConfig
from pump_aegis.diagnostics import DiagnosticAuditLogger, build_diagnostic_report
from pump_aegis.execution.live_trader import LiveTrader
from pump_aegis.execution.order_executor import MintMeta, OrderResult, PumpOrderExecutor, TxBroadcaster
from pump_aegis.live_config import ExecutionCfg, LiveConfig, RiskCfg, SenderCfg, SenderSettings
from pump_aegis.models import ChainEvent, EventKind, SignalCard
from pump_aegis.risk.risk_manager import RiskManager
from pump_aegis.state.persistence import TradeStore
from pump_aegis.state.reputation_store import ReputationStore
from pump_aegis.state.token_live_state import TickUpdateResult, TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine

WALLET = Keypair()
MINT = str(Keypair().pubkey())
GHOST_MINT = str(Keypair().pubkey())


def test_private_sender_isolation_and_dual_tip_floor() -> None:
    sent_urls: List[str] = []
    captured_txs: List[VersionedTransaction] = []
    bh = str(Hash.new_unique())

    async def transport(url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        m = payload["method"]
        if m == "getLatestBlockhash":
            return {"result": {"context": {"slot": 1}, "value": {"blockhash": bh, "lastValidBlockHeight": 10_000}}}
        if m == "sendTransaction":
            sent_urls.append(url)
            tx = VersionedTransaction.from_bytes(base64.b64decode(payload["params"][0]))
            captured_txs.append(tx)
            return {"result": str(tx.signatures[0])}
        if m == "getSignatureStatuses":
            return {"result": {"value": [{"slot": 10, "confirmationStatus": "confirmed", "err": None}]}}
        if m == "getTransaction":
            return {
                "result": {
                    "slot": 10,
                    "blockTime": 1_765_000_000,
                    "transaction": {"message": {"accountKeys": [str(WALLET.pubkey())]}},
                    "meta": {
                        "err": None,
                        "preBalances": [1_000_000_000],
                        "postBalances": [900_000_000],
                        "preTokenBalances": [],
                        "postTokenBalances": [{"mint": MINT, "owner": str(WALLET.pubkey()), "uiTokenAmount": {"amount": "1000000"}}],
                        "logMessages": [],
                    },
                }
            }
        raise AssertionError(m)

    rpc = MultiRpcClient([RpcEndpoint("pub-rpc", "https://rpc.local", send=True)], transport=transport)
    bc = TxBroadcaster(
        [
            SenderCfg("jito-ny", "jito", "https://jito.local/tx"),
            SenderCfg("helius-sender", "helius_sender", "https://helius.local/fast"),
        ],
        rpc=rpc,
        transport=transport,
    )
    scfg = SenderSettings(
        buy_tip_lamports=100_000,
        min_tip_per_sender_lamports=100_000,
        private_sender_only=True,
        confirm_poll_ms=1,
    )
    ex = PumpOrderExecutor(WALLET, rpc, bc, BlockhashCache(rpc), ExecutionCfg(), scfg)

    # Normal buy: ONLY private senders receive tx, NEVER public RPC; both tips keep >= 100_000 floor!
    res_buy = asyncio.run(ex.buy(MINT, 100_000_000, 1_000, str(TOKEN_PROGRAM)))
    assert res_buy.ok
    assert set(sent_urls) == {"https://jito.local/tx", "https://helius.local/fast"}
    assert "https://rpc.local" not in sent_urls
    tip_ixs = captured_txs[0].message.instructions[-2:]
    tip_amounts = [struct.unpack_from("<IQ", bytes(ix.data), 0)[1] for ix in tip_ixs]
    assert tip_amounts == [100_000, 100_000]
    keys = {str(k) for k in captured_txs[0].message.account_keys}
    assert (keys & set(DEFAULT_JITO_TIP_ACCOUNTS)) and (keys & set(DEFAULT_HELIUS_TIP_ACCOUNTS))

    # Urgent sell: fans out to ALL senders INCLUDING public RPC for emergency survival!
    sent_urls.clear()
    res_sell = asyncio.run(ex.sell_curve(MINT, 1_000_000, 1, str(TOKEN_PROGRAM), 500_000, urgent=True))
    assert res_sell.ok
    assert "https://rpc.local" in sent_urls


def test_stream_fast_confirm_bypasses_rpc_polling() -> None:
    bh = str(Hash.new_unique())
    rpc_status_calls = 0

    async def transport(url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        nonlocal rpc_status_calls
        m = payload["method"]
        if m == "getLatestBlockhash":
            return {"result": {"context": {"slot": 1}, "value": {"blockhash": bh, "lastValidBlockHeight": 10_000}}}
        if m == "sendTransaction":
            tx = VersionedTransaction.from_bytes(base64.b64decode(payload["params"][0]))
            sig = str(tx.signatures[0])

            async def _push_stream() -> None:
                await asyncio.sleep(0.01)
                ex.notify_stream_fill(
                    sig,
                    slot=42,
                    block_time=1_765_000_050,
                    lamports_delta=-101_000_000,
                    token_delta_raw=2_000_000_000_000,
                    price_sol_per_m=0.05,
                )

            asyncio.create_task(_push_stream())
            return {"result": sig}
        if m == "getSignatureStatuses":
            rpc_status_calls += 1
            return {"result": {"value": [None]}}
        raise AssertionError(m)

    rpc = MultiRpcClient([RpcEndpoint("r", "https://rpc.local", send=True)], transport=transport)
    bc = TxBroadcaster([], rpc=rpc, transport=transport)
    ex = PumpOrderExecutor(WALLET, rpc, bc, BlockhashCache(rpc), ExecutionCfg(), SenderSettings(confirm_poll_ms=500))

    res = asyncio.run(ex.buy(MINT, 100_000_000, 1_000, str(TOKEN_PROGRAM)))
    assert res.ok and res.status == "CONFIRMED"
    assert res.slot == 42 and res.token_delta_raw == 2_000_000_000_000
    assert rpc_status_calls == 0  # confirmed via live stream before first 500ms poll!


def test_ghost_position_reconciler_detects_and_flattens(tmp_path: Path) -> None:
    cfg = StrategyConfig.load()
    store = TradeStore(tmp_path / "ghost.db")
    audit = DiagnosticAuditLogger(tmp_path / "logs")
    sell_calls: List[tuple[str, int, bool, bool]] = []

    class FakeExec:
        wallet_str = str(WALLET.pubkey())
        balance_sol = 2.0
        simulate_only = False

        async def list_wallet_token_balances(self) -> List[tuple[str, str, int]]:
            return [
                (GHOST_MINT, str(TOKEN_PROGRAM), 5_000_000_000),
                (str(WSOL_MINT), str(TOKEN_PROGRAM), 1_000_000),
            ]

        async def resolve_mint_meta(self, mint: str, refresh: bool = False) -> MintMeta:
            return MintMeta(mint=mint, token_program=str(TOKEN_PROGRAM), complete=False)

        async def sell_curve(
            self,
            mint: str,
            token_amount_raw: int,
            min_sol_out_lamports: int,
            token_program: str,
            priority_fee_lamports: int,
            urgent: bool = False,
            close_ata: bool = False,
        ) -> OrderResult:
            sell_calls.append((mint, token_amount_raw, urgent, close_ata))
            return OrderResult(True, "CONFIRMED", "SELL", "CURVE", sig="GHOST_SELL_SIG", lamports_delta=95_000_000, token_delta_raw=-token_amount_raw)

        async def token_balance_raw(self, mint: str, token_program: str) -> int:
            return 5_000_000_000 if mint == GHOST_MINT else 0

    live_cfg = LiveConfig(
        run_mode="live",
        execution=ExecutionCfg(ghost_auto_flatten=True, ghost_post_expire_check_sec=0.01),
        risk=RiskCfg(order_sol=0.1),
    )
    trader = LiveTrader(
        cfg,
        ExitStateMachine(cfg),
        FakeExec(),  # type: ignore[arg-type]
        RiskManager(live_cfg.risk, "live", store),
        store,
        live_cfg,
        "live",
    )
    trader.audit = audit

    # 1. Periodic wallet scan detects orphan ghost token and auto-flattens urgently with ATA close
    n = asyncio.run(trader.reconcile_ghost_positions())
    assert n == 1
    assert trader.ghost_stats == {"detected": 1, "flattened": 1, "failed": 0}
    assert sell_calls == [(GHOST_MINT, 5_000_000_000, True, True)]

    # 2. Post-EXPIRED buy recheck catches late-landed token too
    sell_calls.clear()
    asyncio.run(trader._verify_expired_buy_not_landed(GHOST_MINT, str(TOKEN_PROGRAM)))
    assert trader.ghost_stats["flattened"] == 2
    assert len(sell_calls) == 1


def test_adverse_selection_missed_signal_telemetry(tmp_path: Path) -> None:
    cfg = StrategyConfig.load()
    store = TradeStore(tmp_path / "adv.db")
    audit = DiagnosticAuditLogger(tmp_path / "logs")

    class FakeExec:
        wallet_str = str(WALLET.pubkey())
        balance_sol = 2.0
        simulate_only = True

    live_cfg = LiveConfig(run_mode="canary", risk=RiskCfg(order_sol=0.1))
    trader = LiveTrader(
        cfg,
        ExitStateMachine(cfg),
        FakeExec(),  # type: ignore[arg-type]
        RiskManager(live_cfg.risk, "canary", store),
        store,
        live_cfg,
        "canary",
    )
    trader.audit = audit

    # Simulate a cancelled buy signal that pumps +45% over the next 60s
    trader._track_missed_signal(MINT, "MOON", "S2", "S2_VELOCITY_SURGE", 0.050, "BUY_EXPIRED")
    trader._missed_signals[MINT]["created_ts"] = int(time.time()) - 61
    st = TokenLiveState(MINT, cfg, ReputationStore(cfg))
    st.last_price_sol_per_m = 0.0725  # +45% above 0.050
    trader.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), slot=100, block_time=int(time.time()))

    adv = trader.summary()["adverse_selection"]
    assert adv["completed_missed"] == 1
    assert adv["missed_mean_peak_60s_pct"] == 45.0
    assert adv["missed_winners_gt20_pct"] == 100.0

    # Verify diagnostics report captures MISSED_SIGNAL_OUTCOME
    rep = build_diagnostic_report(tmp_path / "logs")
    assert rep["adverse_selection"]["missed_tracked"] == 1
    assert rep["adverse_selection"]["missed_mean_end_60s_pct"] == 45.0


def test_pre_buy_holder_safety_stealth_spl_concentration_and_fail_open() -> None:
    from pump_aegis.chain.constants import associated_token_address, bonding_curve_pda

    curve_ata = str(associated_token_address(bonding_curve_pda(MINT), MINT, TOKEN_PROGRAM))
    organic_buyer = str(Keypair().pubkey())
    organic_ata = str(associated_token_address(organic_buyer, MINT, TOKEN_PROGRAM))
    stealth_ata = str(associated_token_address(str(Keypair().pubkey()), MINT, TOKEN_PROGRAM))
    scenarios: Dict[str, List[Dict[str, Any]]] = {}
    active_mode = {"m": "clean"}

    async def transport(url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        assert payload["method"] == "getTokenLargestAccounts"
        if active_mode["m"] == "error":
            raise RuntimeError("free rpc 429")
        return {"result": {"value": scenarios[active_mode["m"]]}}

    # Total supply = 1e15 raw (1B * 1e6). 1% = 10_000_000_000_000 (1e13).
    scenarios["clean"] = [
        {"address": curve_ata, "amount": str(700_000_000_000_000)},
        {"address": organic_ata, "amount": str(20_000_000_000_000)},  # 2% legitimately bought on curve
    ]
    scenarios["stealth"] = [
        {"address": curve_ata, "amount": str(700_000_000_000_000)},
        {"address": stealth_ata, "amount": str(25_000_000_000_000)},  # 2.5% never bought on curve!
    ]
    scenarios["concentrated"] = [
        {"address": curve_ata, "amount": str(450_000_000_000_000)},
        {"address": organic_ata, "amount": str(500_000_000_000_000)},  # 50% > 45% cap
    ]

    rpc = MultiRpcClient([RpcEndpoint("r", "https://rpc.local")], transport=transport)
    ex = PumpOrderExecutor(WALLET, rpc, TxBroadcaster([], rpc=rpc), BlockhashCache(rpc), ExecutionCfg(), SenderSettings())

    # 1. Clean organic holder -> PASS
    ok, reason, stats = asyncio.run(
        ex.check_pre_buy_holder_safety(MINT, str(TOKEN_PROGRAM), observed_buyer_ui={organic_buyer: 20_000_000.0}, has_genesis=True)
    )
    assert ok and reason == "" and stats["top10_pct"] == 2.0

    # 2. Unobserved stealth SPL white-wallet >= 1.5% -> BLOCKED
    active_mode["m"] = "stealth"
    ok, reason, stats = asyncio.run(
        ex.check_pre_buy_holder_safety(MINT, str(TOKEN_PROGRAM), observed_buyer_ui={organic_buyer: 20_000_000.0}, has_genesis=True)
    )
    assert (not ok) and reason.startswith("PRE_BUY_STEALTH_SPL_HOLDER:2.5%")

    # 3. Top10 non-curve > 45% -> BLOCKED
    active_mode["m"] = "concentrated"
    ok, reason, stats = asyncio.run(
        ex.check_pre_buy_holder_safety(MINT, str(TOKEN_PROGRAM), observed_buyer_ui={organic_buyer: 500_000_000.0}, has_genesis=True)
    )
    assert (not ok) and reason.startswith("PRE_BUY_TOP10_CONCENTRATED:50.0%")

    # 4. Free RPC 429/error -> fail-open so live trading never deadlocks
    active_mode["m"] = "error"
    ok, reason, stats = asyncio.run(
        ex.check_pre_buy_holder_safety(MINT, str(TOKEN_PROGRAM), observed_buyer_ui={organic_buyer: 20_000_000.0}, has_genesis=True)
    )
    assert ok and stats.get("skipped") is True


def test_shadow_live_parity_friction_momentum_guard_and_holder_check(tmp_path: Path) -> None:
    from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader

    cfg = StrategyConfig.load()
    ecfg = ExecutionCfg(
        max_negative_buy_slippage_pct=0.012,
        max_entry_chase_pct=0.05,
        live_s1_s2_curve_min_pct=34.0,
        live_s1_s2_curve_max_pct=62.0,
    )
    scfg = SenderSettings(buy_tip_lamports=100_000, sell_tip_lamports=100_000, max_tip_bps_of_order=150)

    def _card(mint: str, cp: float = 45.0, price: float = 0.050) -> SignalCard:
        return SignalCard(
            signal_id="sig1",
            mint=mint,
            structure="S2",
            branch="S2_VELOCITY_SURGE",
            slot=100,
            block_time=1_765_000_000,
            elapsed_sec=20,
            dev_wallet="DEV1",
            has_genesis_mint=True,
            curve_pct=cp,
            peak_curve_pct=cp,
            signal_price_sol_per_m=price,
            live_vwap_sol_per_m=0.048,
            u10s_buyers=12,
            net10s_sol=4.5,
            buyer_dispersion=0.80,
            organic_buyers_count=20,
            s01_supply_pct=5.0,
            s01_offload_ratio=0.0,
            s01_unexited_pct=5.0,
            live_purity_score=85.0,
            cabal_hold_pct=0.0,
            early_float_turnover=0.70,
            max_buy_slippage_pct=0.10,
            mm_syndicate_badge=None,
            target_channels=("BOT",),
            token_symbol="TEST",
        )

    async def _fake_holder_block(mint: str, *args: Any, **kwargs: Any) -> tuple[bool, str, dict[str, Any]]:
        if mint == "STEALTH_MINT":
            return False, "PRE_BUY_STEALTH_SPL_HOLDER:3.2%", {}
        return True, "", {}

    sh = ShadowPaperTrader(
        cfg,
        ExitStateMachine(cfg),
        order_sol=0.10,
        initial_balance_sol=2.0,
        exec_cfg=ecfg,
        sender_cfg=scfg,
        holder_check_fn=_fake_holder_block,
    )

    # 1. Out-of-band curve (<34%) rejected for auto-bot entry BUT tracked in adverse_selection!
    assert sh.on_bot_signal(_card("LOW_CURVE_MINT", cp=22.0)) is None
    assert sh.summary()["adverse_selection"]["tracking_missed"] == 1

    # 2. Falling-knife momentum breakdown (-5% < -1.2% guard) cancelled on next slot!
    async def _scenario() -> None:
        pos_knife = sh.on_bot_signal(_card("KNIFE_MINT", cp=45.0, price=0.050))
        assert pos_knife is not None
        await asyncio.sleep(0.01)
        st_k = TokenLiveState("KNIFE_MINT", cfg, ReputationStore(cfg))
        st_k.last_price_sol_per_m = 0.0470  # -6% dump before fill
        st_k.last_v_sol_lamports = 40_000_000_000
        res_k = sh.on_tick(st_k, TickUpdateResult(is_valid_inner_swap=True), slot=101, block_time=1_765_000_001)
        assert res_k is not None and res_k.exit_reason.startswith("BUY_CANCELLED_MOMENTUM_BROKEN")

        # 3. Pre-buy free RPC holder check blocks stealth SPL rug in Shadow Mode too!
        pos_st = sh.on_bot_signal(_card("STEALTH_MINT", cp=45.0, price=0.050))
        assert pos_st is not None
        await asyncio.sleep(0.01)
        st_s = TokenLiveState("STEALTH_MINT", cfg, ReputationStore(cfg))
        st_s.last_price_sol_per_m = 0.0502
        st_s.last_v_sol_lamports = 40_000_000_000
        res_s = sh.on_tick(st_s, TickUpdateResult(is_valid_inner_swap=True), slot=101, block_time=1_765_000_001)
        assert res_s is not None and res_s.exit_reason.startswith("PRE_BUY_STEALTH_SPL_HOLDER")
        assert sh.pre_buy_holder_blocks == 1

        # 4. Valid trade fills with self-impact and deducts full live fees + tips + sell impact on close!
        pos_ok = sh.on_bot_signal(_card("WIN_MINT", cp=45.0, price=0.050))
        assert pos_ok is not None
        await asyncio.sleep(0.01)
        st_w = TokenLiveState("WIN_MINT", cfg, ReputationStore(cfg))
        st_w.last_price_sol_per_m = 0.0505  # +1% + ~0.25% self impact <= +5% chase cap
        st_w.last_v_sol_lamports = 40_000_000_000
        st_w.fee_bps_total = 125
        sh.on_tick(st_w, TickUpdateResult(is_valid_inner_swap=True), slot=101, block_time=1_765_000_001)
        assert "WIN_MINT" in sh.active_positions
        # Trigger TP at +50% and settle on next tick
        st_w.last_price_sol_per_m = 0.080
        sh.on_tick(st_w, TickUpdateResult(is_valid_inner_swap=True), slot=105, block_time=1_765_000_005)
        sh.on_tick(st_w, TickUpdateResult(is_valid_inner_swap=True), slot=106, block_time=1_765_000_006)
        assert len(sh.closed_positions) == 1
        closed = sh.closed_positions[0]
        # Gross +50% minus 2% base fee, minus 0.5% creator fee, minus tips/prio, minus entry/exit curve impact
        assert 0.045 < closed.realized_net_sol < 0.055

    asyncio.run(_scenario())


def test_cohort_inner_to_outer_pool_carry_and_ca_inspector_api() -> None:
    from fastapi.testclient import TestClient
    from pump_aegis.engine import PumpAegisEngine
    from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader
    from pump_aegis.models import PositionLifecycleState
    from pump_aegis.server import create_signal_app

    cfg = StrategyConfig.load()
    ecfg = ExecutionCfg(
        allowed_branches=("S1_B_CLEAN_WASHOUT", "S2_B_VWAP_CONSOLIDATION", "S2_VELOCITY_SURGE"),
        cohort_exit_enabled=True,
        cohort_min_whale_sol=1.0,
        cohort_offload_exit_ratio=0.20,
        cohort_outer_offload_exit_ratio=0.25,
        cohort_derisk_gain_pct=0.60,
        cohort_derisk_sell_fraction=0.60,
    )
    sh = ShadowPaperTrader(cfg, ExitStateMachine(cfg), order_sol=0.20, initial_balance_sol=2.0, exec_cfg=ecfg)
    eng = PumpAegisEngine(trader=sh)

    mint = str(Keypair().pubkey())[:-4] + "pump"
    dev = str(Keypair().pubkey())
    whale = str(Keypair().pubkey())

    # 1. Falsified S1_A_LOCKED_BUNDLE is blocked by allowed_branches while S1_B_CLEAN_WASHOUT enters!
    bad_card = SignalCard(
        signal_id="b1", mint=mint, structure="S1", branch="S1_A_LOCKED_BUNDLE",
        slot=10, block_time=1_765_000_010, elapsed_sec=15, dev_wallet=dev, has_genesis_mint=True,
        curve_pct=42.0, peak_curve_pct=42.0, signal_price_sol_per_m=0.055, live_vwap_sol_per_m=0.050,
        u10s_buyers=9, net10s_sol=3.5, buyer_dispersion=0.80, organic_buyers_count=22,
        s01_supply_pct=20.0, s01_offload_ratio=0.0, s01_unexited_pct=20.0, live_purity_score=90.0,
        cabal_hold_pct=0.0, early_float_turnover=0.50, max_buy_slippage_pct=0.05, mm_syndicate_badge=None,
        target_channels=("BOT",), token_symbol="ALPHA",
    )
    assert sh.on_bot_signal(bad_card) is None

    # Populate realistic inner-pool state with a 2.0 SOL Wave Whale holding 35M tokens
    eng.process_event_sync(ChainEvent(mint=mint, kind=EventKind.MINT, slot=1, block_time=1_765_000_000, token_amount_ui=1_000_000_000.0, ori_sender=dev, trader_wallet=dev))
    eng.process_event_sync(ChainEvent(mint=mint, kind=EventKind.BUY, slot=5, block_time=1_765_000_005, sol_amount=2.0, token_amount_ui=35_000_000.0, trader_wallet=whale, token_symbol="ALPHA", token_name="Alpha Coin"))
    for idx in range(6):
        b_w = str(Keypair().pubkey())
        eng.process_event_sync(ChainEvent(mint=mint, kind=EventKind.BUY, slot=6 + idx, block_time=1_765_000_006 + idx, sol_amount=0.5, token_amount_ui=8_000_000.0, trader_wallet=b_w))

    st = eng.active_pools[mint]
    good_card = SignalCard(
        signal_id="g1", mint=mint, structure="S1", branch="S1_B_CLEAN_WASHOUT",
        slot=12, block_time=1_765_000_012, elapsed_sec=12, dev_wallet=dev, has_genesis_mint=True,
        curve_pct=st.curve_pct, peak_curve_pct=st.curve_pct, signal_price_sol_per_m=st.last_price_sol_per_m,
        live_vwap_sol_per_m=st.live_vwap_sol_per_m, u10s_buyers=7, net10s_sol=5.0, buyer_dispersion=1.0,
        organic_buyers_count=7, s01_supply_pct=0.0, s01_offload_ratio=1.0, s01_unexited_pct=0.0,
        live_purity_score=95.0, cabal_hold_pct=0.0, early_float_turnover=0.70, max_buy_slippage_pct=0.10,
        mm_syndicate_badge=None, target_channels=("BOT",), token_symbol="ALPHA",
    )
    pos = sh.on_bot_signal(good_card, state=st)
    assert pos is not None

    # Fill buy on next slot -> snapshots `whale` into `anchor_cohort_init`!
    eng.process_event_sync(ChainEvent(mint=mint, kind=EventKind.BUY, slot=13, block_time=1_765_000_013, sol_amount=0.2, token_amount_ui=3_200_000.0, trader_wallet=str(Keypair().pubkey())))
    assert mint in sh.active_positions
    assert whale in sh.active_positions[mint].anchor_cohort_init

    # +70% pump -> triggers 60% de-risk lock, keeping 40% runner!
    fill_p = sh.active_positions[mint].fill_price_sol_per_m
    st.last_price_sol_per_m = fill_p * 1.70
    sh.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), slot=15, block_time=1_765_000_015)
    sh.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), slot=16, block_time=1_765_000_016)
    assert sh.active_positions[mint].inner_tp1_done is True
    assert abs(sh.active_positions[mint].remaining_fraction - 0.40) < 1e-4

    # Pool reaches >=94% graduation -> 40% runner carries SEAMLESSLY into HOLDING_OUTER_MOONBAG (zero inner dump)!
    st.curve_pct = 96.0
    st.is_graduated = True
    sh.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), slot=20, block_time=1_765_000_020)
    assert sh.active_positions[mint].state == PositionLifecycleState.HOLDING_OUTER_MOONBAG

    # Outer PumpSwap AMM opens at 3x fill price; Wave Whale dumps 30% (>=25% outer threshold) -> atomic outer exit!
    st.is_outer_pool = True
    eng.process_event_sync(ChainEvent(mint=mint, kind=EventKind.SELL, slot=25, block_time=1_765_000_025, sol_amount=3.0, token_amount_ui=12_000_000.0, trader_wallet=whale, is_outer_pool_hint=True))
    eng.process_event_sync(ChainEvent(mint=mint, kind=EventKind.BUY, slot=26, block_time=1_765_000_026, sol_amount=0.5, token_amount_ui=2_000_000.0, trader_wallet=str(Keypair().pubkey()), is_outer_pool_hint=True))
    assert mint not in sh.active_positions
    assert len(sh.closed_positions) == 1
    assert sh.closed_positions[0].realized_pnl_pct > 70.0  # blended 60% inner + 40% outer 3x!

    # 2. Test `/inspect` HTML & `/api/inspect/{mint}` JSON scorecard
    client = TestClient(create_signal_app(eng))
    r_html = client.get("/inspect")
    assert r_html.status_code == 200 and "CA 内盘筹码与排雷指标体检台" in r_html.text

    r_api = client.get(f"/api/inspect/{mint}")
    assert r_api.status_code == 200
    body = r_api.json()
    assert body["mint"] == mint
    assert len(body["gates_checklist"]) == 8
    assert len(body["scorecards"]) == 4
    assert body["metrics"]["whale_count"] == 1

    r_bad = client.get("/api/inspect/not-a-valid-ca")
    assert r_bad.status_code == 400


def test_buyback_bps_does_not_corrupt_fee_bps_and_quote_mint_reserves_decode() -> None:
    """Regression for mainnet UEI (`buyback_bps=5000`, non-SOL `quote_mint`):
    1) `buyback_fee` is split out of protocol `fee`, so `fee_bps_total` must stay `95 + 30 = 125` (NOT `5125`!).
    2) `quote_amount_raw`, `virtual_quote_reserves_raw`, `real_quote_reserves_raw` decode cleanly after `quote_mint`.
    """
    import base64
    import struct
    from solders.pubkey import Pubkey
    from pump_aegis.ingest.pumpfun_decoder import ANCHOR_DISC_TRADE_EVENT, decode_program_logs

    mint = Pubkey.from_string("EqGESWHrH8bcDnQTjZHz91cjAsavpWfxaedzFF6whvie")
    user = Pubkey.new_unique()
    spcx = Pubkey.from_string("SPCXxcqXj6e5dJDVNovHN8744zkbhM2bYudU45BimGb")
    ix_b = b"sell"
    b = ANCHOR_DISC_TRADE_EVENT + bytes(mint) + struct.pack("<QQB", 0, 1_304_139_387_922, 0) + bytes(user)
    b += struct.pack("<q", 1_765_000_000)
    b += struct.pack("<4Q", 0, 423_452_118_308_011, 0, 143_552_118_308_011)
    b += bytes(32) + struct.pack("<QQ", 95, 1754) + bytes(Pubkey.new_unique()) + struct.pack("<QQ", 30, 554)
    b += bytes([0]) + struct.pack("<QQQq", 0, 0, 0, 0) + struct.pack("<I", len(ix_b)) + ix_b + bytes([0])
    # cashback=0, buyback_bps=5000 (50% of protocol fee = 877), n_shareholders=0
    b += struct.pack("<QQQQ", 0, 0, 5000, 877) + struct.pack("<I", 0)
    b += bytes(spcx)
    b += struct.pack("<QQQQQQQQ", 184_627, 59_763_563, 36_178_598, 30, 554, 57_386, 0, 0)

    logs = [
        "Program 6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P invoke [1]",
        "Program data: " + base64.b64encode(b).decode(),
    ]
    evs = decode_program_logs(logs, slot=100)
    assert len(evs) == 1
    ev = evs[0]
    assert ev.fee_bps_total == 125
    assert ev.buyback_bps == 5000
    assert ev.quote_mint == str(spcx)
    assert ev.quote_amount_raw == 184_627
    assert ev.virtual_quote_reserves_raw == 59_763_563
    assert ev.real_quote_reserves_raw == 36_178_598


def test_rpc_get_transaction_requests_max_supported_version_1() -> None:
    """Regression: Solana SIMD-0162 v1 transactions fail on RPCs if `maxSupportedTransactionVersion=0`."""
    import asyncio
    from pump_aegis.chain.rpc_client import MultiRpcClient, RpcEndpoint

    captured = {}

    async def fake_transport(url: str, payload: dict) -> dict:
        captured["method"] = payload["method"]
        captured["params"] = payload["params"]
        return {"jsonrpc": "2.0", "id": 1, "result": {"slot": 1, "meta": {"err": None}}}

    async def _run() -> None:
        cl = MultiRpcClient([RpcEndpoint("t", "http://localhost:8899")], transport=fake_transport)
        await cl.get_transaction("58FEPoygUPCJQrhC")
        await cl.close()

    asyncio.run(_run())
    assert captured["method"] == "getTransaction"
    assert captured["params"][1]["maxSupportedTransactionVersion"] == 1


def test_cohort_exit_breakeven_ratchet_underwater_exhaustion_and_timestop() -> None:
    """Regression for production log findings:
    1) +18% peak snapping back to +3% must trigger urgent breakeven exit (QUANTARK fix).
    2) Underwater orderflow exhaustion must emit EXIT_ALL_SL urgent=True, NOT EXIT_ALL_TRAIL (FUD fix).
    3) Default cohort SL floor is -18% and red/flat stagnant stop respects pos.max_hold_sec (65s).
    """
    from types import SimpleNamespace
    from pump_aegis.models import PositionLifecycleState

    cfg = StrategyConfig.load()
    esm = ExitStateMachine(cfg)

    def _filled_pos(structure: str = "S1", fill_p: float = 0.050, fill_ts: int = 1000):
        card = SignalCard(
            signal_id="s1",
            mint=MINT,
            structure=structure,
            branch="S1_B_CLEAN_WASHOUT",
            slot=100,
            block_time=fill_ts,
            elapsed_sec=15,
            dev_wallet="DEV",
            has_genesis_mint=True,
            curve_pct=45.0,
            peak_curve_pct=45.0,
            signal_price_sol_per_m=fill_p,
            live_vwap_sol_per_m=fill_p,
            u10s_buyers=10,
            net10s_sol=4.0,
            buyer_dispersion=0.80,
            organic_buyers_count=20,
            s01_supply_pct=5.0,
            s01_offload_ratio=0.0,
            s01_unexited_pct=0.0,
            live_purity_score=90.0,
            cabal_hold_pct=0.0,
            early_float_turnover=0.70,
            max_buy_slippage_pct=0.10,
            mm_syndicate_badge=None,
            target_channels=("BOT",),
            token_symbol="TEST",
        )
        pos = esm.create_pending_position(card, order_sol=0.08)
        esm.confirm_buy_fill(pos, fill_slot=101, fill_ts=fill_ts, fill_price_sol_per_m=fill_p)
        return pos

    tick = TickUpdateResult(is_valid_inner_swap=True)

    # 1. Breakeven ratchet: +18.5% peak -> pullback to +2.5% triggers urgent EXIT_ALL_TRAIL
    pos1 = _filled_pos()
    pos1.peak_price_sol_per_m = 0.050 * 1.185
    st1 = SimpleNamespace(last_price_sol_per_m=0.050 * 1.025, curve_pct=50.0, live_vwap_sol_per_m=0.050, net10s_sol=0.0)
    inst1 = esm.evaluate_cohort_tick(pos1, st1, tick, current_slot=110, current_ts=1010)  # type: ignore[arg-type]
    assert inst1 is not None
    assert inst1.reason == PositionLifecycleState.EXIT_ALL_TRAIL
    assert inst1.urgent_zero_ms is True

    # 2. Underwater orderflow exhaustion: emits EXIT_ALL_SL + urgent=True (NOT EXIT_ALL_TRAIL)
    pos2 = _filled_pos(structure="S2")
    st2 = SimpleNamespace(last_price_sol_per_m=0.045, curve_pct=42.0, live_vwap_sol_per_m=0.049, net10s_sol=-2.5)
    inst2 = esm.evaluate_cohort_tick(pos2, st2, tick, current_slot=140, current_ts=1020)  # type: ignore[arg-type]
    assert inst2 is not None
    assert inst2.reason == PositionLifecycleState.EXIT_ALL_SL
    assert inst2.urgent_zero_ms is True

    # 3. Tightened -18% default SL floor
    pos3 = _filled_pos()
    st3 = SimpleNamespace(last_price_sol_per_m=0.050 * 0.81, curve_pct=38.0, live_vwap_sol_per_m=0.040, net10s_sol=0.0)
    inst3 = esm.evaluate_cohort_tick(pos3, st3, tick, current_slot=120, current_ts=1008)  # type: ignore[arg-type]
    assert inst3 is not None
    assert inst3.reason == PositionLifecycleState.EXIT_ALL_SL
    assert inst3.urgent_zero_ms is True

    # 4. Flat/red pool exits at pos.max_hold_sec (65s), while +6% green pool gets up to 110s
    pos4 = _filled_pos()
    st4_red = SimpleNamespace(last_price_sol_per_m=0.049, curve_pct=44.0, live_vwap_sol_per_m=0.049, net10s_sol=0.0)
    inst4 = esm.evaluate_cohort_tick(pos4, st4_red, tick, current_slot=250, current_ts=1066)  # type: ignore[arg-type]
    assert inst4 is not None and inst4.reason == PositionLifecycleState.EXIT_ALL_TIMESTOP

    pos5 = _filled_pos()
    st5_green = SimpleNamespace(last_price_sol_per_m=0.050 * 1.06, curve_pct=48.0, live_vwap_sol_per_m=0.051, net10s_sol=0.5)
    inst5 = esm.evaluate_cohort_tick(pos5, st5_green, tick, current_slot=250, current_ts=1070)  # type: ignore[arg-type]
    assert inst5 is None  # green pool stays open past 65s up to 110s


def test_pre_buy_holder_token2022_and_cohort_poll_failsafe() -> None:
    """Regression:
    1) Unresolved `token_program=""` on Token-2022 mint must still match organic buyer Token-2022 ATA.
    2) `poll_cohort_offload_ratio` must fallback to Token-2022 ATA and fail-safe (return None) if all ATAs missing.
    """
    import base64
    from pump_aegis.chain.constants import TOKEN_2022_PROGRAM, associated_token_address, bonding_curve_pda

    buyer = str(Keypair().pubkey())
    whale2 = str(Keypair().pubkey())
    curve_ata_22 = str(associated_token_address(bonding_curve_pda(MINT), MINT, TOKEN_2022_PROGRAM))
    buyer_ata_22 = str(associated_token_address(buyer, MINT, TOKEN_2022_PROGRAM))

    def _spl_data(ui_amt: float) -> str:
        buf = bytearray(72)
        buf[64:72] = int(ui_amt * 1_000_000).to_bytes(8, "little")
        return base64.b64encode(bytes(buf)).decode()

    mode = {"case": "token2022_holder"}

    async def transport(url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        m = payload["method"]
        if m == "getTokenLargestAccounts":
            return {
                "result": {
                    "value": [
                        {"address": curve_ata_22, "amount": str(700_000_000_000_000)},
                        {"address": buyer_ata_22, "amount": str(31_000_000_000_000)},  # 3.1% organic Token-2022 buyer
                    ]
                }
            }
        if m == "getMultipleAccounts":
            addrs = payload["params"][0]
            if mode["case"] == "cohort_2022":
                vals = [
                    {"data": [_spl_data(50_000_000.0), "base64"], "lamports": 1, "owner": str(TOKEN_2022_PROGRAM)}
                    if a == buyer_ata_22
                    else None
                    for a in addrs
                ]
                return {"result": {"value": vals}}
            return {"result": {"value": [None for _ in addrs]}}
        return {"result": None}

    rpc = MultiRpcClient([RpcEndpoint("r", "https://rpc.local")], transport=transport)
    ex = PumpOrderExecutor(WALLET, rpc, TxBroadcaster([], rpc=rpc), BlockhashCache(rpc), ExecutionCfg(), SenderSettings())

    # 1. Empty token_program on Token-2022 mint -> matches buyer's Token-2022 ATA and PASSES
    ok, reason, _ = asyncio.run(
        ex.check_pre_buy_holder_safety(MINT, "", observed_buyer_ui={buyer: 31_000_000.0}, has_genesis=True, stealth_min_pct=1.5)
    )
    assert ok and reason == ""

    # 2. Cohort poll retries Token-2022 when legacy ATAs are all None -> sees 50M/100M = 0.5 offload (not 1.0!)
    mode["case"] = "cohort_2022"
    off = asyncio.run(ex.poll_cohort_offload_ratio(MINT, "", {buyer: 100_000_000.0}))
    assert off == 0.5

    # 3. Multiple whales all returning None with unknown token_program -> fail-safe None (not false 1.0 dump!)
    mode["case"] = "all_none"
    off_none = asyncio.run(ex.poll_cohort_offload_ratio(MINT, "", {buyer: 50_000_000.0, whale2: 50_000_000.0}))
    assert off_none is None


def test_shadow_inner_hold_skips_cohort_rpc_poll_and_diagnostics_session_scope(tmp_path: Path) -> None:
    """Regression:
    1) ShadowPaperTrader.maintenance_once skips cohort RPC polling during live HOLDING_INNER.
    2) build_diagnostic_report(..., since_ts=...) isolates current session from pre-restart history.
    """
    from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader
    from pump_aegis.models import PositionLifecycleState

    cfg = StrategyConfig.load()
    ecfg = ExecutionCfg(cohort_exit_enabled=True)
    trader = ShadowPaperTrader(cfg, ExitStateMachine(cfg), initial_balance_sol=2.0, exec_cfg=ecfg)
    st = TokenLiveState(MINT, cfg, ReputationStore(cfg))
    st.last_price_sol_per_m = 0.050
    st.token_program = str(TOKEN_PROGRAM)

    card = SignalCard(
        signal_id="s2",
        mint=MINT,
        structure="S1",
        branch="S1_B_CLEAN_WASHOUT",
        slot=10,
        block_time=int(time.time()),
        elapsed_sec=10,
        dev_wallet="DEV",
        has_genesis_mint=True,
        curve_pct=45.0,
        peak_curve_pct=45.0,
        signal_price_sol_per_m=0.050,
        live_vwap_sol_per_m=0.050,
        u10s_buyers=10,
        net10s_sol=3.0,
        buyer_dispersion=0.80,
        organic_buyers_count=20,
        s01_supply_pct=5.0,
        s01_offload_ratio=0.0,
        s01_unexited_pct=0.0,
        live_purity_score=95.0,
        cabal_hold_pct=0.0,
        early_float_turnover=0.70,
        max_buy_slippage_pct=0.10,
        mm_syndicate_badge=None,
        target_channels=("BOT",),
        token_symbol="TEST",
    )
    pos = trader.exit_machine.create_pending_position(card, order_sol=0.08)
    trader.exit_machine.confirm_buy_fill(pos, fill_slot=12, fill_ts=int(time.time()), fill_price_sol_per_m=0.050)
    pos.anchor_cohort_init = {str(Keypair().pubkey()): 25_000_000.0}
    trader.active_positions[MINT] = pos

    poll_calls = []

    async def fake_cohort_poll(mint: str, tp: str, init: Dict[str, float]) -> float:
        poll_calls.append(mint)
        return 0.0

    async def fake_amm_price(mint: str) -> float:
        return 0.050

    # Active inner pool -> must NOT fire RPC cohort poll!
    asyncio.run(trader.maintenance_once({MINT: st}, amm_price_fn=fake_amm_price, cohort_poll_fn=fake_cohort_poll))
    assert poll_calls == []

    # Outer moonbag -> MUST fire RPC cohort poll!
    pos.state = PositionLifecycleState.HOLDING_OUTER_MOONBAG
    asyncio.run(trader.maintenance_once({MINT: st}, amm_price_fn=fake_amm_price, cohort_poll_fn=fake_cohort_poll))
    assert poll_calls == [MINT]

    # Diagnostics session scoping
    audit = DiagnosticAuditLogger(tmp_path)
    audit.record_decision("POSITION_CLOSED", mint="OLD", exit_reason="EXIT_ALL_TP", realized_pnl_pct=50.0)
    old_lines = (tmp_path / "decisions.jsonl").read_text().splitlines()
    import json as _json
    rec0 = _json.loads(old_lines[0])
    rec0["ts"] = 1_000_000
    (tmp_path / "decisions.jsonl").write_text(_json.dumps(rec0) + "\n")
    audit.record_decision("POSITION_CLOSED", mint="NEW", exit_reason="EXIT_ALL_SL", realized_pnl_pct=-12.0)

    rep_all = build_diagnostic_report(tmp_path)
    rep_sess = build_diagnostic_report(tmp_path, since_ts=1_500_000)
    assert rep_all["funnel_counts"]["POSITION_CLOSED"] == 2
    assert rep_sess["funnel_counts"]["POSITION_CLOSED"] == 1
    assert rep_sess["adverse_selection"]["filled_mean_ev_pct"] == -12.0


