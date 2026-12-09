"""Tests for zero-cost RPC credit protection, ws_logs L2 safety guard, and closed-loop log telemetry."""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
from pathlib import Path
import time
from typing import Any, Dict, List

import orjson
import pytest
from solders.keypair import Keypair

from pump_aegis.chain.rpc_client import BlockhashCache, MultiRpcClient, RpcEndpoint
from pump_aegis.config import HotReloadConfigManager
from pump_aegis.diagnostics import DiagnosticAuditLogger, build_diagnostic_report
from pump_aegis.engine import PumpAegisEngine
from pump_aegis.execution.live_trader import LiveTrader
from pump_aegis.execution.order_executor import OrderResult, PumpOrderExecutor, TxBroadcaster
from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader
from pump_aegis.live_config import (
    ExecutionCfg,
    LiveConfig,
    RpcEndpointCfg,
    SenderSettings,
    StreamSourceCfg,
    load_live_config,
)
from pump_aegis.live_runner import LiveBotRunner
from pump_aegis.models import ChainEvent, EventKind, PositionLifecycleState, SignalCard
from pump_aegis.risk.risk_manager import RiskManager
from pump_aegis.state.persistence import TradeStore
from pump_aegis.state.token_live_state import TickUpdateResult, TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine

REPO = Path(__file__).resolve().parents[1]
MINT_TELEM = "TelemMint1111111111111111111111111111111pump"
MINT_MISS = "NearMissMint1111111111111111111111111111pump"


def _make_card(mint: str = MINT_TELEM, *, slot: int = 100, block_time: int = 1_700_000_100, price: float = 0.05) -> SignalCard:
    return SignalCard(
        signal_id="SIG_TELEM_1",
        mint=mint,
        structure="S2",
        branch="S2_VELOCITY_SURGE",
        slot=slot,
        block_time=block_time,
        elapsed_sec=20,
        dev_wallet="DevWallet1111111111111111111111111111111111",
        has_genesis_mint=True,
        curve_pct=42.0,
        peak_curve_pct=42.0,
        signal_price_sol_per_m=price,
        live_vwap_sol_per_m=price * 0.95,
        u10s_buyers=12,
        net10s_sol=3.5,
        buyer_dispersion=0.92,
        organic_buyers_count=20,
        s01_supply_pct=2.0,
        s01_offload_ratio=0.1,
        s01_unexited_pct=1.8,
        live_purity_score=86.0,
        cabal_hold_pct=0.0,
        early_float_turnover=0.68,
        max_buy_slippage_pct=0.10,
        mm_syndicate_badge=None,
        target_channels=("BOT", "HUMAN"),
        token_name="TelemCoin",
        token_symbol="TLM",
    )


def test_zero_cost_rpc_adaptive_idle_vs_active_intervals(tmp_path: Path) -> None:
    rpc = MultiRpcClient([RpcEndpoint(name="mock", url="http://127.0.0.1:1")])
    bh = BlockhashCache(rpc)
    assert bh.refresh_sec == 4.0

    lcfg = load_live_config(REPO / "config" / "live.example.toml", dotenv_path=tmp_path / "none.env")
    assert lcfg.execution.idle_wallet_balance_refresh_sec == 60.0
    assert lcfg.execution.idle_ghost_reconcile_interval_sec == 600.0
    assert lcfg.execution.ghost_active_window_sec == 120.0
    assert lcfg.execution.pre_buy_closed_ledger_bypass is False

    bal_calls = 0
    ghost_calls = 0
    kp = Keypair()
    ex = PumpOrderExecutor(kp, rpc, TxBroadcaster([], rpc=rpc), bh, lcfg.execution, SenderSettings())

    async def _fake_refresh() -> int:
        nonlocal bal_calls
        bal_calls += 1
        return 1_000_000_000

    ex.refresh_balance = _fake_refresh  # type: ignore[method-assign]
    cfg = HotReloadConfigManager().current
    store = TradeStore(str(tmp_path / "t.db"))
    trader = LiveTrader(cfg, ExitStateMachine(cfg), ex, RiskManager(lcfg.risk, "canary", store), store, lcfg, "canary")

    async def _fake_ghost() -> int:
        nonlocal ghost_calls
        ghost_calls += 1
        return 0

    trader.reconcile_ghost_positions = _fake_ghost  # type: ignore[method-assign]

    async def _run() -> None:
        # Initial boot (last_bal=0, last_ghost=0) runs immediately even on low monotonic uptime (t=10s)
        lb, lg = await trader._maintenance_housekeeping_once(10.0, 0.0, 0.0)
        assert (bal_calls, ghost_calls) == (1, 1)

        # Idle at t=30s (+20s): neither 60s idle balance nor 600s idle ghost fires
        lb, lg = await trader._maintenance_housekeeping_once(30.0, lb, lg)
        assert (bal_calls, ghost_calls) == (1, 1)

        # Idle at t=75s (+65s): 60s idle balance fires, 600s idle ghost still sleeping
        lb, lg = await trader._maintenance_housekeeping_once(75.0, lb, lg)
        assert (bal_calls, ghost_calls) == (2, 1)

        # Order activity at t=80s switches housekeeping into active fast mode (10s balance, 15s ghost)
        ex.last_order_mono = 80.0
        lb, lg = await trader._maintenance_housekeeping_once(91.0, lb, lg)
        assert (bal_calls, ghost_calls) == (3, 2)

        # Once active window (120s) expires at t=215s, falls back to 600s idle ghost interval
        lb, lg = await trader._maintenance_housekeeping_once(215.0, lb, lg)
        assert ghost_calls == 2

    asyncio.run(_run())


def test_ws_logs_auto_disables_closed_ledger_bypass_while_yellowstone_keeps_it(tmp_path: Path) -> None:
    kp = Keypair()
    kp_path = tmp_path / "kp.json"
    kp_path.write_text(json.dumps(list(bytes(kp))), encoding="utf-8")
    os.chmod(kp_path, 0o600)

    # Case 1: Pure ws_logs stream with pre_buy_closed_ledger_bypass=True -> auto-disabled by LiveBotRunner.build()
    cfg_ws = LiveConfig(
        run_mode="dryrun",
        keypair_path=str(kp_path),
        sqlite_path=str(tmp_path / "ws" / "aegis.db"),
        rpc_endpoints=[RpcEndpointCfg(name="mock", http_url="https://rpc.example.com")],
        stream_sources=[StreamSourceCfg(name="zan-ws", kind="ws_logs", url="wss://ws.example.com", enabled=True)],
        execution=ExecutionCfg(pre_buy_closed_ledger_bypass=True),
    )
    runner_ws = LiveBotRunner(cfg_ws)
    runner_ws.build(with_stream=True)
    assert cfg_ws.execution.pre_buy_closed_ledger_bypass is False

    # Case 2: helius_tx or yellowstone balance stream present -> preserves pre_buy_closed_ledger_bypass=True
    cfg_grpc = LiveConfig(
        run_mode="dryrun",
        keypair_path=str(kp_path),
        sqlite_path=str(tmp_path / "grpc" / "aegis.db"),
        rpc_endpoints=[RpcEndpointCfg(name="mock", http_url="https://rpc.example.com")],
        stream_sources=[
            StreamSourceCfg(name="zan-ws", kind="ws_logs", url="wss://ws.example.com", enabled=True),
            StreamSourceCfg(name="helius-enhanced", kind="helius_tx", url="wss://atlas.example.com", enabled=True),
        ],
        execution=ExecutionCfg(pre_buy_closed_ledger_bypass=True),
    )
    runner_grpc = LiveBotRunner(cfg_grpc)
    runner_grpc.build(with_stream=True)
    assert cfg_grpc.execution.pre_buy_closed_ledger_bypass is True


def test_closed_loop_telemetry_mae_fee_post_exit_and_near_miss_report(tmp_path: Path) -> None:
    log_dir = tmp_path / "logs"
    audit = DiagnosticAuditLogger(log_dir)
    cfg = HotReloadConfigManager().current
    ecfg = ExecutionCfg()
    scfg = SenderSettings()
    trader = ShadowPaperTrader(
        cfg,
        ExitStateMachine(cfg),
        order_sol=0.10,
        ledger_path=tmp_path / "shadow.jsonl",
        initial_balance_sol=2.0,
        audit=audit,
        exec_cfg=ecfg,
        sender_cfg=scfg,
    )
    eng = PumpAegisEngine(load_dev_history=False, trader=trader, audit=audit)
    eng.circuit_breaker.record_heartbeat()

    # 1) Open & fill a position, dip -8% (MAE), rally +18% (activates +15% breakeven ratchet), pull back to +1.5% (exit),
    #    then rip +45% within 60s post-exit (classic shakeout captured by POST_EXIT_OUTCOME!)
    st = TokenLiveState(MINT_TELEM, cfg, eng.reputation)
    st.has_genesis_mint = True
    st.curve_pct = 42.0
    st.last_price_sol_per_m = 0.050
    st.last_v_sol_lamports = 42_000_000_000
    eng.active_pools[MINT_TELEM] = st

    card = _make_card(MINT_TELEM, slot=100, block_time=1_700_000_100, price=0.050)
    pos = trader.on_bot_signal(card, st)
    assert pos is not None

    # Fill on Slot 101 at ~0.050
    st.last_price_sol_per_m = 0.050
    trader.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), 101, 1_700_000_101)
    assert MINT_TELEM in trader.active_positions
    fill_p = trader.active_positions[MINT_TELEM].fill_price_sol_per_m

    # Dip -8% below fill_p (MAE)
    st.last_price_sol_per_m = round(fill_p * 0.92, 8)
    trader.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), 103, 1_700_000_105)
    assert trader.active_positions[MINT_TELEM].trough_price_sol_per_m == pytest.approx(fill_p * 0.92, rel=1e-4)

    # Rally +25% above fill_p (arms v2.3 +24% -> +9% breakeven ratchet)
    st.last_price_sol_per_m = round(fill_p * 1.25, 8)
    trader.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), 106, 1_700_000_110)

    # Pull back to +8.5% above fill_p (<= +9% ratchet floor) -> triggers breakeven ratchet exit instruction
    st.last_price_sol_per_m = round(fill_p * 1.085, 8)
    trader.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), 108, 1_700_000_115)
    assert trader.active_positions[MINT_TELEM].pending_exit is not None

    # Confirm exit on Slot 109 at t=1_700_000_116
    closed = trader.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), 109, 1_700_000_116)
    assert closed is not None and closed.state == PositionLifecycleState.CLOSED
    assert closed.fee_tip_sol > 0.0
    assert MINT_TELEM in trader._post_exit_signals

    # Route post-exit ticks through C99 EngineRunner to verify ctx[16] wiring!
    eng.scope_guard._verified_set.add(MINT_TELEM)
    ev_rally = ChainEvent(
        mint=MINT_TELEM,
        kind=EventKind.BUY,
        slot=120,
        block_time=1_700_000_145,
        sol_amount=1.2,
        token_amount_ui=15_000_000.0,
        trader_wallet="PostExitBuyer1111111111111111111111111111111",
        precomputed_price_sol_per_m=round(fill_p * 1.60, 8),
        precomputed_vwap_sol_per_m=round(fill_p * 1.25, 8),
        precomputed_curve_pct=62.0,
        precomputed_is_valid_swap=1,
    )
    eng.process_event_sync(ev_rally)
    assert MINT_TELEM in trader._post_exit_signals  # 29s elapsed (<60s)

    ev_60s = ChainEvent(
        mint=MINT_TELEM,
        kind=EventKind.BUY,
        slot=185,
        block_time=1_700_000_178,
        sol_amount=0.8,
        token_amount_ui=9_500_000.0,
        trader_wallet="PostExitBuyer2222222222222222222222222222222",
        precomputed_price_sol_per_m=round(fill_p * 1.42, 8),
        precomputed_vwap_sol_per_m=round(fill_p * 1.30, 8),
        precomputed_curve_pct=68.0,
        precomputed_is_valid_swap=1,
    )
    eng.process_event_sync(ev_60s)
    assert MINT_TELEM not in trader._post_exit_signals  # >=60s finalized!
    assert len(trader._post_exit_outcomes) == 1

    # 2) Simulate a clean graduated NEAR_MISS_POOL that passed L1..L4, hit 100% curve, but never triggered S1/S2/S3
    st_miss = TokenLiveState(MINT_MISS, cfg, eng.reputation)
    st_miss.has_genesis_mint = True
    st_miss.is_graduated = True
    st_miss.curve_pct = 100.0
    st_miss.peak_curve_pct = 100.0
    st_miss.valid_swap_count = 55
    st_miss.live_purity_score = 88.5
    st_miss.organic_buy_tx_count = 14
    for i in range(11):  # 11 < s2.min_organic_buyers (14) -> LOW_ORGANIC_BUYERS hint
        st_miss.organic_buyers_seen.add(f"OrgBuyer{i:02d}11111111111111111111111111111111")
    eng.active_pools[MINT_MISS] = st_miss
    eng.finalize_all_pools(run_graph_updates=False)

    # 3) Inspect decisions.jsonl & build_diagnostic_report
    rows = [orjson.loads(ln) for ln in (log_dir / "decisions.jsonl").read_bytes().splitlines() if ln.strip()]
    by_ev: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        by_ev.setdefault(r["event"], []).append(r)

    closed_row = by_ev["POSITION_CLOSED"][0]
    assert closed_row["mae_pct"] == pytest.approx(-8.0, abs=0.05)
    assert closed_row["peak_gain_pct"] == pytest.approx(25.0, abs=0.05)
    assert closed_row["fee_tip_sol"] > 0.0

    pe_row = by_ev["POST_EXIT_OUTCOME"][0]
    assert pe_row["post_exit_peak_60s_pct"] > 40.0
    assert pe_row["shakeout_regret_pct"] > 40.0

    assert len(by_ev["NEAR_MISS_POOL"]) == 1
    nm_row = by_ev["NEAR_MISS_POOL"][0]
    assert nm_row["mint"] == MINT_MISS
    assert nm_row["is_graduated"] is True
    assert any(h.startswith("LOW_ORGANIC_BUYERS") for h in nm_row["missing_hints"])

    rep = build_diagnostic_report(log_dir)
    assert rep["execution_quality"]["mean_mae_pct"] == pytest.approx(-8.0, abs=0.05)
    assert rep["execution_quality"]["mean_mfe_pct"] == pytest.approx(25.0, abs=0.05)
    assert rep["execution_quality"]["total_fee_tip_sol"] > 0.0
    assert rep["post_exit_60s"]["tracked_count"] == 1
    assert rep["post_exit_60s"]["sl_ratchet_shakeout_count"] == 1
    assert rep["near_miss_pools"]["count"] == 1
    assert rep["near_miss_pools"]["graduated_count"] == 1
    assert rep["near_miss_pools"]["hint_breakdown"]["LOW_ORGANIC_BUYERS"] == 1


def test_live_trader_logs_mae_and_roundtrip_fee_tip_sol(tmp_path: Path) -> None:
    log_dir = tmp_path / "logs"
    audit = DiagnosticAuditLogger(log_dir)
    cfg = HotReloadConfigManager().current
    lcfg = LiveConfig(run_mode="canary", sqlite_path=str(tmp_path / "live.db"))
    rpc = MultiRpcClient([RpcEndpoint(name="mock", url="http://127.0.0.1:1")])
    bh = BlockhashCache(rpc)
    bh._value, bh._fetched_at = ("11111111111111111111111111111111", 999_999), time.monotonic()
    ex = PumpOrderExecutor(Keypair(), rpc, TxBroadcaster([], rpc=rpc), bh, lcfg.execution, lcfg.sender)
    store = TradeStore(lcfg.sqlite_path)
    trader = LiveTrader(cfg, ExitStateMachine(cfg), ex, RiskManager(lcfg.risk, "canary", store), store, lcfg, "canary")
    trader.audit = audit

    async def _fake_check(*args: Any, **kwargs: Any) -> Any:
        return True, "", {}

    async def _fake_buy(*args: Any, **kwargs: Any) -> OrderResult:
        return OrderResult(
            True,
            "CONFIRMED",
            "BUY",
            "CURVE",
            sig="BuySig11111111111111",
            slot=101,
            block_time=1_700_000_101,
            lamports_delta=-100_205_000,
            token_delta_raw=2_000_000_000_000,
            price_sol_per_m=0.050,
            priority_fee_lamports=100_000,
            tip_lamports=100_000,
        )

    async def _fake_sell(*args: Any, **kwargs: Any) -> OrderResult:
        return OrderResult(
            True,
            "CONFIRMED",
            "SELL",
            "CURVE",
            sig="SellSig1111111111111",
            slot=108,
            block_time=1_700_000_120,
            lamports_delta=85_000_000,
            token_delta_raw=-2_000_000_000_000,
            price_sol_per_m=0.042,
            priority_fee_lamports=150_000,
            tip_lamports=500_000,
        )

    ex.check_pre_buy_holder_safety = _fake_check  # type: ignore[method-assign]
    ex.buy = _fake_buy  # type: ignore[method-assign]
    ex.sell_curve = _fake_sell  # type: ignore[method-assign]

    st = TokenLiveState(MINT_TELEM, cfg, PumpAegisEngine(load_dev_history=False).reputation)
    st.token_program = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
    st.curve_pct = 45.0
    st.last_price_sol_per_m = 0.050

    async def _run() -> None:
        card = _make_card(MINT_TELEM, slot=100, block_time=1_700_000_100, price=0.050)
        trader.on_bot_signal(card, st)
        await trader.drain()
        assert MINT_TELEM in trader.active_positions

        # Price drops -16% -> triggers Hard SL (-15%)
        st.last_price_sol_per_m = 0.042
        trader.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), 107, 1_700_000_119)
        await trader.drain()
        assert len(trader.closed_positions) == 1

    asyncio.run(_run())
    closed_pos = trader.closed_positions[0]
    # Buy (100k prio + 100k tip + 5k base) + Sell (150k prio + 500k tip + 5k base) = 860,000 lamports = 0.00086 SOL
    assert closed_pos.fee_tip_sol == pytest.approx(0.00086, rel=1e-5)
    rows = [orjson.loads(ln) for ln in (log_dir / "decisions.jsonl").read_bytes().splitlines() if ln.strip()]
    p_closed = [r for r in rows if r["event"] == "POSITION_CLOSED"][0]
    assert p_closed["mae_pct"] == pytest.approx(-16.0, abs=0.05)
    assert p_closed["fee_tip_sol"] == pytest.approx(0.00086, rel=1e-5)
    assert MINT_TELEM in trader._post_exit_signals


def test_bootstrap_vps_config_supports_zan_api_keys_and_preserves_custom_limits(tmp_path: Path) -> None:
    spec = importlib.util.spec_from_file_location("bootstrap_vps_config", REPO / "scripts" / "bootstrap_vps_config.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "live.toml").write_text(
        (REPO / "config" / "live.example.toml").read_text(encoding="utf-8").replace('enabled = true\n\n[[stream_sources]]\nname = "helius-ws"', 'enabled = false\n\n[[stream_sources]]\nname = "helius-ws"'),
        encoding="utf-8",
    )
    (tmp_path / ".env").write_text(
        "ZAN_API_KEYS=https://api.zan.top/node/v1/solana/mainnet/keyAlpha111/,wss://api.zan.top/node/ws/v1/solana/mainnet/keyBeta222\n",
        encoding="utf-8",
    )

    probed: List[str] = []

    async def _fake_probe(key: str) -> str:
        probed.append(key)
        return "OK"

    res = mod.bootstrap_vps(tmp_path, probe_fn=_fake_probe)
    assert res["zan_ws"] == "OK"
    assert probed == ["keyAlpha111"]
    env_after = (tmp_path / ".env").read_text(encoding="utf-8")
    assert "ZAN_API_KEYS=keyAlpha111,keyBeta222" in env_after
    assert "PUMP_AEGIS_API_TOKEN=" in env_after

    toml_first = (tmp_path / "config" / "live.toml").read_text(encoding="utf-8")
    assert "max_total_exposure_sol = 0.35" in toml_first
    assert 'name = "zan-ws"' in toml_first and "enabled = true" in toml_first

    # User scales live risk limits back up to 1.0 SOL; re-running bootstrap_vps must NOT overwrite them!
    scaled = toml_first.replace("max_total_exposure_sol = 0.35", "max_total_exposure_sol = 1.0").replace("daily_loss_limit_sol = 0.3", "daily_loss_limit_sol = 1.0")
    (tmp_path / "config" / "live.toml").write_text(scaled, encoding="utf-8")
    mod.bootstrap_vps(tmp_path, probe_fn=_fake_probe)
    toml_second = (tmp_path / "config" / "live.toml").read_text(encoding="utf-8")
    assert "max_total_exposure_sol = 1.0" in toml_second
    assert "daily_loss_limit_sol = 1.0" in toml_second
