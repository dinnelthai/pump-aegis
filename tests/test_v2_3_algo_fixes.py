"""Unit tests for v2.3 algorithmic fixes:
1. Non-blocking async post-fill holder check (Shadow + Live)
2. Evaluator curve-band single source of truth & S2_V / S2_B decoupling
3. Post-entry insider sell tracking unblocking Inner TP1 70/30 runner for S1_B
4. Whale-grade Anchor Cohort filtering (SOL + supply %) & runner floor/orderflow break
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Tuple

from pump_aegis.config import HotReloadConfigManager
from pump_aegis.engine import PumpAegisEngine
from pump_aegis.execution.live_trader import LiveTrader
from pump_aegis.execution.order_executor import OrderResult
from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader
from pump_aegis.live_config import ExecutionCfg, LiveConfig
from pump_aegis.models import (
    ChainEvent,
    EventKind,
    PositionLifecycleState,
    PositionRecord,
    SignalCard,
)
from pump_aegis.risk.risk_manager import RiskManager
from pump_aegis.state.persistence import TradeStore
from pump_aegis.state.token_live_state import TickUpdateResult, TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine
from pump_aegis.strategy.triggers_s1_s2_s3 import SpecialStructureEvaluator

MINT_A = "AlgoV23MintA1111111111111111111111111111pump"
MINT_B = "AlgoV23MintB1111111111111111111111111111pump"


def _make_clean_state(mint: str, cfg: Any, *, curve_pct: float = 48.0, price: float = 0.05) -> TokenLiveState:
    st = TokenLiveState(mint, cfg, PumpAegisEngine(load_dev_history=False).reputation)
    st.has_genesis_mint = True
    st.genesis_ts = 1_700_000_000
    st.valid_swap_count = 40
    st.curve_pct = curve_pct
    st.peak_curve_pct = curve_pct
    st.peak_ts = 1_700_000_020
    st.last_price_sol_per_m = price
    st.live_vwap_sol_per_m = price * 0.98
    st.u10s_buyers = 14
    st.buy10s_sol = 5.0
    st.sell10s_sol = 0.5
    st.net10s_sol = 4.5
    st.live_purity_score = 86.0
    st.cabal_net_tokens = 0.0
    st.s01_init_tokens = 30_000_000.0
    st.s01_sold_tokens = 0.0
    st.bottom30_init_tokens = 100_000_000.0
    st.bottom30_sold_tokens = 70_000_000.0
    st.organic_buy_tx_count = 22
    for i in range(20):
        st.organic_buyers_seen.add(f"OrganicWallet{i:02d}")
    return st


def _sample_card(mint: str, *, structure: str = "S1", branch: str = "S1_B_CLEAN_WASHOUT", slot: int = 100, price: float = 0.05, curve_pct: float = 52.0) -> SignalCard:
    return SignalCard(
        signal_id="SIG_V23_1",
        mint=mint,
        structure=structure,
        branch=branch,
        slot=slot,
        block_time=1_700_000_100,
        elapsed_sec=30,
        dev_wallet="DevWallet1111111111111111111111111111111111",
        has_genesis_mint=True,
        curve_pct=curve_pct,
        peak_curve_pct=curve_pct,
        signal_price_sol_per_m=price,
        live_vwap_sol_per_m=price * 0.97,
        u10s_buyers=12,
        net10s_sol=3.5,
        buyer_dispersion=0.92,
        organic_buyers_count=20,
        s01_supply_pct=3.0,
        s01_offload_ratio=0.95,
        s01_unexited_pct=0.2,
        live_purity_score=85.0,
        cabal_hold_pct=0.0,
        early_float_turnover=0.70,
        max_buy_slippage_pct=0.10,
        mm_syndicate_badge=None,
        target_channels=("BOT", "HUMAN"),
        token_name="V23Coin",
        token_symbol="V23",
    )


def test_curve_band_single_source_of_truth_does_not_burn_s1_s2_below_min() -> None:
    cfg = HotReloadConfigManager().current
    ev_eval = SpecialStructureEvaluator(cfg, live_s1_s2_curve_min_pct=42.0, live_s1_s2_curve_max_pct=78.0)
    st = _make_clean_state(MINT_A, cfg, curve_pct=35.0, price=0.04)

    buy_35 = ChainEvent(mint=MINT_A, kind=EventKind.BUY, slot=100, block_time=1_700_000_025, sol_amount=1.0, token_amount_ui=25_000_000.0)
    cards_35 = ev_eval.evaluate_on_buy_swap(st, buy_35)
    assert cards_35 == []
    assert "S2" not in st.triggered_structures
    assert MINT_A not in ev_eval._s2_v_mints
    assert MINT_A not in ev_eval._s2_b_mints

    # Later when curve reaches 46%, S2_V fires without having been burned at 35%
    st.curve_pct = 46.0
    st.peak_curve_pct = 46.0
    st.peak_ts = 1_700_000_030
    buy_46 = ChainEvent(mint=MINT_A, kind=EventKind.BUY, slot=110, block_time=1_700_000_031, sol_amount=1.0, token_amount_ui=20_000_000.0)
    cards_46 = ev_eval.evaluate_on_buy_swap(st, buy_46)
    assert len(cards_46) == 1
    assert cards_46[0].branch == "S2_VELOCITY_SURGE"
    assert MINT_A in ev_eval._s2_v_mints
    assert "S2" not in st.triggered_structures  # S2_B remains available and triggered_structures stays compact for C99!

    # 20s after peak (>= branch_b_min_sec_since_peak=15s), S2_B_VWAP_CONSOLIDATION can still fire even after S2_V + clean washout
    st.live_vwap_sol_per_m = 0.04 * 0.95
    st.s01_first_sell_fired = True
    st.s01_sold_tokens = 28_000_000.0  # offload_ratio=93.3%, unexited=0.2%
    buy_consol = ChainEvent(mint=MINT_A, kind=EventKind.BUY, slot=130, block_time=1_700_000_050, sol_amount=1.0, token_amount_ui=20_000_000.0)
    cards_consol = ev_eval.evaluate_on_buy_swap(st, buy_consol)
    assert len(cards_consol) == 1
    assert cards_consol[0].branch == "S2_B_VWAP_CONSOLIDATION"
    assert MINT_A in ev_eval._s2_b_mints and "S2" in st.triggered_structures
    assert st.triggered_structures <= {"S1", "S2", "S3", "GRAD_WATCH"}


def test_inner_tp1_unblocked_for_s1_b_clean_washout_without_post_entry_insider_sell() -> None:
    cfg = HotReloadConfigManager().current
    ex_m = ExitStateMachine(cfg)
    st = _make_clean_state(MINT_A, cfg, curve_pct=58.0, price=0.05)
    # Pre-entry insider washout already fired before entry
    st.s01_first_sell_fired = True
    st.s01_sold_tokens = 30_000_000.0
    st.u10s_buyers = 10
    st.live_purity_score = 82.0

    card = _sample_card(MINT_A, structure="S1", branch="S1_B_CLEAN_WASHOUT", slot=100, price=0.05, curve_pct=58.0)
    pos = ex_m.create_pending_position(card, order_sol=0.1)
    ex_m.confirm_buy_fill(pos, fill_slot=101, fill_ts=1_700_000_101, fill_price_sol_per_m=0.05, entry_s01_sold_tokens=st.s01_sold_tokens)
    assert pos.entry_s01_sold_tokens == 30_000_000.0
    assert pos.post_entry_insider_sell is False

    # Price reaches +50% (> S1 tp_pct 45%) with NO new insider sell after entry -> Inner TP1 70/30 triggers!
    st.last_price_sol_per_m = 0.075
    st.curve_pct = 68.0
    inst = ex_m.evaluate_tick(pos, st, TickUpdateResult(is_valid_inner_swap=True), current_slot=110, current_ts=1_700_000_115)
    assert inst is not None
    assert inst.reason == PositionLifecycleState.HOLDING_INNER
    assert inst.sell_fraction == cfg.exit.inner_tp1_sell_fraction
    assert "Inner TP1" in inst.note

    # Backward compatibility of PositionRecord.from_dict() without new fields
    d = pos.to_dict()
    d.pop("entry_s01_sold_tokens", None)
    d.pop("post_entry_insider_sell", None)
    restored = PositionRecord.from_dict(d)
    assert restored.entry_s01_sold_tokens == 0.0
    assert restored.post_entry_insider_sell is False


def test_anchor_cohort_whale_filter_excludes_small_retail_and_dust() -> None:
    cfg = HotReloadConfigManager().current
    st = _make_clean_state(MINT_A, cfg, curve_pct=50.0, price=0.05)

    # S0/S1 dust wallet (below 0.5% supply = 5_000_000 tokens) should be excluded
    st.s01_holdings["S0Dust"] = 100_000.0
    st.wallet_net_tokens["S0Dust"] = 100_000.0
    # S0/S1 real holder
    st.s01_holdings["S0Real"] = 10_000_000.0
    st.wallet_net_tokens["S0Real"] = 10_000_000.0
    # Retail 1.2 SOL buyer (must be excluded when min_whale_sol=3.0)
    st.wallet_cum_buy_sol["Retail1"] = 1.2
    st.wallet_net_tokens["Retail1"] = 18_000_000.0
    # High-SOL flip trader who only holds 0.5% supply left (excluded by min_supply_pct=1.5%)
    st.wallet_cum_buy_sol["Flipper"] = 5.0
    st.wallet_net_tokens["Flipper"] = 5_000_000.0
    # True whale: 4.0 SOL and 2.0% supply (20M tokens)
    st.wallet_cum_buy_sol["Whale1"] = 4.0
    st.wallet_net_tokens["Whale1"] = 20_000_000.0

    cohort = st.snapshot_anchor_cohort(min_whale_sol=3.0, min_supply_pct=1.5)
    assert set(cohort.keys()) == {"S0Real", "Whale1"}


def test_shadow_async_post_fill_holder_check_non_blocking_and_emergency_exit(tmp_path: Path) -> None:
    cfg = HotReloadConfigManager().current
    ecfg = ExecutionCfg(
        pre_buy_holder_check=True,
        pre_buy_holder_check_async_post_fill=True,
        pre_buy_closed_ledger_bypass=True,
        cohort_exit_enabled=False,
    )
    gate = asyncio.Event()

    async def slow_bad_checker(*_args: Any, **_kwargs: Any) -> Tuple[bool, str, Dict[str, Any]]:
        await gate.wait()
        return False, "PRE_BUY_STEALTH_WHALE", {"stealth_pct": 8.2}

    async def _run() -> None:
        shadow = ShadowPaperTrader(cfg, ExitStateMachine(cfg), order_sol=0.1, ledger_path=tmp_path / "shadow.jsonl", exec_cfg=ecfg, holder_check_fn=slow_bad_checker)
        st = _make_clean_state(MINT_B, cfg, curve_pct=50.0, price=0.05)
        card = _sample_card(MINT_B, structure="S2", branch="S2_B_VWAP_CONSOLIDATION", slot=100, price=0.05, curve_pct=50.0)

        pos = shadow.on_bot_signal(card, st)
        assert pos is not None
        # Even though holder_check_fn hasn't resolved yet, buy fills immediately on next slot!
        shadow.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), slot=101, block_time=1_700_000_101)
        assert MINT_B in shadow.active_positions
        assert shadow.active_positions[MINT_B].state == PositionLifecycleState.HOLDING_INNER

        # Now async check resolves with violation -> triggers EXIT_ALL_EMERGENCY
        gate.set()
        await asyncio.sleep(0.02)
        active = shadow.active_positions[MINT_B]
        assert active.pending_exit is not None
        assert active.pending_exit.reason == PositionLifecycleState.EXIT_ALL_EMERGENCY
        assert "Async post-fill holder check failed" in active.pending_exit.note

    asyncio.run(_run())


def test_live_trader_async_post_fill_holder_check_triggers_emergency_sell(tmp_path: Path) -> None:
    cfg = HotReloadConfigManager().current
    live_cfg = LiveConfig()
    live_cfg.execution.pre_buy_holder_check = True
    live_cfg.execution.pre_buy_holder_check_async_post_fill = True
    live_cfg.execution.pre_buy_closed_ledger_bypass = True

    store = TradeStore(tmp_path / "live_v23.db")
    risk = RiskManager(live_cfg.risk, "canary", store)
    sold_calls: List[str] = []

    class FakeExec:
        balance_sol = 5.0
        simulate_only = False
        wallet_str = "Wallet111"

        async def resolve_mint_meta(self, mint: str, refresh: bool = False) -> Any:
            return SimpleNamespace(token_program="Tokenkeg", complete=False, is_cashback=False, is_mayhem=False)

        async def check_pre_buy_holder_safety(self, *_a: Any, **_kw: Any) -> Tuple[bool, str, Dict[str, Any]]:
            await asyncio.sleep(0.01)
            return False, "PRE_BUY_TOP10_CONCENTRATED", {"top10_pct": 48.0}

        async def buy(self, mint: str, spend: int, min_tokens: int, tp: str, **_kw: Any) -> OrderResult:
            return OrderResult(True, "CONFIRMED", "BUY", "CURVE", sig="SIG_BUY_V23", lamports_delta=-spend, token_delta_raw=2_000_000_000, price_sol_per_m=0.05, slot=101, block_time=1_700_000_101)

        async def sell_curve(self, mint: str, tokens: int, min_out: int, tp: str, *_a: Any, **_kw: Any) -> OrderResult:
            sold_calls.append(mint)
            return OrderResult(True, "CONFIRMED", "SELL", "CURVE", sig="SIG_SELL_V23", lamports_delta=98_000_000, token_delta_raw=-tokens, price_sol_per_m=0.049, slot=102, block_time=1_700_000_102)

    async def _run() -> None:
        lt = LiveTrader(cfg, ExitStateMachine(cfg), FakeExec(), risk, store, live_cfg, "canary")  # type: ignore[arg-type]
        st = _make_clean_state(MINT_B, cfg, curve_pct=50.0, price=0.05)
        card = _sample_card(MINT_B, structure="S2", branch="S2_B_VWAP_CONSOLIDATION", slot=100, price=0.05, curve_pct=50.0)
        pos = lt.on_bot_signal(card, st)
        assert pos is not None
        await lt.drain(timeout=2.0)
        assert sold_calls == [MINT_B]
        assert len(lt.closed_positions) == 1
        assert lt.closed_positions[0].exit_reason == PositionLifecycleState.EXIT_ALL_EMERGENCY.value

    try:
        asyncio.run(_run())
    finally:
        store.close()
