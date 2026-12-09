"""Regression suite for anti-overfitting generalizations:
1. Behavioral <=2-slot buy-sell round-trip MEV detection & retroactive 10s/organic scrubbing (zero vanity prefix reliance).
2. Unified curve intervals (strategy_v2_1.toml single source of truth, zero live.toml double-clipping) & removal of hardcoded magic constants (68.0 / 35).
3. Fee-less Master 1 Genesis Co-Buy Behavioral Clustering (unmasks rotating-dev rugger cabals on pure ws_logs / Jito 5000-fee txs).
"""

from __future__ import annotations

import copy
from pathlib import Path

from pump_aegis.config import StrategyConfig
from pump_aegis.engine import PumpAegisEngine
from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader
from pump_aegis.live_config import load_live_config
from pump_aegis.models import ChainEvent, EventKind, LethalGateCode, PositionLifecycleState, SignalCard
from pump_aegis.state.reputation_store import ReputationStore
from pump_aegis.state.token_live_state import TickUpdateResult, TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine
from pump_aegis.strategy.lethal_gates import evaluate_lethal_gates
from pump_aegis.strategy.triggers_s1_s2_s3 import SpecialStructureEvaluator

REPO = Path(__file__).resolve().parents[1]


def test_behavioral_mev_roundtrip_scrubs_random_sandwich_bots_without_vanity_prefixes() -> None:
    """Item 1: Random-address bots round-tripping >=50% within <=2 slots are scrubbed; real holders & dev dumps are preserved."""
    cfg = StrategyConfig.load()
    assert cfg.denylist.vanity_mev_prefixes == ()
    assert cfg.protocol.mev_roundtrip_max_slots == 2
    assert cfg.protocol.mev_roundtrip_min_sell_ratio == 0.50

    rep = ReputationStore(cfg)
    mint = "BehavMevTest1111111111111111111111111111pump"
    dev = "CleanDevWallet111111111111111111111111111111"
    st = TokenLiveState(mint, cfg, rep)

    st.apply_event(ChainEvent(mint=mint, kind=EventKind.MINT, slot=100, block_time=1_000, token_amount_ui=1e9, ori_sender=dev))
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.BUY, slot=100, block_time=1_000, sol_amount=2.0, token_amount_ui=50_000_000.0, trader_wallet=dev))

    # 1. Real organic buyer buys 2.0 SOL (50M tokens) at slot 101, and later trims only 1% dust (500k < 50%) at slot 102 -> NOT MEV!
    real_holder = "OrganicHolderA111111111111111111111111111111"
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.BUY, slot=101, block_time=1_001, sol_amount=2.0, token_amount_ui=50_000_000.0, trader_wallet=real_holder))
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.SELL, slot=102, block_time=1_001, sol_amount=0.02, token_amount_ui=500_000.0, trader_wallet=real_holder))
    assert real_holder not in st.behavioral_mev_wallets
    assert real_holder in st.organic_buyers_seen
    assert st.u10s_buyers == 2  # dev + real_holder

    # 2. Random-pubkey sandwich bot buys 3.0 SOL (70M tokens) at slot 102 and sells 70M tokens at slot 104 (+2 slots, 100% >= 50%)!
    sandwich_bot = "BwWK17cbHxwWBKZkUYvzxLcNQ1YVyaRandomBot11111"
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.BUY, slot=102, block_time=1_002, sol_amount=3.0, token_amount_ui=70_000_000.0, trader_wallet=sandwich_bot))
    assert st.u10s_buyers == 3  # Before back-run sell lands, causally counted as buyer
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.SELL, slot=104, block_time=1_003, sol_amount=3.1, token_amount_ui=70_000_000.0, trader_wallet=sandwich_bot))

    # Retroactively scrubbed from 10s organic pulse, organic_buyers_seen, whale buy map, and genesis co-buy set!
    assert sandwich_bot in st.behavioral_mev_wallets
    assert st.is_mev_wallet(sandwich_bot) is True
    assert sandwich_bot not in st.organic_buyers_seen
    assert sandwich_bot not in st.wallet_cum_buy_sol
    assert sandwich_bot not in st._bundler_bridge_candidates
    assert sandwich_bot not in st._genesis_cobuy_wallets
    assert st.u10s_buyers == 2
    assert abs(st.buy10s_sol - 4.0) < 1e-6
    assert abs(st.sell10s_sol - 0.02) < 1e-6
    assert abs(st.cum_mev_sol - 6.1) < 1e-6

    # Subsequent trades by the same sandwich_bot are immediately treated as MEV on BUY too
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.BUY, slot=110, block_time=1_006, sol_amount=1.5, token_amount_ui=30_000_000.0, trader_wallet=sandwich_bot))
    assert st.u10s_buyers == 2
    assert abs(st.buy10s_sol - 4.0) < 1e-6

    # 3. Swing trader selling 4 slots later (slot 105 -> 109, > 2 slots) is NOT flagged as MEV
    swing_trader = "SwingTraderB11111111111111111111111111111111"
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.BUY, slot=105, block_time=1_004, sol_amount=1.0, token_amount_ui=20_000_000.0, trader_wallet=swing_trader))
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.SELL, slot=109, block_time=1_006, sol_amount=1.1, token_amount_ui=20_000_000.0, trader_wallet=swing_trader))
    assert swing_trader not in st.behavioral_mev_wallets
    assert swing_trader in st.organic_buyers_seen

    # 4. Dev wallet dumping within <=2 slots on a fresh launch is NEVER masked as MEV and still fires insider_sell_just_fired!
    mint_dev = "DevFastDump11111111111111111111111111111pump"
    st_dev = TokenLiveState(mint_dev, cfg, rep)
    st_dev.apply_event(ChainEvent(mint=mint_dev, kind=EventKind.MINT, slot=200, block_time=2_000, token_amount_ui=1e9, ori_sender=dev))
    st_dev.apply_event(ChainEvent(mint=mint_dev, kind=EventKind.BUY, slot=200, block_time=2_000, sol_amount=2.0, token_amount_ui=60_000_000.0, trader_wallet=dev))
    dev_dump = st_dev.apply_event(ChainEvent(mint=mint_dev, kind=EventKind.SELL, slot=201, block_time=2_001, sol_amount=1.8, token_amount_ui=55_000_000.0, trader_wallet=dev))
    assert dev not in st_dev.behavioral_mev_wallets
    assert dev_dump.insider_sell_just_fired is True

    # 5. copy.copy(st) preserves behavioral_mev_wallets cleanly (used by CA Inspector)
    st_copy = copy.copy(st)
    assert sandwich_bot in st_copy.behavioral_mev_wallets


def test_unified_curve_bounds_and_magic_number_elimination(tmp_path: Path, monkeypatch) -> None:
    """Item 2: Early 24% washout winners enter without 34% live.toml clipping; inner_runner_min_purity & copycat cooldown have zero hardcoded magic carve-outs."""
    monkeypatch.setenv("ZAN_API_KEY", "dummy_zan_key_1234567890")
    cfg = StrategyConfig.load()
    lcfg = load_live_config(REPO / "config" / "live.example.toml", dotenv_path=tmp_path / "empty.env")

    # 1. Single source of truth: strategy_v2_1.toml defines broad research bounds ([18, 65] S1, [20, 78] S2),
    #    while live.example.toml enforces v2.3 live band [42.0, 78.0] (wired into SpecialStructureEvaluator & ShadowPaperTrader)
    assert cfg.s1.curve_pct_min == 18.0 and cfg.s1.curve_pct_max == 65.0
    assert cfg.s2.curve_pct_min == 20.0 and cfg.s2.curve_pct_max == 78.0
    assert lcfg.execution.live_s1_s2_curve_min_pct == 42.0
    assert lcfg.execution.live_s1_s2_curve_max_pct == 78.0

    sh = ShadowPaperTrader(cfg, ExitStateMachine(cfg), order_sol=0.10, initial_balance_sol=2.0, exec_cfg=lcfg.execution)
    early_washout_card = SignalCard(
        signal_id="SIG_EARLY_24", mint="EarlyWashout2411111111111111111111111111pump",
        structure="S1", branch="S1_B_CLEAN_WASHOUT", slot=200, block_time=1_700_000_000, elapsed_sec=18,
        dev_wallet="Dev1", has_genesis_mint=True, curve_pct=24.5, peak_curve_pct=25.0,
        signal_price_sol_per_m=0.042, live_vwap_sol_per_m=0.040, u10s_buyers=12, net10s_sol=3.8,
        buyer_dispersion=0.88, organic_buyers_count=18, s01_supply_pct=15.0, s01_offload_ratio=0.96,
        s01_unexited_pct=0.6, live_purity_score=85.0, cabal_hold_pct=0.0, early_float_turnover=0.70,
        max_buy_slippage_pct=0.10, mm_syndicate_badge=None, target_channels=("BOT", "HUMAN"), token_symbol="WASH",
    )
    # Rejected under v2.3 live [42, 78] band; accepted once curve enters [42, 78]
    assert sh.on_bot_signal(early_washout_card) is None
    valid_washout_card = copy.copy(early_washout_card)
    valid_washout_card.signal_id = "SIG_VALID_45"
    valid_washout_card.curve_pct = 45.0
    valid_washout_card.peak_curve_pct = 45.0
    pos = sh.on_bot_signal(valid_washout_card)
    assert pos is not None

    # 2. Inner TP1 70/30 runner uses cfg.exit.inner_runner_min_purity (65.0) instead of hardcoded 68.0
    assert cfg.exit.inner_runner_min_purity == 65.0
    esm = ExitStateMachine(cfg)
    esm.confirm_buy_fill(pos, fill_slot=201, fill_ts=1_700_000_001, fill_price_sol_per_m=0.042)
    st_tp = TokenLiveState(pos.mint, cfg, ReputationStore(cfg))
    st_tp.curve_pct = 40.0
    st_tp.u10s_buyers = 10
    st_tp.live_purity_score = 66.2  # >= 65.0 config threshold (previously failed hardcoded 68.0!)
    st_tp.last_price_sol_per_m = 0.042 * 1.50
    inst = esm.evaluate_tick(pos, st_tp, TickUpdateResult(is_valid_inner_swap=True), 210, 1_700_000_010)
    assert inst is not None and inst.reason == PositionLifecycleState.HOLDING_INNER
    assert abs(inst.sell_fraction - 0.70) < 1e-6

    # 3. Copycat ticker cooldown has no hardcoded (u10s_buyers >= 35 & s01_unexited_pct <= 5.0) wash-bot loophole
    ev_eval = SpecialStructureEvaluator(cfg)
    rep = ReputationStore(cfg)
    st1 = TokenLiveState("OrigTicker111111111111111111111111111111pump", cfg, rep)
    st1.token_symbol = "PEPEAI"
    st2 = TokenLiveState("WashCopycat22222222222222222222222222222pump", cfg, rep)
    st2.token_symbol = "PEPEAI"
    st2.u10s_buyers = 45
    assert st2.s01_unexited_pct == 0.0
    assert "BOT" in ev_eval._resolve_channels("S2", "S2_VELOCITY_SURGE", st1.mint, st1, 10_000)
    assert "BOT" not in ev_eval._resolve_channels("S2", "S2_VELOCITY_SURGE", st2.mint, st2, 10_120)


def test_master1_feeless_genesis_cobuy_behavioral_clustering_blocks_l3() -> None:
    """Item 3: Under pure ws_logs (all gas_lamports=5000, sync_gas_buckets={}), Slot+3 rotating-dev early co-buy cabals (outside Master 5 Slot 0..2) are unmasked into L3."""
    eng = PumpAegisEngine(load_dev_history=False)
    cfg = eng.cfg
    assert cfg.master1_graph.cobuy_enabled is True

    sniper_a = "FeelessCabalSniperA1111111111111111111111111"
    sniper_b = "FeelessCabalSniperB1111111111111111111111111"

    # 3 rug pools with rotating fresh devs (prior=0), default gas=5000 (pure ws_logs!), and Slot +3 entry (outside Master 5 Slot 0..2!)
    for idx in range(3):
        mint = f"FeelessRugPool{idx}1111111111111111111111111pump"
        fresh_dev = f"RotatingFreshDev{idx}111111111111111111111111111"
        base_slot = 1_000 + idx * 100
        base_ts = 10_000 + idx * 1_000
        eng.process_event_sync(ChainEvent(mint=mint, kind=EventKind.MINT, slot=base_slot, block_time=base_ts, token_amount_ui=1e9, ori_sender=fresh_dev, gas_lamports=5000))
        # Coordinated early buys in Slot +3 (evades Master 5 Slot 0..2 bundler scan & has gas=5000 -> sync_gas_buckets stays empty!)
        eng.process_event_sync(ChainEvent(mint=mint, kind=EventKind.BUY, slot=base_slot + 3, block_time=base_ts + 1, sol_amount=1.2, token_amount_ui=38_000_000.0, trader_wallet=sniper_a, gas_lamports=5000))
        eng.process_event_sync(ChainEvent(mint=mint, kind=EventKind.BUY, slot=base_slot + 3, block_time=base_ts + 1, sol_amount=1.1, token_amount_ui=33_000_000.0, trader_wallet=sniper_b, gas_lamports=5000))
        # Retail victim buys, then cabal dumps >=85% without graduating
        eng.process_event_sync(ChainEvent(mint=mint, kind=EventKind.BUY, slot=base_slot + 6, block_time=base_ts + 5, sol_amount=2.0, token_amount_ui=50_000_000.0, trader_wallet=f"Victim{idx}_11111111111111111111111111111111", gas_lamports=5000))
        eng.process_event_sync(ChainEvent(mint=mint, kind=EventKind.SELL, slot=base_slot + 10, block_time=base_ts + 8, sol_amount=1.5, token_amount_ui=36_000_000.0, trader_wallet=sniper_a, gas_lamports=5000))
        eng.process_event_sync(ChainEvent(mint=mint, kind=EventKind.SELL, slot=base_slot + 11, block_time=base_ts + 9, sol_amount=1.3, token_amount_ui=31_000_000.0, trader_wallet=sniper_b, gas_lamports=5000))
        assert eng.active_pools[mint]._sync_gas_buckets == {}
        assert eng.active_pools[mint]._bundler_bridge_candidates == set()
        assert sniper_a in eng.active_pools[mint]._genesis_cobuy_wallets
        assert sniper_b in eng.active_pools[mint]._genesis_cobuy_wallets

    # Sweep dormant pools & trigger Master 1 graph refresh
    eng.sweep_dormant_pools(now_ts=20_000, run_graph_updates=True)
    eng.graph_updater.refresh_master1_cabals()

    assert eng.reputation.is_blacklist_burner_bridge(sniper_a) is False  # Master 5 did not catch Slot +3
    assert eng.reputation.is_cabal_wallet(sniper_a) is True
    assert eng.reputation.is_cabal_wallet(sniper_b) is True
    assert eng.reputation.is_serial_rugger(sniper_a) is True
    assert eng.reputation.is_serial_rugger(sniper_b) is True

    # 4th launch by another brand-new burner dev (prior=0): when sniper_a buys early in Slot +3 at default 5000 gas, Gate L3 blocks immediately!
    mint4 = "FeelessRugPool41111111111111111111111111pump"
    eng.process_event_sync(ChainEvent(mint=mint4, kind=EventKind.MINT, slot=2_000, block_time=25_000, token_amount_ui=1e9, ori_sender="BrandNewDev41111111111111111111111111111111", gas_lamports=5000))
    eng.process_event_sync(ChainEvent(mint=mint4, kind=EventKind.BUY, slot=2_003, block_time=25_001, sol_amount=0.8, token_amount_ui=25_000_000.0, trader_wallet=sniper_a, gas_lamports=5000))
    verdict = evaluate_lethal_gates(eng.active_pools[mint4], cfg, cfg.s1.min_buyer_dispersion)
    assert verdict.passed is False
    assert verdict.blocked_by == LethalGateCode.L3_RUGGER_CABAL

    # Negative control: two early buyers co-appearing across 3 GRADUATED winners are tagged cabal_wallets but NEVER serial_rugger!
    good_a = "HealthyEarlyAlphaA11111111111111111111111111"
    good_b = "HealthyEarlyAlphaB11111111111111111111111111"
    for g_idx in range(3):
        gm = f"GradWinnerPool{g_idx}1111111111111111111111111pump"
        gs = 3_000 + g_idx * 100
        gt = 30_000 + g_idx * 1_000
        eng.process_event_sync(ChainEvent(mint=gm, kind=EventKind.MINT, slot=gs, block_time=gt, token_amount_ui=1e9, ori_sender=f"GoodDev{g_idx}1111111111111111111111111111111111", gas_lamports=5000))
        eng.process_event_sync(ChainEvent(mint=gm, kind=EventKind.BUY, slot=gs + 3, block_time=gt + 1, sol_amount=1.0, token_amount_ui=30_000_000.0, trader_wallet=good_a, gas_lamports=5000))
        eng.process_event_sync(ChainEvent(mint=gm, kind=EventKind.BUY, slot=gs + 3, block_time=gt + 1, sol_amount=1.0, token_amount_ui=28_000_000.0, trader_wallet=good_b, gas_lamports=5000))
        eng.active_pools[gm].is_graduated = True
    eng.sweep_dormant_pools(now_ts=40_000, run_graph_updates=True)
    eng.graph_updater.refresh_master1_cabals()
    assert eng.reputation.is_serial_rugger(good_a) is False
    assert eng.reputation.is_serial_rugger(good_b) is False
