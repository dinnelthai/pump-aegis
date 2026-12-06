"""Unit tests for the 6 Global Lethal Gates (L1..L5), MM Whitelist Badges, and S1/S2/S3 Triggers."""

from __future__ import annotations

from pump_aegis.config import StrategyConfig
from pump_aegis.models import ChainEvent, EventKind, LethalGateCode
from pump_aegis.state.reputation_store import ReputationStore
from pump_aegis.state.token_live_state import TokenLiveState
from pump_aegis.strategy.lethal_gates import evaluate_lethal_gates
from pump_aegis.strategy.triggers_s1_s2_s3 import SpecialStructureEvaluator


def test_six_lethal_gates_and_mm_whitelist_badge() -> None:
    cfg = StrategyConfig.load()
    rep = ReputationStore.from_seed_dir(cfg)

    # 1. Gate L1: Factory Dev (prior_launches >= 1)
    dev_factory = "FactoryDev111111111111111111111111111111111"
    rep.register_new_genesis_dev(dev_factory)  # First launch
    st_l1 = TokenLiveState("PoolL1_11111111111111111111111111111111pump", cfg, rep)
    st_l1.apply_event(ChainEvent(mint=st_l1.mint, kind=EventKind.MINT, slot=10, block_time=1000, token_amount_ui=1e9, ori_sender=dev_factory))
    v_l1 = evaluate_lethal_gates(st_l1, cfg, 0.42)
    assert not v_l1.passed and v_l1.blocked_by == LethalGateCode.L1_FACTORY_DEV

    # 2. Gate L1b: Fresh burner dev (prior==0) unmasked in Slot 1 by SYN_0002 blacklist bundler bridge!
    st_l1b = TokenLiveState("PoolL1b11111111111111111111111111111111pump", cfg, rep)
    st_l1b.apply_event(ChainEvent(mint=st_l1b.mint, kind=EventKind.MINT, slot=20, block_time=2000, token_amount_ui=1e9, ori_sender="FreshBurnerDev99999999999999999999999999999"))
    # Known SYN_0002 BLACKLIST_BURNER_RUG_EMPIRE bridge wallet from seed_data/burner_syndicate_watchlist.json
    st_l1b.apply_event(
        ChainEvent(
            mint=st_l1b.mint,
            kind=EventKind.BUY,
            slot=21,
            block_time=2001,
            sol_amount=1.2,
            token_amount_ui=35_000_000.0,
            trader_wallet="6Kj5ChEZnyNjgATjjSvp8AveJRa9Nerjir2c4Nh2RVRp",
        )
    )
    v_l1b = evaluate_lethal_gates(st_l1b, cfg, 0.42)
    assert not v_l1b.passed and v_l1b.blocked_by == LethalGateCode.L1B_BURNER_BRIDGE

    # 3. MM Whitelist Syndicate (SYN_0005, 72.7% grad rate): NOT blocked, carries MM badge!
    st_mm = TokenLiveState("PoolMM_11111111111111111111111111111111pump", cfg, rep)
    st_mm.apply_event(ChainEvent(mint=st_mm.mint, kind=EventKind.MINT, slot=30, block_time=3000, token_amount_ui=1e9, ori_sender="FreshMMDev111111111111111111111111111111111"))
    st_mm.apply_event(
        ChainEvent(
            mint=st_mm.mint,
            kind=EventKind.BUY,
            slot=30,
            block_time=3000,
            sol_amount=0.8,
            token_amount_ui=25_000_000.0,
            trader_wallet="dDRTj2dBgkb2CGCAZdVuvN99ipnmcsSFHVsRt2SRbQw",  # SYN_0005 bridge
        )
    )
    v_mm = evaluate_lethal_gates(st_mm, cfg, 0.42)
    assert v_mm.passed is True
    assert v_mm.mm_syndicate_badge is not None and "SYN_0005" in v_mm.mm_syndicate_badge

    # 4. Gate L2: Ignore incinerator burn, block stealth >=1M wallet-to-wallet SPL transfer
    st_mm.apply_event(
        ChainEvent(
            mint=st_mm.mint,
            kind=EventKind.TRANSFER_OR_MIGRATION,
            slot=31,
            block_time=3002,
            token_amount_ui=5_000_000.0,
            ori_sender="FreshMMDev111111111111111111111111111111111",
            receiver="1nc1nerator11111111111111111111111111111111",
        )
    )
    assert evaluate_lethal_gates(st_mm, cfg, 0.42).passed is True
    st_mm.apply_event(
        ChainEvent(
            mint=st_mm.mint,
            kind=EventKind.TRANSFER_OR_MIGRATION,
            slot=32,
            block_time=3003,
            token_amount_ui=2_000_000.0,
            ori_sender="FreshMMDev111111111111111111111111111111111",
            receiver="StealthDumper111111111111111111111111111111",
        )
    )
    v_l2 = evaluate_lethal_gates(st_mm, cfg, 0.42)
    assert not v_l2.passed and v_l2.blocked_by == LethalGateCode.L2_STEALTH_SPL


def test_l4_mid_bleed_vs_clean_washout_and_s1_trigger() -> None:
    cfg = StrategyConfig.load()
    rep = ReputationStore(cfg)
    ev_engine = SpecialStructureEvaluator(cfg)
    mint = "CleanWashout111111111111111111111111111pump"
    st = TokenLiveState(mint, cfg, rep)

    st.apply_event(ChainEvent(mint=mint, kind=EventKind.MINT, slot=100, block_time=5000, token_amount_ui=1e9, ori_sender="CleanDev11111111111111111111111111111111111"))
    # Bundler buys 200M tokens (20% supply) at Slot 1
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.BUY, slot=101, block_time=5001, sol_amount=6.5, token_amount_ui=200_000_000.0, trader_wallet="BundlerA11111111111111111111111111111111111"))
    # Bundler sells 30% of bag (60M tokens) -> offload_ratio = 0.30 -> MUST trigger L4_MID_BLEED!
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.SELL, slot=105, block_time=5005, sol_amount=2.0, token_amount_ui=60_000_000.0, trader_wallet="BundlerA11111111111111111111111111111111111"))
    v_mid = evaluate_lethal_gates(st, cfg, 0.42)
    assert not v_mid.passed and v_mid.blocked_by == LethalGateCode.L4_MID_BLEED

    # Bundler dumps another 130M tokens -> total sold = 190M / 200M = 95% offload (>=85%), unexited = 1% (<=6%)!
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.SELL, slot=106, block_time=5006, sol_amount=4.2, token_amount_ui=130_000_000.0, trader_wallet="BundlerA11111111111111111111111111111111111"))
    assert not st.s01_mid_bleed

    # Now 9 distinct organic retail buyers step in across 3 consecutive slots pushing curve > 20% and price > vwap!
    cards = []
    for idx in range(9):
        buy_ev = ChainEvent(
            mint=mint,
            kind=EventKind.BUY,
            slot=110 + (idx // 3),
            block_time=5020 + idx,
            sol_amount=2.4,
            token_amount_ui=40_000_000.0,
            trader_wallet=f"RetailOrganicBuyer_{idx:02d}_111111111111111111111",
        )
        st.apply_event(buy_ev)
        cards.extend(ev_engine.evaluate_on_buy_swap(st, buy_ev))

    s1_cards = [c for c in cards if c.structure == "S1"]
    assert len(s1_cards) == 1
    assert s1_cards[0].branch == "S1_B_CLEAN_WASHOUT"
