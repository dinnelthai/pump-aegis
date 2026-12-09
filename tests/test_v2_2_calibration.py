"""Regression suite for all 6 Pump-Aegis v2.2 (60-Day Empirical Calibration) upgrades:
1. Human push routing (`S2 + S1_B` only, no S3 naked chase) + `92%-96%` Graduation Bifurcation Watch cards + S3 purity/unexited gates
2. Uncapped outer-pool 40% moonbag trailing stop (`>=1.50x` activates 22% peak trail, rides 20x+ super-runners)
3. SQLite `reputation_snapshots` persistence & lossless multi-restart recovery (`dev_launch_counts`, `LIVE_SYN_*`, `SERIAL_RUGGER`)
4. `S2_B_VWAP_CONSOLIDATION` (15-60s post-peak above `1.02 * live_vwap` with zero insider sells)
5. 2-hop SPL stealth transfer bridge unmasking (`Dev -> Slot0 Bundler -> SPL Bridge`) + `reject_mayhem_coins = True` default
6. Canary `100k` Jito tip friction calibration (`5x` uncapped emergency tip) + `S1=0.8 / S2=1.2` Sharpe sizing tilt
"""

from __future__ import annotations

import asyncio
from pathlib import Path

from pump_aegis.chain.constants import TOKEN_PROGRAM
from pump_aegis.chain.rpc_client import BlockhashCache, MultiRpcClient, RpcEndpoint
from pump_aegis.config import StrategyConfig
from pump_aegis.engine import PumpAegisEngine
from pump_aegis.execution.order_executor import MintMeta, PumpOrderExecutor, TxBroadcaster
from pump_aegis.live_config import SenderCfg, load_live_config
from pump_aegis.models import (
    ChainEvent,
    CompletedPoolSummary,
    EventKind,
    LethalGateCode,
    PositionLifecycleState,
)
from pump_aegis.risk.risk_manager import RiskManager
from pump_aegis.signal_push.ws_notifier import format_telegram_signal_markdown
from pump_aegis.state.persistence import TradeStore
from pump_aegis.state.reputation_store import ReputationStore
from pump_aegis.state.token_live_state import TickUpdateResult, TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine
from pump_aegis.strategy.lethal_gates import evaluate_lethal_gates
from pump_aegis.strategy.triggers_s1_s2_s3 import SpecialStructureEvaluator

from tests.test_live_trader import MINT, WALLET, FakeExecutor, _card, _setup


def test_human_routing_s1b_only_s3_tightened_and_94_graduation_watch_cards() -> None:
    """Item 1: Human channel receives S2 + S1_B + GRAD_WATCH (never S1_A or S3); S3 blocks high insider bag & low purity."""
    cfg = StrategyConfig.load()
    assert cfg.runtime.human_enabled_structures == ("S2", "S1")
    assert cfg.runtime.human_s1_branches == ("S1_B_CLEAN_WASHOUT",)
    assert cfg.s3.max_elapsed_sec == 120 and cfg.s3.min_buyer_dispersion == 0.55
    assert cfg.s3.max_s01_unexited_pct == 12.0 and cfg.s3.min_live_purity_score == 65.0

    ev_eval = SpecialStructureEvaluator(cfg)
    assert ev_eval._resolve_channels("S1", "S1_A_LOCKED_BUNDLE", "MintA1111111111111111111111111111111111pump") == ("BOT",)
    assert ev_eval._resolve_channels("S1", "S1_B_CLEAN_WASHOUT", "MintB1111111111111111111111111111111111pump") == ("BOT", "HUMAN")
    assert ev_eval._resolve_channels("S2", "S2_B_VWAP_CONSOLIDATION", "MintC1111111111111111111111111111111111pump") == ("BOT", "HUMAN")
    assert ev_eval._resolve_channels("S3", "S3_FAST_SPRINT", "MintD1111111111111111111111111111111111pump") == ()
    assert ev_eval._resolve_channels("GRAD_WATCH", "GRAD_94_HEALTHY_60_40", "MintE1111111111111111111111111111111111pump") == ("HUMAN",)

    # 1a. S3 rejects fake sprint when s01_unexited_pct > 12.0% (e.g. 25% locked insider bag pumped to 80%)
    rep = ReputationStore(cfg)
    fake_mint = "FakeSprint11111111111111111111111111111pump"
    st_fake = TokenLiveState(fake_mint, cfg, rep)
    st_fake.apply_event(ChainEvent(mint=fake_mint, kind=EventKind.MINT, slot=10, block_time=1000, token_amount_ui=1e9, ori_sender="DevFake111111111111111111111111111111111111"))
    st_fake.apply_event(ChainEvent(mint=fake_mint, kind=EventKind.BUY, slot=10, block_time=1000, sol_amount=8.0, token_amount_ui=250_000_000.0, trader_wallet="DevFake111111111111111111111111111111111111"))
    s3_cards = []
    for i in range(10):
        ev = ChainEvent(mint=fake_mint, kind=EventKind.BUY, slot=15 + i, block_time=1010 + i, sol_amount=6.2, token_amount_ui=50_000_000.0, trader_wallet=f"OrgBuyer{i:02d}_111111111111111111111111111111")
        st_fake.apply_event(ev)
        s3_cards.extend(c for c in ev_eval.evaluate_on_buy_swap(st_fake, ev) if c.structure == "S3")
    assert s3_cards == []  # Blocked by s01_unexited_pct == 25.0% > 12.0%!

    # 1b. 92%-96% Graduation Bifurcation Watch card emits HUMAN-only whitelist & danger warning cards (never BOT entry)
    eng = PumpAegisEngine(load_dev_history=False)
    grad_mint = "GradWatch941111111111111111111111111111pump"
    eng.process_event_sync(ChainEvent(mint=grad_mint, kind=EventKind.MINT, slot=1, block_time=2000, token_amount_ui=1e9, ori_sender="CleanGradDev1111111111111111111111111111111"))
    # Early buyers accumulate bottom <30% curve (~26 SOL) and rotate >=85% float above 30% curve -> healthy turnover
    for e_idx in range(6):
        w_early = f"EarlyFloat{e_idx:02d}_11111111111111111111111111111"
        eng.process_event_sync(ChainEvent(mint=grad_mint, kind=EventKind.BUY, slot=5 + e_idx, block_time=2005 + e_idx, sol_amount=4.5, token_amount_ui=60_000_000.0, trader_wallet=w_early))
    for e_idx in range(5):
        w_early = f"EarlyFloat{e_idx:02d}_11111111111111111111111111111"
        eng.process_event_sync(ChainEvent(mint=grad_mint, kind=EventKind.SELL, slot=12 + e_idx, block_time=2012 + e_idx, sol_amount=4.4, token_amount_ui=58_000_000.0, trader_wallet=w_early))

    watch_cards = []
    for i in range(16):
        ev = ChainEvent(mint=grad_mint, kind=EventKind.BUY, slot=20 + i, block_time=2030 + i * 5, sol_amount=5.0, token_amount_ui=35_000_000.0, trader_wallet=f"GradBuyer{i:02d}_11111111111111111111111111111")
        watch_cards.extend(c for c in eng.process_event_sync(ev) if c.structure == "GRAD_WATCH")

    assert len(watch_cards) == 1
    wc = watch_cards[0]
    assert wc.branch == "GRAD_94_HEALTHY_60_40"
    assert wc.target_channels == ("HUMAN",) and wc.max_buy_slippage_pct == 0.0
    md = format_telegram_signal_markdown(wc)
    assert "毕业白名单观察卡" in md and "抽六留四" in md

    # Danger graduation watch card when SPL dispersion occurred prior to 92%-96%
    danger_mint = "DangerWatch1111111111111111111111111111pump"
    eng.process_event_sync(ChainEvent(mint=danger_mint, kind=EventKind.MINT, slot=1, block_time=3000, token_amount_ui=1e9, ori_sender="DangerDev1111111111111111111111111111111111"))
    eng.process_event_sync(ChainEvent(mint=danger_mint, kind=EventKind.TRANSFER_OR_MIGRATION, slot=2, block_time=3001, token_amount_ui=5_000_000.0, ori_sender="DangerDev1111111111111111111111111111111111", receiver="WhiteWallet11111111111111111111111111111111"))
    danger_cards = []
    for i in range(16):
        ev = ChainEvent(mint=danger_mint, kind=EventKind.BUY, slot=5 + i, block_time=3005 + i, sol_amount=5.1, token_amount_ui=35_000_000.0, trader_wallet=f"DangerBuyer{i:02d}_111111111111111111111111111")
        danger_cards.extend(c for c in eng.process_event_sync(ev) if c.structure == "GRAD_WATCH")
    assert len(danger_cards) == 1 and danger_cards[0].branch == "GRAD_94_DANGER_EXIT_100"
    assert "危险抢跑预警" in format_telegram_signal_markdown(danger_cards[0])


def test_outer_moonbag_rides_20x_super_runner_without_1_5x_cap() -> None:
    """Item 2: Outer 40% moonbag activates trailing stop at >=1.5x and captures 20x runner until 22% pullback."""
    cfg = StrategyConfig.load()
    exit_sm = ExitStateMachine(cfg)
    card = _card(MINT, 0.05)
    pos = exit_sm.create_pending_position(card, order_sol=0.25)
    exit_sm.confirm_buy_fill(pos, fill_slot=10, fill_ts=100, fill_price_sol_per_m=0.05)

    # Settle 94% bifurcation (sell 60% inner at 0.35 SOL/M, keep 40% moonbag)
    exit_sm._issue_exit(pos, PositionLifecycleState.BIFURCATION_94, 0.60, 20, 120, 0.35, False, "split")
    exit_sm.confirm_exit_fill(pos, exit_slot=21, exit_ts=121, exit_price_sol_per_m=0.35)
    assert pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG and pos.remaining_fraction == 0.40

    st = TokenLiveState(MINT, cfg, ReputationStore(cfg))
    st.is_outer_pool = True
    st.is_graduated = True
    tick = TickUpdateResult(is_outer_pool_swap=True)

    # Climb from 0.40 open -> 0.65 (1.625x >= 1.5x) -> 2.0 (5x) -> 8.0 (20x!) with minor 10% dip to 7.2 (<22% drawdown): NEVER exits early!
    for idx, p_out in enumerate([0.40, 0.65, 2.0, 8.0, 7.20], start=1):
        if st.outer_open_price_sol_per_m <= 0:
            st.outer_open_price_sol_per_m = p_out
        st.outer_last_price_sol_per_m = p_out
        st.outer_peak_price_sol_per_m = max(st.outer_peak_price_sol_per_m, p_out)
        assert exit_sm.evaluate_tick(pos, st, tick, 30 + idx, 130 + idx) is None

    # Pullback 25% from 8.0 peak -> 6.00 (<= 8.0 * 0.78 = 6.24) -> fires uncapped trailing exit at 15x open!
    st.outer_last_price_sol_per_m = 6.00
    inst = exit_sm.evaluate_tick(pos, st, tick, 40, 150)
    assert inst is not None and "UNCAPPED" in inst.note and inst.urgent_zero_ms is False
    exit_sm.confirm_exit_fill(pos, exit_slot=41, exit_ts=151, exit_price_sol_per_m=6.00)
    assert pos.state == PositionLifecycleState.CLOSED
    assert pos.realized_pnl_pct > 4_000.0  # Massive 20x right-tail preserved (previously clipped at +50% / 1500%)!


def test_reputation_store_sqlite_persistence_survives_multiple_restarts(tmp_path: Path) -> None:
    """Item 3: Incremental dev_launch_counts, LIVE_SYN_* bridges, and SERIAL_RUGGERs survive restarts losslessly."""
    db_path = tmp_path / "reputation_persist.db"
    store1 = TradeStore(db_path)
    eng1 = PumpAegisEngine(load_dev_history=False, store=store1)

    fresh_dev_1 = "LiveFactoryDev1_111111111111111111111111111"
    live_bridge = "LiveBurnerBridge999999999999999999999999999"
    cabal_a = "LiveGasRuggerA11111111111111111111111111111"
    cabal_b = "LiveGasRuggerB11111111111111111111111111111"

    # 1. Live genesis mint increments dev_launch_counts
    eng1.process_event_sync(ChainEvent(mint="Mint1_111111111111111111111111111111111pump", kind=EventKind.MINT, slot=1, block_time=1000, token_amount_ui=1e9, ori_sender=fresh_dev_1))

    # 2. L6 GraphUpdater discovers a new Master 5 burner bridge & Master 1 SERIAL_RUGGER pair and auto-persists to SQLite
    for k in range(3):
        eng1.graph_updater.ingest_completed_pool(
            CompletedPoolSummary(
                mint=f"LiveRug_{k}_11111111111111111111111111111pump",
                dev_wallet=f"RotBurnerDev_{k}_111111111111111111111111111",
                has_genesis_mint=True,
                is_graduated=False,
                genesis_slot=200 + k * 50,
                genesis_ts=2000 + k * 1000,
                end_ts=2400 + k * 1000,
                all_traders={live_bridge, cabal_a, cabal_b},
                bundler_bridge_candidates={live_bridge},
                insider_net_sol=3.0,
                sync_gas_buckets={(205 + k * 50, 1, 5450): {cabal_a, cabal_b}},
                wallet_buy_tokens={cabal_a: 10e6, cabal_b: 10e6},
                wallet_sell_tokens={cabal_a: 9.8e6, cabal_b: 9.8e6},
            )
        )
    eng1.graph_updater.refresh_master5_syndicates()
    eng1.graph_updater.refresh_master1_cabals()
    eng1.persist_reputation_snapshot(force=True)
    store1.close()

    # Restart #1: fresh engine restores from SQLite and immediately blocks L1, L1b, and L3!
    store2 = TradeStore(db_path)
    eng2 = PumpAegisEngine(load_dev_history=False, store=store2)
    assert eng2.reputation.get_dev_prior_launches(fresh_dev_1) == 1
    assert eng2.reputation.is_blacklist_burner_bridge(live_bridge) is True
    assert eng2.reputation.is_serial_rugger(cabal_a) is True and eng2.reputation.is_serial_rugger(cabal_b) is True

    # Run 2 observes a second dev and checkpoints on shutdown -> Restart #2 keeps BOTH Run 1 & Run 2 deltas!
    fresh_dev_2 = "LiveFactoryDev2_111111111111111111111111111"
    eng2.process_event_sync(ChainEvent(mint="Mint2_111111111111111111111111111111111pump", kind=EventKind.MINT, slot=500, block_time=9000, token_amount_ui=1e9, ori_sender=fresh_dev_2))
    eng2.persist_reputation_snapshot(force=True)
    store2.close()

    store3 = TradeStore(db_path)
    eng3 = PumpAegisEngine(load_dev_history=False, store=store3)
    assert eng3.reputation.get_dev_prior_launches(fresh_dev_1) == 1
    assert eng3.reputation.get_dev_prior_launches(fresh_dev_2) == 1
    assert eng3.reputation.is_blacklist_burner_bridge(live_bridge) is True
    assert eng3.reputation.is_serial_rugger(cabal_a) is True
    store3.close()


def test_s2b_vwap_consolidation_reignition_trigger() -> None:
    """Item 4: S2_B_VWAP_CONSOLIDATION fires when holding >=1.02 * live_vwap for 15-60s post-peak with 0 insider sells."""
    cfg = StrategyConfig.load()
    rep = ReputationStore(cfg)
    ev_eval = SpecialStructureEvaluator(cfg)
    mint = "S2BConsolidation11111111111111111111111pump"
    st = TokenLiveState(mint, cfg, rep)

    st.apply_event(ChainEvent(mint=mint, kind=EventKind.MINT, slot=100, block_time=1000, token_amount_ui=1e9, ori_sender="CleanDevS2B11111111111111111111111111111111"))
    # Initial wave of 10 organic buyers reaches ~40% peak at t=1009 (low price ~0.045 -> anchors VWAP low)
    for i in range(10):
        st.apply_event(ChainEvent(mint=mint, kind=EventKind.BUY, slot=105 + i, block_time=1001 + i, sol_amount=3.5, token_amount_ui=75_000_000.0, trader_wallet=f"Wave1Buyer{i:02d}_11111111111111111111111111111"))
    peak_cp = st.peak_curve_pct
    assert 38.0 <= peak_cp <= 45.0

    # Organic profit-taking pulls curve back ~12% (to ~35% < peak * 0.98, so S2-A breakout CANNOT fire!)
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.SELL, slot=120, block_time=1015, sol_amount=4.5, token_amount_ui=70_000_000.0, trader_wallet="Wave1Buyer00_11111111111111111111111111111"))

    # 25s after peak (t=1030..1036, sec_since_peak in [20..26]), 7 new buyers step in above 1.02 * live_vwap with +2.8 SOL net10s (< 9 buyers / 3.0 SOL of S2-A!)
    emitted = []
    for j in range(7):
        ev = ChainEvent(
            mint=mint,
            kind=EventKind.BUY,
            slot=150 + j,
            block_time=1030 + j,
            sol_amount=0.42,
            token_amount_ui=6_500_000.0,  # ~0.0646 SOL/M >> 1.02 * live_vwap (~0.048)
            trader_wallet=f"Wave2ConsolidationBuyer{j:02d}_1111111111111111",
        )
        st.apply_event(ev)
        emitted.extend(ev_eval.evaluate_on_buy_swap(st, ev))

    s2_cards = [c for c in emitted if c.structure == "S2"]
    assert len(s2_cards) == 1
    assert s2_cards[0].branch == "S2_B_VWAP_CONSOLIDATION"
    assert st.curve_pct < st.peak_curve_pct * cfg.s2.near_peak_curve_ratio  # Confirmed NOT near-peak S2-A!

    # Also verify S2-B triggers when the secondary re-ignition buy ITSELF reclaims/exceeds prior peak after 25s consolidation
    mint2 = "S2BNewHighBreak111111111111111111111111pump"
    st2 = TokenLiveState(mint2, cfg, rep)
    st2.apply_event(ChainEvent(mint=mint2, kind=EventKind.MINT, slot=10, block_time=2000, token_amount_ui=1e9, ori_sender="CleanDevS2B2_111111111111111111111111111111"))
    for i in range(10):
        st2.apply_event(ChainEvent(mint=mint2, kind=EventKind.BUY, slot=13 + i, block_time=2001 + i, sol_amount=2.5, token_amount_ui=60_000_000.0, trader_wallet=f"EarlyB{i:02d}_11111111111111111111111111111111"))
    st2.apply_event(ChainEvent(mint=mint2, kind=EventKind.SELL, slot=25, block_time=2012, sol_amount=1.8, token_amount_ui=35_000_000.0, trader_wallet="EarlyB00_11111111111111111111111111111111"))
    emitted2 = []
    for j in range(7):
        ev2 = ChainEvent(
            mint=mint2,
            kind=EventKind.BUY,
            slot=60 + j,
            block_time=2032 + j,
            sol_amount=0.40,
            token_amount_ui=6_000_000.0,
            trader_wallet=f"BreakB{j:02d}_11111111111111111111111111111111",
        )
        st2.apply_event(ev2)
        emitted2.extend(ev_eval.evaluate_on_buy_swap(st2, ev2))
    assert any(c.structure == "S2" and c.branch == "S2_B_VWAP_CONSOLIDATION" for c in emitted2)


def test_two_hop_spl_bridge_unmasking_and_mayhem_coin_rejection(tmp_path: Path) -> None:
    """Item 5: 2-hop `Dev -> Slot0 Bundler -> KnownBlacklistSPLBridge` triggers L1b & records bridge; mayhem coins rejected."""
    cfg = StrategyConfig.load()
    rep = ReputationStore.from_seed_dir(cfg)
    mint = "TwoHopSpl111111111111111111111111111111pump"
    st = TokenLiveState(mint, cfg, rep)

    dev = "FreshBurnerDevTwoHop11111111111111111111111"
    slot0_bundler = "CleanLookingBundler111111111111111111111111"
    known_blacklist_spl = "6Kj5ChEZnyNjgATjjSvp8AveJRa9Nerjir2c4Nh2RVRp"  # DEC06_SYN_0002 BLACKLIST_BURNER_RUG_EMPIRE

    st.apply_event(ChainEvent(mint=mint, kind=EventKind.MINT, slot=10, block_time=1000, token_amount_ui=1e9, ori_sender=dev))
    st.apply_event(ChainEvent(mint=mint, kind=EventKind.BUY, slot=10, block_time=1000, sol_amount=2.0, token_amount_ui=60_000_000.0, trader_wallet=slot0_bundler))
    assert st.seen_burner_empire_bridge is False

    # Slot0 bundler (NOT dev_wallet!) transfers 5M tokens to known blacklist SPL dumper
    st.apply_event(
        ChainEvent(
            mint=mint,
            kind=EventKind.TRANSFER_OR_MIGRATION,
            slot=14,
            block_time=1005,
            token_amount_ui=5_000_000.0,
            ori_sender=slot0_bundler,
            trader_wallet=slot0_bundler,
            receiver=known_blacklist_spl,
        )
    )
    assert st.seen_burner_empire_bridge is True
    assert known_blacklist_spl in st._spl_bridge_candidates
    verdict = evaluate_lethal_gates(st, cfg, 0.42)
    assert verdict.passed is False and verdict.blocked_by == LethalGateCode.L1B_BURNER_BRIDGE

    # Verify reject_mayhem_coins is True by default and blocks both state.is_mayhem and on-chain MintMeta.is_mayhem
    _cfg, _store, _risk, ex, trader, st_live = _setup(tmp_path)
    assert trader.live_cfg.execution.reject_mayhem_coins is True
    st_live.is_mayhem = True
    assert trader.on_bot_signal(_card(MINT, 0.04), st_live) is None
    assert trader.rejected_signals == 1

    # Also verify _run_buy cancels when token_program wasn't pre-populated and resolve_mint_meta discovers is_mayhem=True
    _cfg2, _store2, _risk2, _ex2, trader2, st_live2 = _setup(tmp_path / "mayhem_meta")
    st_live2.is_mayhem = False
    st_live2.token_program = ""

    class MayhemMetaExecutor(FakeExecutor):
        async def resolve_mint_meta(self, mint: str, refresh: bool = False) -> MintMeta:
            return MintMeta(mint=mint, token_program=str(TOKEN_PROGRAM), is_mayhem=True)

    trader2.executor = MayhemMetaExecutor()  # type: ignore[assignment]

    async def run_mayhem_buy() -> None:
        pos = trader2.on_bot_signal(_card(MINT, 0.04), st_live2)
        assert pos is not None
        await trader2.drain()

    asyncio.run(run_mayhem_buy())
    assert len(trader2.cancelled_buys) == 1
    assert trader2.cancelled_buys[0].exit_reason == "BUY_CANCELLED_MAYHEM_COIN"

    # Also verify PurePumpScopeGuard rejects Mayhem CreateEvent/TradeEvent at ingestion front door
    from pump_aegis.ingest.pumpfun_decoder import PurePumpScopeGuard

    guard = PurePumpScopeGuard(cfg)
    assert guard.allow_event(ChainEvent(mint="MayhemPool11111111111111111111111111111pump", kind=EventKind.MINT, slot=1, block_time=1, token_amount_ui=1e9, is_mayhem=True)) is False
    assert guard.rejected_mayhem_count == 1


def test_canary_tip_calibration_and_s2_s1_sharpe_sizing_tilt(tmp_path: Path, monkeypatch) -> None:
    """Item 6: 0.10 SOL canary uses 100k non-urgent tip, 500k (5x) uncapped urgent tip, and S1=0.8 / S2=1.2 sizing."""
    monkeypatch.setenv("HELIUS_API_KEY", "dummy")
    repo = Path(__file__).resolve().parents[1]
    lcfg = load_live_config(repo / "config" / "live.example.toml", dotenv_path=tmp_path / "empty.env")

    assert lcfg.sender.buy_tip_lamports == 100_000
    assert lcfg.sender.sell_tip_lamports == 100_000
    assert lcfg.sender.urgent_tip_multiplier == 5.0
    assert lcfg.execution.reject_mayhem_coins is True
    assert lcfg.risk.structure_size_multipliers == {"S1": 0.8, "S2": 1.2, "S3": 0.6}

    risk = RiskManager(lcfg.risk, "canary")
    c_s1 = _card(MINT, 0.03)
    c_s1.structure = "S1"
    c_s2 = _card(MINT, 0.03)
    c_s2.structure = "S2"
    assert risk.size_for(c_s1) == 0.08
    assert risk.size_for(c_s2) == 0.12

    rpc = MultiRpcClient([RpcEndpoint("r", "https://rpc.local", send=False)])
    bc = TxBroadcaster([SenderCfg("jito-ny", "jito", "https://jito.local/tx")], rpc=rpc)
    ex = PumpOrderExecutor(WALLET, rpc, bc, BlockhashCache(rpc), lcfg.execution, lcfg.sender)
    # Normal 0.10 SOL buy -> 100k lamports (0.10% friction); Urgent SL sell -> 500k lamports uncapped!
    assert ex._tip_lamports("BUY", urgent=False, notional_lamports=100_000_000) == 100_000
    assert ex._tip_lamports("SELL", urgent=False, notional_lamports=100_000_000) == 100_000
    assert ex._tip_lamports("SELL", urgent=True, notional_lamports=50_000_000) == 500_000


def test_moonbag_peak_watermark_persisted_across_restart(tmp_path: Path) -> None:
    """Hardening: 20x outer moonbag high-water mark (`outer_peak_price`) is persisted to SQLite during polling."""
    from tests.test_live_moonbag import MoonbagExecutor

    _cfg, store, _risk, _ex, trader, st = _setup(tmp_path)
    ex = MoonbagExecutor([0.06, 1.20])  # Opens at 0.06, climbs to 20x (1.20 SOL/M) without exiting yet
    trader.executor = ex  # type: ignore[assignment]

    async def run_before_crash() -> None:
        trader.on_bot_signal(_card(MINT, st.last_price_sol_per_m), st)
        await trader.drain()
        tick = st.apply_event(ChainEvent(mint=MINT, kind=EventKind.BUY, slot=300, block_time=2_030, sol_amount=0.5, token_amount_ui=15_000_000.0, trader_wallet="RetailX111111111111111111111111111111111111"))
        st.curve_pct = 95.0
        st.bottom30_init_tokens, st.bottom30_sold_tokens = 100.0, 90.0
        st.live_purity_score = 90.0
        trader.on_tick(st, tick, 300, 2_030)
        await trader.drain()
        trader.update_graduation_flag(MINT, True)
        await trader.maintenance_once({})  # 0.06 open
        await trader.maintenance_once({})  # 1.20 peak (20x)

    asyncio.run(run_before_crash())
    restored_rows = store.load_open_positions(mode="live")
    assert len(restored_rows) == 1
    assert restored_rows[0].outer_open_price == 0.06
    assert abs(restored_rows[0].outer_peak_price - 1.20) < 1e-9



def test_v2_2_ui_backend_name_symbol_close_and_attribution(tmp_path: Path) -> None:
    """Verify CreateEvent token_name/symbol passthrough, single-mint close API, branch attribution API, and OMEGA UI."""
    import base64
    import struct
    from types import SimpleNamespace
    from fastapi.testclient import TestClient

    from pump_aegis.engine import PumpAegisEngine
    from pump_aegis.ingest.pumpfun_decoder import ANCHOR_DISC_CREATE_EVENT, b58decode, decode_pumpfun_anchor_log_data
    from pump_aegis.server import create_signal_app
    from pump_aegis.signal_push.ws_notifier import format_telegram_signal_markdown

    def _borsh_str(s: str) -> bytes:
        b = s.encode("utf-8")
        return struct.pack("<I", len(b)) + b

    mint_b = b58decode(MINT)
    user_b = b58decode(str(WALLET.pubkey()))
    raw = (
        ANCHOR_DISC_CREATE_EVENT
        + _borsh_str("HyperCore AI")
        + _borsh_str("HYPER")
        + _borsh_str("https://arweave.net/hyper")
        + mint_b
        + user_b  # bonding_curve
        + user_b  # user
        + user_b  # creator
        + struct.pack("<q4Q", 1_700_000_000, 1_073_000_000_000_000, 30_000_000_000, 793_100_000_000_000, 1_000_000_000_000_000)
    )
    ev = decode_pumpfun_anchor_log_data(base64.b64encode(raw).decode("ascii"), slot=100, block_time=1_700_000_000)
    assert ev is not None
    assert ev.token_name == "HyperCore AI"
    assert ev.token_symbol == "HYPER"

    eng = PumpAegisEngine()
    eng.process_event_sync(ev)
    st = eng.active_pools[MINT]
    assert st.token_name == "HyperCore AI"
    assert st.token_symbol == "HYPER"

    # Build a signal card with symbol & verify Telegram markdown + shadow position passthrough
    card = _card(MINT, 0.04)
    card.token_name = st.token_name
    card.token_symbol = st.token_symbol
    card.branch = "S2_B_VWAP_CONSOLIDATION"
    md = format_telegram_signal_markdown(card)
    assert "$HYPER" in md

    pos = eng.shadow_trader.on_bot_signal(card, st)
    assert pos is not None
    assert pos.token_symbol == "HYPER"
    assert pos.token_name == "HyperCore AI"
    # Confirm fill so position is HOLDING_INNER in active_positions
    st.last_price_sol_per_m = 0.05
    st.curve_pct = 62.5
    eng.shadow_trader.exit_machine.confirm_buy_fill(pos, 101, 1_700_000_002, 0.04)
    eng.shadow_trader._pending_buys.pop(MINT, None)
    eng.shadow_trader.active_positions[MINT] = pos

    app = create_signal_app(engine=eng, api_token="secret123")
    client = TestClient(app)

    # 1. OMEGA UI served on / and /api/dashboard works in a single roundtrip
    home = client.get("/")
    assert home.status_code == 200
    assert "AEGIS OMEGA" in home.text
    assert "/api/dashboard" in home.text
    dash = client.get("/api/dashboard")
    assert dash.status_code == 200
    assert len(dash.json()["active"]) == 1

    # 2. /api/positions enriches active position with live curve, unrealized PnL, and symbol
    p_resp = client.get("/api/positions").json()
    assert len(p_resp["active"]) == 1
    assert p_resp["active"][0]["token_symbol"] == "HYPER"
    assert p_resp["active"][0]["live_curve_pct"] == 62.5
    assert p_resp["active"][0]["unrealized_pnl_pct"] == 25.0

    # 3. Single-mint close requires X-Aegis-Token and settles position
    unauth = client.post(f"/api/positions/{MINT}/close")
    assert unauth.status_code == 401
    closed_resp = client.post(f"/api/positions/{MINT}/close", headers={"X-Aegis-Token": "secret123"})
    assert closed_resp.status_code == 200
    assert closed_resp.json()["closed"] is True

    # 4. /api/attribution aggregates the closed S2_B_VWAP_CONSOLIDATION trade
    attr_resp = client.get("/api/attribution").json()
    assert len(attr_resp["branches"]) == 1
    assert attr_resp["branches"][0]["branch"] == "S2_B_VWAP_CONSOLIDATION"
    assert attr_resp["branches"][0]["trades"] == 1


def test_shadow_realistic_bankroll_and_diagnostics_funnel(tmp_path: Path) -> None:
    """Verify 2.0 SOL realistic shadow bankroll, RiskManager sizing/kill-switch, and 24h diagnostics report."""
    from types import SimpleNamespace
    from fastapi.testclient import TestClient

    from pump_aegis.diagnostics import DiagnosticAuditLogger, build_diagnostic_report
    from pump_aegis.engine import PumpAegisEngine
    from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader
    from pump_aegis.live_config import RiskCfg
    from pump_aegis.server import create_signal_app

    cfg = StrategyConfig.load()
    audit = DiagnosticAuditLogger(tmp_path / "logs")
    rcfg = RiskCfg(
        order_sol=0.10,
        allowed_structures=["S1", "S2"],
        structure_size_multipliers={"S1": 0.8, "S2": 1.2},
        max_total_exposure_sol=0.35,
        daily_loss_limit_sol=0.30,
        kill_switch_file=str(tmp_path / "KILL_SWITCH"),
    )
    risk = RiskManager(rcfg, "shadow")
    sh = ShadowPaperTrader(
        cfg,
        ExitStateMachine(cfg),
        order_sol=0.10,
        ledger_path=tmp_path / "shadow.jsonl",
        initial_balance_sol=2.0,
        risk=risk,
        audit=audit,
    )
    eng = PumpAegisEngine(trader=sh, audit=audit)
    assert sh.wallet_balance_sol == 2.0

    # Emit an S2 bot signal -> sizes at 0.12 SOL and reduces available wallet_balance_sol to 1.88 SOL
    st = TokenLiveState(MINT, cfg, eng.reputation)
    st.has_genesis_mint = True
    st.last_price_sol_per_m = 0.04
    eng.active_pools[MINT] = st
    card = _card(MINT, 0.04)
    card.structure = "S2"
    card.branch = "S2_B_VWAP_CONSOLIDATION"
    audit.record_decision("SIGNAL_EMITTED", mint=MINT, structure="S2", branch=card.branch)
    pos = sh.on_bot_signal(card, st)
    assert pos is not None and pos.order_sol == 0.12
    assert sh.wallet_balance_sol == 1.88

    # Advance 1 slot to fill buy (+2.5% slippage), then trigger & fill +30% TP exit
    tick = st.apply_event(ChainEvent(mint=MINT, kind=EventKind.BUY, slot=card.slot + 1, block_time=card.block_time + 1, sol_amount=0.5, token_amount_ui=12_195_121.0, trader_wallet="BuyerA1111111111111111111111111111111111111"))
    sh.on_tick(st, tick, card.slot + 1, card.block_time + 1)
    assert MINT in sh.active_positions

    asyncio.run(sh.flatten_all("TEST_FLATTEN"))
    assert len(sh.closed_positions) == 1
    assert sh.open_exposure_sol() == 0.0

    rep = build_diagnostic_report(tmp_path / "logs")
    assert rep["funnel_counts"]["SIGNAL_EMITTED"] == 1
    assert rep["funnel_counts"]["PENDING_BUY_CREATED"] == 1
    assert rep["funnel_counts"]["BUY_FILLED"] == 1
    assert rep["funnel_counts"]["POSITION_CLOSED"] == 1
    assert rep["execution_quality"]["filled_count"] == 1

    app = create_signal_app(eng)
    app.state.runner = SimpleNamespace(audit=audit, stream=None)
    client = TestClient(app)
    diag_http = client.get("/api/diagnostics")
    assert diag_http.status_code == 200
    assert diag_http.json()["funnel_counts"]["POSITION_CLOSED"] == 1


def test_code_review_hardening_fixes(tmp_path: Path) -> None:
    """Verify no _last_prices leak, 5-slot live fill window, outer moonbag archive protection, and 409 replay guard."""
    from types import SimpleNamespace
    from fastapi.testclient import TestClient

    from pump_aegis.engine import PumpAegisEngine
    from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader
    from pump_aegis.server import create_signal_app

    cfg = StrategyConfig.load()
    sh = ShadowPaperTrader(
        cfg,
        ExitStateMachine(cfg),
        order_sol=0.10,
        initial_balance_sol=2.0,
        live_pending_timeout_slots=5,
    )
    eng = PumpAegisEngine(trader=sh)

    # 1. Unbought tokens must NOT populate sh._last_prices (zero memory leak)
    other_mint = "Unbought1111111111111111111111111111111pump"
    st_other = TokenLiveState(other_mint, cfg, eng.reputation)
    t_other = st_other.apply_event(ChainEvent(mint=other_mint, kind=EventKind.BUY, slot=10, block_time=100, sol_amount=1.0, token_amount_ui=30_000_000.0, trader_wallet="W111111111111111111111111111111111111111111"))
    sh.on_tick(st_other, t_other, 10, 100)
    assert other_mint not in sh._last_prices

    # 2. 4-slot (1.6s) swap lag fills cleanly under live_pending_timeout_slots=5 instead of timing out at 2 slots
    st = TokenLiveState(MINT, cfg, eng.reputation)
    st.last_price_sol_per_m = 0.04
    eng.active_pools[MINT] = st
    card = _card(MINT, 0.04)
    pos = sh.on_bot_signal(card, st)
    assert pos is not None
    t_fill = st.apply_event(ChainEvent(mint=MINT, kind=EventKind.BUY, slot=card.slot + 4, block_time=card.block_time + 2, sol_amount=0.4, token_amount_ui=10_000_000.0, trader_wallet="W222222222222222222222222222222222222222222"))
    sh.on_tick(st, t_fill, card.slot + 4, card.block_time + 2)
    assert MINT in sh.active_positions

    # 3. Transition to HOLDING_OUTER_MOONBAG and verify 15m inner-curve archive does NOT close outer moonbag
    pos.state = PositionLifecycleState.HOLDING_OUTER_MOONBAG
    pos.remaining_fraction = 0.40
    pos.outer_open_price = 0.10
    pos.outer_peak_price = 0.30
    sh._last_prices[MINT] = 0.25
    assert sh.force_settle_dormant_pool(st) is None
    assert MINT in sh.active_positions

    # Remove inner pool from active_pools and verify /api/positions still computes unrealized_pnl_pct from outer fallback
    eng.active_pools.pop(MINT, None)
    app = create_signal_app(eng, api_token="tok")
    app.state.runner = SimpleNamespace(audit=None, stream=None)
    client = TestClient(app)
    pos_json = client.get("/api/positions").json()
    assert len(pos_json["active"]) == 1
    assert pos_json["active"][0]["unrealized_pnl_pct"] > 0

    # 4. /api/replay-demo is blocked (409) when live stream runner is attached
    rep_res = client.post("/api/replay-demo", headers={"X-Aegis-Token": "tok"})
    assert rep_res.status_code == 409

    # 5. Single-mint close works cleanly even after inner pool was evicted from active_pools
    cl_res = client.post(f"/api/positions/{MINT}/close", headers={"X-Aegis-Token": "tok"})
    assert cl_res.status_code == 200 and cl_res.json()["closed"] is True
    assert MINT not in sh._last_prices


def test_overnight_telemetry_fixes(tmp_path: Path) -> None:
    """Verify 2GB memory caps, 1.2s active shadow curve fill, ZAN fast-dedup, GRAD_WATCH anti-spam, and evicted-pool guard."""
    import json
    from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader
    from pump_aegis.graph_worker.syndicate_updater import SyndicateGraphUpdater
    from pump_aegis.ingest.live_sources import MultiSourceStream, WsLogsSource, _FAST_ERR_NULL_RE, _FAST_SIG_RE, parse_logs_notification
    from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker

    cfg = StrategyConfig.load()

    # 1. SyndicateGraphUpdater & ReputationStore enforce strict memory caps
    rep = ReputationStore(cfg)
    rep.max_rolling_events = 25
    gu = SyndicateGraphUpdater(cfg, rep, max_archived_pools=500)
    for i in range(620):
        gu._record_pool_no_refresh(
            CompletedPoolSummary(
                mint=f"PoolCap{i:04d}1111111111111111111111111111pump",
                dev_wallet=f"Dev{i:04d}11111111111111111111111111111111",
                has_genesis_mint=True,
                is_graduated=False,
                genesis_slot=100 + i,
                genesis_ts=1000 + i,
                end_ts=1010 + i,
                all_traders={f"W{i % 40:02d}_111111111111111111111111111111111"},
            )
        )
    assert gu.archived_pools_count == 500
    assert len(rep._rolling_events) <= 25

    # 2. Active curve-impact buy fill settles quiet pending buys at ~1.2s without waiting for another trader
    sh = ShadowPaperTrader(cfg, ExitStateMachine(cfg), order_sol=0.12, initial_balance_sol=2.0, active_fill_after_sec=0.4)
    quiet_mint = "QuietPool1111111111111111111111111111111pump"
    st_q = TokenLiveState(quiet_mint, cfg, rep)
    st_q.last_price_sol_per_m = 0.050
    st_q.last_v_sol_lamports = 40_000_000_000  # 40 SOL virtual reserves -> +0.30% curve impact on 0.12 SOL
    st_q.last_v_tok_raw = 800_000_000_000_000
    st_q.last_event_slot = 500
    pos_q = sh.on_bot_signal(_card(quiet_mint, 0.050), st_q)
    assert pos_q is not None and quiet_mint in sh._pending_buys
    sh._pending_buys[quiet_mint].created_mono -= 1.5
    updated = asyncio.run(sh.maintenance_once({quiet_mint: st_q}))
    assert len(updated) == 1 and quiet_mint in sh.active_positions
    assert abs(sh.active_positions[quiet_mint].fill_price_sol_per_m - 0.050 * (1.0 + 0.12 / 40.0)) < 1e-9

    # 3. ZAN duplicate `ws_logs` JSON frame short-circuits before json.loads / queue put
    src_a = WsLogsSource("helius-ws", "wss://example.invalid")
    src_b = WsLogsSource("zan-ws", "wss://example.invalid")
    ms = MultiSourceStream([src_a, src_b], StreamCircuitBreaker())
    assert src_b.fast_dedup_fn is not None
    sig = "5VKfFwbqCCc17mLS9xYv7kZ8nQp2Rt4Wx6Yz1Ab3Cd5Ef7Gh9Jk2Lm4Np6Qr8St1Uv3Wx5Yz7Ab9Cd2Ef4Gh6Jk8"
    raw_frame = json.dumps(
        {
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {"result": {"context": {"slot": 123}, "value": {"signature": sig, "err": None, "logs": []}}},
        }
    )
    env1 = parse_logs_notification(raw_frame, "helius-ws")
    assert env1 is not None
    ms.ingest_envelope(env1)
    m_sig = _FAST_SIG_RE.search(raw_frame)
    assert m_sig is not None and _FAST_ERR_NULL_RE.search(raw_frame)
    assert src_b.fast_dedup_fn(m_sig.group(1)) is True
    assert ms.duplicate_txs == 1

    # 4. GRAD_WATCH blocks 4-buyer self-bundled clones ("Singularity Inu") + slim telemetry_snapshot omits mint arrays
    eng = PumpAegisEngine(load_dev_history=False, require_observed_create=True)
    clone_mint = "CloneSpam1111111111111111111111111111111pump"
    eng.process_event_sync(ChainEvent(mint=clone_mint, kind=EventKind.MINT, slot=1, block_time=100, token_amount_ui=1e9, ori_sender="CloneDev11111111111111111111111111111111111"))
    clone_cards = []
    for k in range(5):
        ev_c = ChainEvent(mint=clone_mint, kind=EventKind.BUY, slot=2 + k, block_time=101 + k, sol_amount=16.5, token_amount_ui=150_000_000.0, trader_wallet=f"CloneB{k}_1111111111111111111111111111111111")
        clone_cards.extend(eng.process_event_sync(ev_c))
    assert [c for c in clone_cards if c.structure == "GRAD_WATCH"] == []
    slim_snap = eng.telemetry_snapshot(include_signal_mints=False)
    assert "signals_by_structure" not in slim_snap and "signal_counts" in slim_snap

    # 5. Dormant evicted inner pool waking up later does not spam NO_OBSERVED_CREATE
    eng.sweep_dormant_pools(now_ts=2000, run_graph_updates=False)
    assert clone_mint in eng._evicted_mints
    before_noc = eng.live_guard_blocks["NO_OBSERVED_CREATE"]
    eng.process_event_sync(ChainEvent(mint=clone_mint, kind=EventKind.BUY, slot=900, block_time=2100, sol_amount=1.0, token_amount_ui=10_000_000.0, trader_wallet="WakeBuyer1111111111111111111111111111111111"))
    assert eng.live_guard_blocks["NO_OBSERVED_CREATE"] == before_noc


def test_audit_log_hydration_and_dashboard_trade_visibility(tmp_path: Path) -> None:
    """Verify startup hydration restores signals, gate counts, and trade symbols, and /api/dashboard exposes full equity_curve."""
    from fastapi.testclient import TestClient

    from pump_aegis.diagnostics import DiagnosticAuditLogger
    from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader
    from pump_aegis.server import create_signal_app

    cfg = StrategyConfig.load()
    log_dir = tmp_path / "logs"
    ledger = tmp_path / "shadow_live_trades.jsonl"
    audit = DiagnosticAuditLogger(log_dir)

    sh1 = ShadowPaperTrader(cfg, ExitStateMachine(cfg), order_sol=0.10, ledger_path=ledger, initial_balance_sol=2.0, audit=audit)
    mint_a = "HydrateA11111111111111111111111111111111pump"
    card_a = _card(mint_a, 0.05)
    card_a.token_symbol = "JESUS"
    card_a.token_name = "Jesus Coin"
    audit.record_decision("SIGNAL_EMITTED", mint=mint_a, symbol="JESUS", name="Jesus Coin", structure="S1", branch="S1_A_LOCKED_BUNDLE", slot=777, curve_pct=42.5, price=0.05, vwap=0.04, u10s_buyers=12, net10s_sol=5.2, s01_unexited_pct=20.0, purity=91.0, channels=["BOT"])
    audit.record_gate_block(mint="RugHydrate111111111111111111111111111111pump", symbol="RUG", gate="L1B_BURNER_BRIDGE", detail="prior=0 bridge", curve_pct=22.0, slot=778, dev_wallet="DevRug")
    st_a = TokenLiveState(mint_a, cfg, ReputationStore(cfg))
    st_a.last_price_sol_per_m = 0.05
    pos = sh1.on_bot_signal(card_a, st_a)
    assert pos is not None
    sh1.exit_machine.confirm_buy_fill(pos, fill_slot=778, fill_ts=1000, fill_price_sol_per_m=0.05)
    sh1._pending_buys.pop(mint_a, None)
    sh1.exit_machine._issue_exit(pos, PositionLifecycleState.EXIT_ALL_TP, 1.0, 790, 1015, 0.08, False, "tp")
    sh1.exit_machine.confirm_exit_fill(pos, exit_slot=791, exit_ts=1016, exit_price_sol_per_m=0.08)
    sh1._on_closed(pos, False)

    # Simulate fresh process restart: restore ledger + hydrate UI feeds from audit logs
    sh2 = ShadowPaperTrader(cfg, ExitStateMachine(cfg), order_sol=0.10, ledger_path=ledger, initial_balance_sol=2.0)
    sh2.closed_positions[0].token_symbol = ""  # verify symbol backfill from decisions.jsonl
    eng2 = PumpAegisEngine(load_dev_history=False, trader=sh2)
    res = eng2.hydrate_from_audit_logs(log_dir)
    assert res["restored_signals"] == 1 and res["restored_gates"] == 1
    assert sh2.closed_positions[0].token_symbol == "JESUS"
    assert eng2.gate_telemetry.snapshot()["blocked_L1b_burner_bridge"] == 1

    client = TestClient(create_signal_app(eng2))
    dash = client.get("/api/dashboard").json()
    assert len(dash["signals"]) == 1 and dash["signals"][0]["token_symbol"] == "JESUS"
    assert len(dash["closed"]) == 1 and dash["closed"][0]["token_symbol"] == "JESUS"
    assert len(dash["equity_curve"]) == 2 and dash["equity_curve"][0] == 2.0 and dash["equity_curve"][1] > 2.0
    home_html = client.get("/").text
    assert "closed-trades-feed" in home_html and "renderClosedTradesMain" in home_html


def test_v2_3_profit_enhancements_ratchet_partial_tp_and_copycat_guard() -> None:
    """Verify +18%->+3% breakeven ratchet, 70/30 two-stage inner TP -> 94% outer moonbag bridge, and 30m copycat guard."""
    cfg = StrategyConfig.load()
    rep = ReputationStore(cfg)
    ev_eval = SpecialStructureEvaluator(cfg)
    exit_sm = ExitStateMachine(cfg)

    # 1. +24% -> +9% Breakeven Ratchet prevents +25% winner from riding back down to -15% SL
    mint_be = "Breakeven1111111111111111111111111111111pump"
    st_be = TokenLiveState(mint_be, cfg, rep)
    pos_be = exit_sm.create_pending_position(_card(mint_be, 0.100), order_sol=0.12)
    exit_sm.confirm_buy_fill(pos_be, fill_slot=10, fill_ts=100, fill_price_sol_per_m=0.100)
    st_be.last_price_sol_per_m = 0.125  # +25% MFE (>= +24% arm threshold)
    assert exit_sm.evaluate_tick(pos_be, st_be, TickUpdateResult(is_valid_inner_swap=True), 12, 102) is None
    st_be.last_price_sol_per_m = 0.1085  # Pullback to +8.5% (<= +9.0% ratchet floor) -> exits cleanly in green!
    inst_be = exit_sm.evaluate_tick(pos_be, st_be, TickUpdateResult(is_valid_inner_swap=True), 14, 105)
    assert inst_be is not None and inst_be.reason == PositionLifecycleState.EXIT_ALL_TRAIL and "Breakeven ratchet" in inst_be.note

    # 2. 70/30 Two-Stage Inner TP locks 70% at +45% and carries 30% house-money runner seamlessly into 94% outer moonbag
    mint_run = "Runner7030_11111111111111111111111111111pump"
    st_run = TokenLiveState(mint_run, cfg, rep)
    st_run.curve_pct = 45.0
    st_run.u10s_buyers = 16
    st_run.live_purity_score = 92.0
    st_run.bottom30_init_tokens = 100e6
    st_run.bottom30_sold_tokens = 85e6  # 85% float turnover -> qualifies for healthy 94% graduation moonbag
    pos_run = exit_sm.create_pending_position(_card(mint_run, 0.050), order_sol=0.12)
    exit_sm.confirm_buy_fill(pos_run, fill_slot=20, fill_ts=200, fill_price_sol_per_m=0.050)

    st_run.last_price_sol_per_m = 0.075  # +50% (>= +45% TP1)
    inst_tp1 = exit_sm.evaluate_tick(pos_run, st_run, TickUpdateResult(is_valid_inner_swap=True), 25, 208)
    assert inst_tp1 is not None and inst_tp1.reason == PositionLifecycleState.HOLDING_INNER
    assert abs(inst_tp1.sell_fraction - 0.70) < 1e-6
    exit_sm.confirm_exit_fill(pos_run, exit_slot=26, exit_ts=209, exit_price_sol_per_m=0.075)
    assert pos_run.state == PositionLifecycleState.HOLDING_INNER
    assert pos_run.inner_tp1_done is True and abs(pos_run.remaining_fraction - 0.30) < 1e-6

    # Reaches 94.5% curve -> transitions 30% runner directly to HOLDING_OUTER_MOONBAG with zero extra curve sell!
    st_run.curve_pct = 94.5
    st_run.last_price_sol_per_m = 0.300
    inst_94 = exit_sm.evaluate_tick(pos_run, st_run, TickUpdateResult(is_valid_inner_swap=True), 40, 230)
    assert inst_94 is None and pos_run.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG

    # Rides outer PumpSwap AMM to 1.20 SOL/M (24x entry!) and closes on 22% pullback at 0.90 SOL/M
    st_run.is_outer_pool = True
    st_run.outer_open_price_sol_per_m = 0.310
    st_run.outer_last_price_sol_per_m = 1.200
    assert exit_sm.evaluate_tick(pos_run, st_run, TickUpdateResult(is_outer_pool_swap=True), 50, 250) is None
    st_run.outer_last_price_sol_per_m = 0.900
    inst_out = exit_sm.evaluate_tick(pos_run, st_run, TickUpdateResult(is_outer_pool_swap=True), 55, 260)
    assert inst_out is not None
    exit_sm.confirm_exit_fill(pos_run, exit_slot=56, exit_ts=261, exit_price_sol_per_m=0.900)
    assert pos_run.state == PositionLifecycleState.CLOSED and pos_run.realized_pnl_pct > 500.0

    # 3. 30-Minute Ticker Copycat Cooldown blocks 2nd vampire clone from BOT auto-entry while keeping HUMAN visibility
    m_orig = "OrigJesus1111111111111111111111111111111pump"
    m_copy = "CopyJesus2222222222222222222222222222222pump"
    st_orig = TokenLiveState(m_orig, cfg, rep)
    st_orig.token_symbol = "$JESUS"
    st_orig.u10s_buyers = 15
    st_copy = TokenLiveState(m_copy, cfg, rep)
    st_copy.token_symbol = "jesus"
    st_copy.u10s_buyers = 15
    ch_orig = ev_eval._resolve_channels("S2", "S2_VELOCITY_SURGE", m_orig, state=st_orig, block_time=5_000)
    ch_copy = ev_eval._resolve_channels("S2", "S2_VELOCITY_SURGE", m_copy, state=st_copy, block_time=5_300)
    assert "BOT" in ch_orig
    assert "BOT" not in ch_copy and "HUMAN" in ch_copy
