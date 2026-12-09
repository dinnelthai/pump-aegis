"""Regression tests for all v3 security/logic audit fixes (#1-#16) and C99 kernel invariants."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

from fastapi.testclient import TestClient
from solders.keypair import Keypair

from pump_aegis.chain.constants import TOKEN_PROGRAM
from pump_aegis.chain.rpc_client import BlockhashCache, MultiRpcClient, RpcEndpoint
from pump_aegis.config import StrategyConfig
from pump_aegis.engine import PumpAegisEngine
from pump_aegis.execution.live_trader import LiveTrader
from pump_aegis.execution.order_executor import MintMeta, OrderResult, PumpOrderExecutor, TxBroadcaster
from pump_aegis.ingest.live_sources import (
    MultiSourceStream,
    RawTxEnvelope,
    TokenBalanceEntry,
    WsLogsSource,
    extract_stealth_spl_transfers,
    parse_logs_notification,
)
from pump_aegis.ingest.pumpfun_decoder import PurePumpScopeGuard
from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker
from pump_aegis.live_config import ExecutionCfg, LiveConfig, RiskCfg, SenderSettings
from pump_aegis.models import ChainEvent, EventKind, LethalGateCode, PositionLifecycleState, PositionRecord, SignalCard
from pump_aegis.risk.risk_manager import RiskManager
from pump_aegis.server import create_signal_app
from pump_aegis.state.persistence import TradeStore
from pump_aegis.state.reputation_store import ReputationStore
from pump_aegis.state.token_live_state import TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine

MINT_A = "77VEe7CUCFpa34r3QWnTrWCcdSYAXQGbb8pZqN6Dpump"
MINT_B = "ENkfkHFWr7qk9j3cGi2EjK2sFAwhpAorm6waNUbPpump"


def _make_card(mint: str = MINT_A, symbol: str = "ALPHA", price: float = 0.05) -> SignalCard:
    return SignalCard(
        signal_id="SIG_TEST_S1", mint=mint, structure="S1", branch="S1_B_CLEAN_WASHOUT",
        slot=100, block_time=1_700_000_000, elapsed_sec=25, dev_wallet="Dev1111111111111111111111111111111111111111",
        has_genesis_mint=True, curve_pct=42.0, peak_curve_pct=42.0, signal_price_sol_per_m=price,
        live_vwap_sol_per_m=price * 0.95, u10s_buyers=10, net10s_sol=4.5, buyer_dispersion=0.75,
        organic_buyers_count=25, s01_supply_pct=15.0, s01_offload_ratio=0.95, s01_unexited_pct=0.8,
        live_purity_score=88.0, cabal_hold_pct=0.0, early_float_turnover=0.65, max_buy_slippage_pct=0.10,
        mm_syndicate_badge=None, target_channels=("BOT", "HUMAN"), token_name="Alpha", token_symbol=symbol,
    )


def test_bug1_and_bug9_self_trade_fast_confirm_sign_and_partial_exposure(tmp_path: Path) -> None:
    """Bugs #1 & #9: on_self_trade_event matches ChainEvent.tx_sig + EventKind.BUY with fee-aware lamports; open_exposure_sol scales by remaining_fraction."""
    cfg = StrategyConfig.load()
    kp = Keypair()
    rpc = MultiRpcClient([RpcEndpoint("mock", "http://localhost:8899")], transport=lambda u, p: asyncio.sleep(0, result={"result": {"value": 0}}))
    executor = PumpOrderExecutor(kp, rpc, TxBroadcaster([], rpc=rpc), BlockhashCache(rpc), ExecutionCfg(), SenderSettings(), simulate_only=True)
    store = TradeStore(tmp_path / "b1.db")
    lcfg = LiveConfig(run_mode="live", risk=RiskCfg(order_sol=0.20, max_total_exposure_sol=1.0))
    trader = LiveTrader(cfg, ExitStateMachine(cfg), executor, RiskManager(lcfg.risk, "live", store), store, lcfg, "live")

    sig_buy = "5BuyFastConfirmSig111111111111111111111111111111111111111111111111111111111111"
    executor._inflight_events[sig_buy] = asyncio.Event()
    ev_buy = ChainEvent(
        mint=MINT_A, kind=EventKind.BUY, slot=555, block_time=1_700_000_010, tx_sig=sig_buy,
        sol_amount=0.20, token_amount_ui=4_000_000.0, raw_lamports=200_000_000, raw_token_units=4_000_000_000_000,
        fee_bps_total=125, trader_wallet=executor.wallet_str,
    )
    assert trader.on_self_trade_event(ev_buy) is True
    assert executor._inflight_events[sig_buy].is_set()
    fill = executor._stream_fills[sig_buy]
    assert fill["lamports_delta"] == -(200_000_000 + 2_500_000)
    assert fill["token_delta_raw"] == 4_000_000_000_000

    # Partial exit exposure scaling (#9)
    pos = trader.exit_machine.create_pending_position(_make_card(), order_sol=0.40)
    trader.exit_machine.confirm_buy_fill(pos, 101, 1_700_000_001, 0.05)
    pos.cost_lamports = 400_000_000
    pos.remaining_fraction = 0.40
    trader.active_positions[MINT_A] = pos
    assert abs(trader.open_exposure_sol() - 0.16) < 1e-9
    store.close()


def test_bug2_post_confirm_cohort_catchup_and_bug14_quota_rollback(tmp_path: Path) -> None:
    """Bugs #2 & #14: Post-confirm catchup invokes evaluate_cohort_tick (catching stealth SPL dumps); pre-send buy cancel rolls back hourly quota."""
    cfg = StrategyConfig.load()
    store = TradeStore(tmp_path / "b2.db")
    ecfg = ExecutionCfg(cohort_exit_enabled=True, pre_buy_holder_check=False, max_allowed_fee_bps=250)
    rcfg = RiskCfg(order_sol=0.10, max_entries_per_hour=1, kill_switch_file=str(tmp_path / "KS"))
    risk = RiskManager(rcfg, "live", store)
    lcfg = LiveConfig(run_mode="live", execution=ecfg, risk=rcfg)

    sell_calls = []

    class _SlowBuyExecutor:
        wallet_str = "SelfWallet1111111111111111111111111111111111"
        balance_sol = 2.0
        simulate_only = False

        async def resolve_mint_meta(self, mint: str, refresh: bool = False) -> MintMeta:
            return MintMeta(mint=mint, token_program=str(TOKEN_PROGRAM), complete=(mint == MINT_B))

        async def buy(self, mint: str, spend: int, min_tok: int, tp: str) -> OrderResult:
            # While buy is confirming at slot 101, stealth SPL transfer lands at slot 103!
            st = trader._states[mint]
            st.spl_transfer_count = 1
            st.last_event_slot = 103
            st.last_event_ts = 1_700_000_005
            return OrderResult(True, "CONFIRMED", "BUY", "CURVE", sig="BuySig1", slot=101, block_time=1_700_000_001, lamports_delta=-spend, token_delta_raw=2_000_000_000_000, price_sol_per_m=0.05)

        async def sell_curve(self, mint: str, tok: int, min_out: int, tp: str, prio: int, urgent: bool = False, close_ata: bool = False) -> OrderResult:
            sell_calls.append((mint, tok, urgent))
            return OrderResult(True, "CONFIRMED", "SELL", "CURVE", sig="SellSig1", slot=104, block_time=1_700_000_006, lamports_delta=95_000_000, token_delta_raw=-tok, price_sol_per_m=0.048)

    trader = LiveTrader(cfg, ExitStateMachine(cfg), _SlowBuyExecutor(), risk, store, lcfg, "live")  # type: ignore[arg-type]

    async def _scenario() -> None:
        # 1. Pre-send cancel on MINT_B (curve already complete) must roll back hourly entry quota (#14)!
        pos_b = trader.on_bot_signal(_make_card(MINT_B, "B"))
        assert pos_b is not None
        await trader.drain()
        assert len(risk._entries) == 0  # rolled back!

        # 2. Entry on MINT_A succeeds (was not starved by cancelled MINT_B) AND post-confirm catchup fires cohort emergency sell (#2)!
        st_a = TokenLiveState(MINT_A, cfg, ReputationStore(cfg))
        st_a.last_price_sol_per_m = 0.05
        st_a.last_event_slot = 100
        pos_a = trader.on_bot_signal(_make_card(MINT_A, "A"), st_a)
        assert pos_a is not None
        await trader.drain()
        assert len(sell_calls) == 1 and sell_calls[0][0] == MINT_A and sell_calls[0][2] is True
        assert MINT_A not in trader.active_positions and len(trader.closed_positions) == 1

    asyncio.run(_scenario())
    store.close()


def test_bug3_bug6_bug7_state_mev_symmetry_ooo_slots_and_spl_smurfing() -> None:
    """Bugs #3, #6 & #7: Symmetric MEV sell exclusion in 10s window; backward slot immunity; <1M SPL smurfing & cohort debit."""
    cfg = StrategyConfig.load()
    mev_pfx = cfg.denylist.vanity_mev_prefixes[0] if cfg.denylist.vanity_mev_prefixes else "RandomSandwich"
    mev_wallet = f"{mev_pfx}{'1' * (44 - len(mev_pfx))}"
    st = TokenLiveState(MINT_A, cfg, ReputationStore(cfg))

    st.apply_event(ChainEvent(mint=MINT_A, kind=EventKind.MINT, slot=10, block_time=1000, token_amount_ui=1e9, ori_sender="DevW111111111111111111111111111111111111111"))
    # Organic whale buys 2.0 SOL (40M tokens) at slot 11
    whale = "Whale11111111111111111111111111111111111111"
    st.apply_event(ChainEvent(mint=MINT_A, kind=EventKind.BUY, slot=11, block_time=1001, sol_amount=2.0, token_amount_ui=40_000_000.0, trader_wallet=whale))
    # MEV sandwich: 5.0 SOL buy + 5.0 SOL sell (#3) -> neither pollutes net10s_sol!
    st.apply_event(ChainEvent(mint=MINT_A, kind=EventKind.BUY, slot=11, block_time=1001, sol_amount=5.0, token_amount_ui=90_000_000.0, trader_wallet=mev_wallet))
    st.apply_event(ChainEvent(mint=MINT_A, kind=EventKind.SELL, slot=11, block_time=1001, sol_amount=5.0, token_amount_ui=90_000_000.0, trader_wallet=mev_wallet))
    assert abs(st.net10s_sol - 2.0) < 1e-6 and abs(st.sell10s_sol) < 1e-9

    # Slot 12 positive inflow, then out-of-order late event from slot 11 (#6) -> cur_slot stays 12, streak intact!
    st.apply_event(ChainEvent(mint=MINT_A, kind=EventKind.BUY, slot=12, block_time=1002, sol_amount=1.0, token_amount_ui=18_000_000.0, trader_wallet="Buyer2_111111111111111111111111111111111111"))
    consec_before = st.consec_inflow_slots
    st.apply_event(ChainEvent(mint=MINT_A, kind=EventKind.BUY, slot=11, block_time=1001, sol_amount=0.5, token_amount_ui=9_000_000.0, trader_wallet="Buyer3_111111111111111111111111111111111111"))
    assert st.cur_slot == 12 and st.consec_inflow_slots == consec_before

    # Cohort snapshot & <1M split SPL transfer smurfing (#7): 3 x 400k = 1.2M >= 1.0M
    cohort = st.snapshot_anchor_cohort(min_whale_sol=1.0)
    assert whale in cohort
    for k in range(3):
        st.apply_event(ChainEvent(mint=MINT_A, kind=EventKind.TRANSFER_OR_MIGRATION, slot=13, block_time=1003, token_amount_ui=400_000.0, ori_sender=whale, trader_wallet=whale, caller=whale, receiver=f"Shill{k}_11111111111111111111111111111111111"))
    assert st.spl_transfer_count == 1
    assert abs(st.compute_cohort_offload_ratio(cohort) - round(1_200_000.0 / 67_000_000.0, 4)) < 1e-6


def test_bug4_and_bug8_stream_freeze_gap_and_atomic_swap_plus_spl_transfer() -> None:
    """Bugs #4 & #8: ingest_envelope detects burst stall without TimeoutError poll; extract_stealth_spl_transfers catches same-tx swap + SPL transfer."""
    gaps = []
    cb = StreamCircuitBreaker(max_lag_ms=1500)
    ms = MultiSourceStream([WsLogsSource("s1", "wss://localhost")], cb, stall_gap_sec=2.0, on_gap=gaps.append)
    raw1 = '{"jsonrpc":"2.0","method":"logsNotification","params":{"result":{"context":{"slot":10},"value":{"signature":"Sig1","err":null,"logs":["Program log: hi"]}}}}'
    raw2 = '{"jsonrpc":"2.0","method":"logsNotification","params":{"result":{"context":{"slot":15},"value":{"signature":"Sig2","err":null,"logs":["Program log: hi"]}}}}'
    e1 = parse_logs_notification(raw1, "s1")
    e2 = parse_logs_notification(raw2, "s1")
    assert e1 is not None and e2 is not None
    e1.recv_mono = 100.0
    e2.recv_mono = 105.5  # 5.5s freeze > 2.0s stall_gap_sec!
    ms.ingest_envelope(e1)
    ms.ingest_envelope(e2)
    assert len(gaps) == 1 and len(ms.gaps) == 1
    assert e1.logs == ["Program log: hi"]  # lazy logs property materializes losslessly

    # Bug #8: Same-tx 1,000-token micro-buy + 20,000,000-token stealth SPL transfer out!
    sender, rcv = "Insider1111111111111111111111111111111111111", "Fresh111111111111111111111111111111111111111"
    swap_ev = ChainEvent(mint=MINT_A, kind=EventKind.BUY, slot=20, block_time=1010, sol_amount=0.05, token_amount_ui=1_000.0, raw_token_units=1_000_000_000, trader_wallet=sender)
    env = RawTxEnvelope(
        20, "SigMix", [], 5000, "helius", 106.0, 1010,
        [TokenBalanceEntry(MINT_A, sender, 30_000_000 * 1_000_000)],
        [TokenBalanceEntry(MINT_A, sender, (10_001_000) * 1_000_000), TokenBalanceEntry(MINT_A, rcv, 20_000_000 * 1_000_000)],
    )
    extra = extract_stealth_spl_transfers(env, [swap_ev], block_time=1010, seq_start=5)
    assert len(extra) == 1 and extra[0].ori_sender == sender and extra[0].receiver == rcv and abs(extra[0].token_amount_ui - 20_000_000.0) < 1e-3


def test_bug5_bug10_bug11_bug16_copycat_rollback_server_csrf_protect_mint_and_pk(tmp_path: Path) -> None:
    """Bugs #5, #10, #11 & #16: Copycat ticker rollback on guard reject; /api/inspect-recent gate tag + Sec-Fetch-Site CSRF 403; ScopeGuard protect_mint; TradeStore signal_ts=0 PK."""
    # Bug #5: Rejected unobserved-create signal on $DOGE does NOT lock out valid observed-create $DOGE
    eng = PumpAegisEngine(load_dev_history=False, require_observed_create=True)
    bad_mint = "BadDoge11111111111111111111111111111111pump"
    good_mint = "GoodDoge1111111111111111111111111111111pump"
    st_bad = TokenLiveState(bad_mint, eng.cfg, eng.reputation)
    st_bad.token_symbol = "DOGE"
    assert eng.evaluator._resolve_channels("S1", "S1_B_CLEAN_WASHOUT", bad_mint, st_bad, 2000) == ("BOT", "HUMAN")
    eng.evaluator.release_copycat_symbol("DOGE", bad_mint)
    st_good = TokenLiveState(good_mint, eng.cfg, eng.reputation)
    st_good.token_symbol = "DOGE"
    assert "BOT" in eng.evaluator._resolve_channels("S1", "S1_B_CLEAN_WASHOUT", good_mint, st_good, 2005)

    # Bug #11: protect_mint allows high-curve (>0.550 SOL/M) swap events after restart
    sg = PurePumpScopeGuard(eng.cfg)
    sg.protect_mint(MINT_A)
    high_ev = ChainEvent(mint=MINT_A, kind=EventKind.SELL, slot=900, block_time=3000, sol_amount=1.0, token_amount_ui=1_000_000.0, trader_wallet="W1")  # 1.0 SOL/M > 0.550
    assert sg.allow_event(high_ev) is True

    # Bug #10: /api/inspect-recent renders actual gate code (never "BLOCK · None") & blocks Sec-Fetch-Site: cross-site
    eng.signal_hub.record_gate_block_sync(MINT_A, LethalGateCode.L1_FACTORY_DEV.value, "prior=9", 25.0, 123, "SCAM", "Scam")
    client = TestClient(create_signal_app(eng, api_token=""))
    rec = client.get("/api/inspect-recent").json()
    assert rec["blocks"][0]["tag"] == "BLOCK · L1_FACTORY_DEV"
    assert client.post("/api/reload-config", headers={"Sec-Fetch-Site": "cross-site"}).status_code == 403

    # Bug #16: TradeStore disambiguates signal_ts == 0 positions via fill_ts / signal_slot
    store = TradeStore(tmp_path / "pk.db")
    p1 = PositionRecord(mint=MINT_A, structure="S1", branch="B", state=PositionLifecycleState.CLOSED, signal_slot=100, signal_ts=0, signal_price_sol_per_m=0.05, order_sol=0.1, max_buy_slippage_pct=0.1, tp_pct=0.5, trail_activate_pct=0.3, trail_drawdown_pct=0.1, sl_pct=0.2, max_hold_sec=90, fill_ts=1000, realized_net_sol=0.05, realized_pnl_pct=50.0, mode="live")
    p2 = PositionRecord(mint=MINT_A, structure="S2", branch="B", state=PositionLifecycleState.CLOSED, signal_slot=200, signal_ts=0, signal_price_sol_per_m=0.06, order_sol=0.1, max_buy_slippage_pct=0.1, tp_pct=0.5, trail_activate_pct=0.3, trail_drawdown_pct=0.1, sl_pct=0.2, max_hold_sec=90, fill_ts=2000, realized_net_sol=0.04, realized_pnl_pct=40.0, mode="live")
    store.record_closed_trade(p1, 1050)
    store.record_closed_trade(p2, 2050)
    assert abs(store.daily_realized_net_sol("1970-01-01", modes=("live",)) - 0.09) < 1e-9
    store.close()


def test_v31_opt1_closed_ledger_l2_zero_rpc_bypass_and_unclosed_fallback(tmp_path: Path) -> None:
    """v3.1 Opt #1: Closed genesis ledger skips getTokenLargestAccounts RPC (0ms in-memory L2); unclosed ledger falls back to RPC."""
    from solders.hash import Hash
    from solders.transaction import VersionedTransaction
    import base64

    cfg = StrategyConfig.load()
    kp = Keypair.from_seed(bytes([9] * 32))
    wallet = str(kp.pubkey())
    bh = str(Hash.new_unique())
    rpc_calls: list[str] = []

    async def transport(_url: str, payload: dict) -> dict:
        m = payload["method"]
        rpc_calls.append(m)
        if m == "getTokenLargestAccounts":
            return {"result": {"value": []}}
        if m == "getLatestBlockhash":
            return {"result": {"value": {"blockhash": bh, "lastValidBlockHeight": 9999}}}
        if m == "sendTransaction":
            tx = VersionedTransaction.from_bytes(base64.b64decode(payload["params"][0]))
            return {"result": str(tx.signatures[0])}
        if m == "getSignatureStatuses":
            return {"result": {"value": [{"slot": 155, "confirmationStatus": "confirmed", "err": None}]}}
        if m == "getTransaction":
            return {
                "result": {
                    "slot": 155,
                    "blockTime": 1_700_000_020,
                    "transaction": {"message": {"accountKeys": [wallet, MINT_A]}},
                    "meta": {
                        "err": None,
                        "preBalances": [2_000_000_000, 0],
                        "postBalances": [1_920_000_000, 0],
                        "preTokenBalances": [],
                        "postTokenBalances": [{"mint": MINT_A, "owner": wallet, "uiTokenAmount": {"amount": "1600000000000"}}],
                        "logMessages": [],
                    },
                }
            }
        raise AssertionError(f"unexpected RPC {m}")

    rpc = MultiRpcClient([RpcEndpoint("r", "https://rpc.local")], transport=transport)
    ecfg = ExecutionCfg(pre_buy_holder_check=True, pre_buy_closed_ledger_bypass=True, pre_buy_max_top10_pct=45.0, pre_buy_stealth_min_pct=4.0)
    scfg = SenderSettings(confirm_poll_ms=1, rebroadcast_interval_ms=10_000)
    ex = PumpOrderExecutor(kp, rpc, TxBroadcaster([], rpc=rpc, transport=transport), BlockhashCache(rpc), ecfg, scfg)
    store = TradeStore(tmp_path / "opt1.db")
    rcfg = RiskCfg(order_sol=0.10, kill_switch_file=str(tmp_path / "KS1"))
    trader = LiveTrader(cfg, ExitStateMachine(cfg), ex, RiskManager(rcfg, "live", store), store, LiveConfig(run_mode="live", execution=ecfg, sender=scfg, risk=rcfg), "live")

    # 1. Closed genesis ledger: 100M tokens bought across 5 wallets, last_v_tok_raw = (1073M - 100M)*1e6 = 973M*1e6
    st = TokenLiveState(MINT_A, cfg, ReputationStore(cfg))
    st.apply_event(ChainEvent(mint=MINT_A, kind=EventKind.MINT, slot=10, block_time=1000, token_amount_ui=1e9, ori_sender="DevOpt1_1111111111111111111111111111111111", token_program=str(TOKEN_PROGRAM)))
    for i in range(5):
        st.apply_event(ChainEvent(
            mint=MINT_A, kind=EventKind.BUY, slot=11 + i, block_time=1001 + i, sol_amount=0.8, token_amount_ui=20_000_000.0,
            trader_wallet=f"CleanBuyer{i}_111111111111111111111111111111", virtual_sol_reserves_lamports=34_000_000_000,
            virtual_token_reserves_raw=(1_073_000_000 - (i + 1) * 20_000_000) * 1_000_000, real_token_reserves_ui=793_100_000.0 - (i + 1) * 20_000_000.0,
            fee_bps_total=125, token_program=str(TOKEN_PROGRAM),
        ))
    assert st.is_ledger_closed(0.5) is True

    async def _run_closed() -> None:
        card = _make_card(MINT_A, "OPT1", st.last_price_sol_per_m)
        pos = trader.on_bot_signal(card, st)
        assert pos is not None
        pos.token_program = str(TOKEN_PROGRAM)
        await trader.drain()

    asyncio.run(_run_closed())
    assert "getTokenLargestAccounts" not in rpc_calls
    assert trader.l2_rpc_bypasses == 1 and MINT_A in trader.active_positions

    # 2. In-memory Top-10 > 45% concentration is STILL blocked in 0ms without RPC
    ok_c, rsn_c, stats_c = asyncio.run(ex.check_pre_buy_holder_safety(MINT_B, str(TOKEN_PROGRAM), observed_buyer_ui={"WhaleX": 520_000_000.0}, has_genesis=True, max_top10_pct=45.0, net_holdings_ui={"WhaleX": 520_000_000.0}, ledger_closed=True))
    assert (not ok_c) and rsn_c.startswith("PRE_BUY_TOP10_CONCENTRATED:52.0%") and stats_c.get("bypass_rpc") is True

    # 3. Unclosed ledger (20M residual > 0.5% tolerance) automatically falls back to RPC
    st.last_v_tok_raw = (1_073_000_000 - 130_000_000) * 1_000_000  # 130M sold on-chain vs 100M observed -> 3% gap!
    assert st.is_ledger_closed(0.5) is False
    rpc_calls.clear()
    asyncio.run(ex.check_pre_buy_holder_safety(MINT_A, str(TOKEN_PROGRAM), net_holdings_ui=st.wallet_net_tokens, ledger_closed=st.is_ledger_closed(0.5)))
    assert "getTokenLargestAccounts" in rpc_calls
    store.close()


def test_v31_opt2_http2_client_pooling_and_sender_keepalive_prewarm() -> None:
    """v3.1 Opt #2: HTTP/2 keep-alive client factory and periodic sender 0-RTT connection pre-warming."""
    from pump_aegis.chain.rpc_client import make_http2_client
    from pump_aegis.live_config import SenderCfg

    pings: list[tuple[str, str]] = []

    async def fake_transport(url: str, payload: dict) -> dict:
        pings.append((url, payload["method"]))
        return {"result": "ok"}

    async def _scenario() -> None:
        c = make_http2_client(2.0)
        try:
            assert getattr(c._transport, "_pool", None) is not None
        finally:
            await c.aclose()

        bc = TxBroadcaster(
            [
                SenderCfg("jito-ny", "jito", "https://ny.mainnet.block-engine.jito.wtf/api/v1/transactions"),
                SenderCfg("jito-ny-dup", "jito", "https://ny.mainnet.block-engine.jito.wtf/api/v1/transactions"),
                SenderCfg("helius", "helius_sender", "https://sender.helius-rpc.com/fast"),
            ],
            transport=fake_transport,
        )
        warmed = await bc.warm_once(force_transport=True)
        assert warmed == 2 and bc.warm_pings == 2
        assert {u for u, m in pings if m == "getHealth"} == {
            "https://ny.mainnet.block-engine.jito.wtf/api/v1/transactions",
            "https://sender.helius-rpc.com/fast",
        }
        await bc.close()

    asyncio.run(_scenario())


def test_v31_opt3_curve_95_amm_prewarm_blind_derive_and_lockfree_concurrent_wsol() -> None:
    """v3.1 Opt #3: 95% curve AMM pre-warm + deterministic canonical PDA blind-build + lock-free concurrent seeded WSOL."""
    import base64
    from solders.hash import Hash
    from solders.pubkey import Pubkey
    from solders.transaction import VersionedTransaction
    from pump_aegis.chain.constants import ATA_PROGRAM, PUMP_AMM_PROGRAM, SYSTEM_PROGRAM, WSOL_MINT, associated_token_address, canonical_pump_pool_pda
    from pump_aegis.execution.pump_instructions import derive_canonical_amm_pool

    kp = Keypair.from_seed(bytes([11] * 32))
    wallet = str(kp.pubkey())
    mint_pk = Pubkey.from_string(MINT_A)
    derived = derive_canonical_amm_pool(MINT_A, TOKEN_PROGRAM)
    assert derived.pool == canonical_pump_pool_pda(mint_pk)
    assert derived.pool_base_token_account == associated_token_address(derived.pool, mint_pk, TOKEN_PROGRAM)
    assert derived.pool_quote_token_account == associated_token_address(derived.pool, WSOL_MINT, TOKEN_PROGRAM)

    # Barrier proves 2 concurrent sell_amm calls overlap in-flight simultaneously (would deadlock if serialized by _amm_wsol_lock!)
    both_inflight = asyncio.Event()
    inflight_sends = 0
    sent_txs: list[VersionedTransaction] = []

    async def transport(_url: str, payload: dict) -> dict:
        nonlocal inflight_sends
        m = payload["method"]
        if m == "getMultipleAccounts":
            # Simulate 0ms graduation lag: RPC node has NOT indexed the new PumpSwap pool account yet!
            return {"result": {"value": [None]}}
        if m == "getLatestBlockhash":
            return {"result": {"value": {"blockhash": str(Hash.new_unique()), "lastValidBlockHeight": 999}}}
        if m == "sendTransaction":
            tx = VersionedTransaction.from_bytes(base64.b64decode(payload["params"][0]))
            sent_txs.append(tx)
            inflight_sends += 1
            if inflight_sends >= 2:
                both_inflight.set()
            await asyncio.wait_for(both_inflight.wait(), timeout=1.0)
            return {"result": str(tx.signatures[0])}
        if m == "getSignatureStatuses":
            return {"result": {"value": [{"slot": 77, "confirmationStatus": "confirmed", "err": None}]}}
        if m == "getTransaction":
            return {
                "result": {
                    "slot": 77,
                    "blockTime": 2000,
                    "transaction": {"message": {"accountKeys": [wallet]}},
                    "meta": {
                        "err": None,
                        "preBalances": [1_000_000_000],
                        "postBalances": [1_150_000_000],
                        "preTokenBalances": [{"mint": MINT_A, "owner": wallet, "uiTokenAmount": {"amount": "1000"}}],
                        "postTokenBalances": [{"mint": MINT_A, "owner": wallet, "uiTokenAmount": {"amount": "0"}}],
                        "logMessages": [],
                    },
                }
            }
        raise AssertionError(m)

    async def _run_concurrent_amm_sells() -> None:
        rpc = MultiRpcClient([RpcEndpoint("r", "https://rpc.local")], transport=transport)
        ecfg = ExecutionCfg(unwrap_wsol_after_amm_sell=True, blind_derive_amm_fallback=True)
        ex = PumpOrderExecutor(kp, rpc, TxBroadcaster([], rpc=rpc, transport=transport), BlockhashCache(rpc), ecfg, SenderSettings(confirm_poll_ms=1))
        ex.trigger_amm_prewarm(MINT_A, str(TOKEN_PROGRAM))
        assert MINT_A in ex._prederived_pools
        r1, r2 = await asyncio.gather(
            ex.sell_amm(MINT_A, 1000, 1, str(TOKEN_PROGRAM), 150_000, urgent=True),
            ex.sell_amm(MINT_B, 1000, 1, str(TOKEN_PROGRAM), 150_000, urgent=True),
        )
        assert r1.ok and r2.ok and len(sent_txs) == 2

    asyncio.run(_run_concurrent_amm_sells())
    # Verify one tx used standard ATA_PROGRAM and the concurrent tx used lock-free seeded Ephemeral WSOL (SYSTEM_PROGRAM + InitializeAccount3)!
    prog_sets = [[list(tx.message.account_keys)[ix.program_id_index] for ix in tx.message.instructions] for tx in sent_txs]
    assert any(ATA_PROGRAM in ps for ps in prog_sets)
    assert any((SYSTEM_PROGRAM in ps and ATA_PROGRAM not in ps and PUMP_AMM_PROGRAM in ps) for ps in prog_sets)


def test_v31_opt4_jito_free_tip_floor_and_2d_signal_ev_dynamic_pricing() -> None:
    """v3.1 Opt #4: Jito public tip_floor parser and 2D (percentile x signal_ev_bps) dynamic tip pricing."""
    from pump_aegis.live_config import SenderCfg

    payload_quiet = [{"landed_tips_25th_percentile": 0.000008, "landed_tips_50th_percentile": 0.000015, "landed_tips_75th_percentile": 0.000032, "landed_tips_95th_percentile": 0.000080}]
    payload_hot = [{"landed_tips_25th_percentile": 0.000060, "landed_tips_50th_percentile": 0.000120, "landed_tips_75th_percentile": 0.000240, "landed_tips_95th_percentile": 0.000780}]

    state = {"data": payload_quiet}
    async def fetcher() -> list:
        return state["data"]

    rpc = MultiRpcClient([RpcEndpoint("r", "https://rpc.local", send=False)])
    bc = TxBroadcaster([SenderCfg("jito-ny", "jito", "https://jito.local/tx")], rpc=rpc)
    scfg = SenderSettings(buy_tip_lamports=100_000, sell_tip_lamports=100_000, urgent_tip_multiplier=5.0, max_tip_bps_of_order=150, dynamic_tip_enabled=True, min_dynamic_tip_lamports=25_000)
    ex = PumpOrderExecutor(Keypair(), rpc, bc, BlockhashCache(rpc), ExecutionCfg(), scfg, tip_floor_fetcher=fetcher)

    # 1. Quiet chain: drops well below static 100k (32k for S1 buy, 25k floor for normal TP sell)
    asyncio.run(ex.refresh_tip_floor())
    assert ex._tip_lamports("BUY", urgent=False, notional_lamports=300_000_000, signal_ev_bps=269) == 32_000
    assert ex._tip_lamports("SELL", urgent=False, notional_lamports=300_000_000) == 25_000

    # 2. Hot chain: S2 surge (410 bps) on 0.30 SOL bids P85 = (240k+780k)//2 = 510k; on 0.02 SOL capped by 25% EV (205k) & 150 bps (300k)!
    state["data"] = payload_hot
    asyncio.run(ex.refresh_tip_floor())
    assert ex._tip_lamports("BUY", urgent=False, notional_lamports=300_000_000, signal_ev_bps=410) == 510_000
    assert ex._tip_lamports("BUY", urgent=False, notional_lamports=20_000_000, signal_ev_bps=410) == 205_000
    assert ex._tip_lamports("BUY", urgent=False, notional_lamports=20_000_000, signal_ev_bps=800) == 300_000
    # Standard S1 (269 bps) bids P75 = 240,000 lamports
    assert ex._tip_lamports("BUY", urgent=False, notional_lamports=300_000_000, signal_ev_bps=269) == 240_000
    # Urgent emergency SL escalates above static 500k to live Jito P95 (780,000 lamports) uncapped!
    assert ex._tip_lamports("SELL", urgent=True, notional_lamports=100_000_000) == 780_000

    # 3. Helius Sender minimum tip floor safety: never bids below min_tip_per_sender_lamports (100k) even in quiet hours
    state["data"] = payload_quiet
    bc_helius = TxBroadcaster([SenderCfg("helius", "helius_sender", "https://sender.helius.local/fast")], rpc=rpc)
    ex_helius = PumpOrderExecutor(Keypair(), rpc, bc_helius, BlockhashCache(rpc), ExecutionCfg(), scfg, tip_floor_fetcher=fetcher)
    asyncio.run(ex_helius.refresh_tip_floor())
    assert ex_helius._tip_lamports("BUY", urgent=False, notional_lamports=300_000_000, signal_ev_bps=269) == 100_000
