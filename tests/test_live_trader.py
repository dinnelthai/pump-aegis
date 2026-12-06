"""End-to-end live trading tests with fake RPC / executor: sign+broadcast+confirm+parse, lifecycle, risk, recovery."""

from __future__ import annotations

import asyncio
import base64
from pathlib import Path
import struct
from typing import Any, Dict, List

from solders.hash import Hash
from solders.keypair import Keypair
from solders.pubkey import Pubkey
from solders.transaction import VersionedTransaction

from pump_aegis.chain.constants import DEFAULT_JITO_TIP_ACCOUNTS, PUMP_PROGRAM, SYSTEM_PROGRAM, TOKEN_PROGRAM
from pump_aegis.chain.rpc_client import BlockhashCache, MultiRpcClient, RpcEndpoint
from pump_aegis.config import StrategyConfig
from pump_aegis.execution.live_trader import LiveTrader
from pump_aegis.execution.order_executor import MintMeta, OrderResult, PumpOrderExecutor, TxBroadcaster
from pump_aegis.ingest.pumpfun_decoder import ANCHOR_DISC_TRADE_EVENT
from pump_aegis.live_config import ExecutionCfg, LiveConfig, RiskCfg, SenderCfg, SenderSettings
from pump_aegis.models import ChainEvent, EventKind, PositionLifecycleState, SignalCard
from pump_aegis.risk.risk_manager import RiskManager
from pump_aegis.state.persistence import TradeStore
from pump_aegis.state.reputation_store import ReputationStore
from pump_aegis.state.token_live_state import TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine

WALLET = Keypair.from_seed(bytes([7] * 32))
MINT = "2eGPVuhr6nJLzRANVb1rWaeHzwCFrcpxWv1Xh1Gwpump"


def _trade_log(mint: str, user: Pubkey, is_buy: bool, sol: int, tok: int) -> str:
    b = ANCHOR_DISC_TRADE_EVENT + bytes(Pubkey.from_string(mint)) + struct.pack("<QQB", sol, tok, int(is_buy)) + bytes(user)
    b += struct.pack("<q", 1_765_000_100) + struct.pack("<4Q", 31_000_000_000, 1_000_000_000_000_000, 1_000_000_000, 700_000_000_000_000)
    return "Program data: " + base64.b64encode(b).decode()


def test_order_executor_signs_broadcasts_confirms_and_parses_fill() -> None:
    sent: List[str] = []
    bh = str(Hash.new_unique())
    wallet = str(WALLET.pubkey())

    async def transport(url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        m = payload["method"]
        if m == "getLatestBlockhash":
            return {"result": {"context": {"slot": 1}, "value": {"blockhash": bh, "lastValidBlockHeight": 10_000}}}
        if m == "sendTransaction":
            sent.append(url)
            tx = VersionedTransaction.from_bytes(base64.b64decode(payload["params"][0]))
            return {"result": str(tx.signatures[0])}
        if m == "getSignatureStatuses":
            return {"result": {"value": [{"slot": 5, "confirmationStatus": "confirmed", "err": None}]}}
        if m == "getBlockHeight":
            return {"result": 100}
        if m == "getTransaction":
            return {
                "result": {
                    "slot": 5,
                    "blockTime": 1_765_000_101,
                    "transaction": {"message": {"accountKeys": [wallet, MINT]}},
                    "meta": {
                        "err": None,
                        "preBalances": [2_000_000_000, 0],
                        "postBalances": [1_896_500_000, 0],
                        "preTokenBalances": [],
                        "postTokenBalances": [{"accountIndex": 2, "mint": MINT, "owner": wallet, "uiTokenAmount": {"amount": "3500000000000"}}],
                        "logMessages": [_trade_log(MINT, WALLET.pubkey(), True, 100_000_000, 3_500_000_000_000)],
                    },
                }
            }
        raise AssertionError(m)

    rpc = MultiRpcClient([RpcEndpoint("r1", "https://rpc.local", send=True)], transport=transport)
    bc = TxBroadcaster([SenderCfg("jito-ny", "jito", "https://jito.local/api/v1/transactions")], rpc=rpc, transport=transport)
    scfg = SenderSettings(confirm_poll_ms=1, rebroadcast_interval_ms=10_000)
    ex = PumpOrderExecutor(WALLET, rpc, bc, BlockhashCache(rpc), ExecutionCfg(), scfg)

    captured: Dict[str, Any] = {}
    orig = bc.broadcast

    async def spy(tx_b64: str) -> List[str]:
        captured["tx"] = VersionedTransaction.from_bytes(base64.b64decode(tx_b64))
        return await orig(tx_b64)

    bc.broadcast = spy  # type: ignore[method-assign]
    res = asyncio.run(ex.buy(MINT, 100_000_000, 3_000_000_000_000, str(TOKEN_PROGRAM)))

    assert res.ok and res.status == "CONFIRMED", res
    assert res.token_delta_raw == 3_500_000_000_000 and res.lamports_delta == -103_500_000
    assert abs(res.price_sol_per_m - 0.1 / 3.5) < 1e-9
    assert set(sent) == {"https://jito.local/api/v1/transactions", "https://rpc.local"}  # same tx fanned out
    assert sorted(res.senders_accepted) == ["jito-ny", "r1"]

    tx = captured["tx"]
    msg = tx.message
    keys = list(msg.account_keys)
    assert keys[0] == WALLET.pubkey()
    progs = [keys[ix.program_id_index] for ix in msg.instructions]
    assert progs.count(PUMP_PROGRAM) == 1
    assert SYSTEM_PROGRAM in progs  # Jito tip transfer
    assert any(str(k) in DEFAULT_JITO_TIP_ACCOUNTS for k in keys)
    pump_ix = msg.instructions[progs.index(PUMP_PROGRAM)]
    assert struct.unpack_from("<QQ", bytes(pump_ix.data), 8) == (100_000_000, 3_000_000_000_000)
    assert tx.verify_with_results()[0] if hasattr(tx, "verify_with_results") else True


class FakeExecutor:
    """In-memory executor: deterministic fills, first sell attempt fails to exercise escalation."""

    def __init__(self) -> None:
        self.wallet_str = str(WALLET.pubkey())
        self.balance_sol = 5.0
        self.simulate_only = False
        self.calls: List[Dict[str, Any]] = []
        self.held = 0
        self.fail_first_sell = True

    async def resolve_mint_meta(self, mint: str, refresh: bool = False) -> MintMeta:
        return MintMeta(mint=mint, token_program=str(TOKEN_PROGRAM))

    async def token_balance_raw(self, mint: str, token_program: str) -> int:
        return self.held

    async def refresh_balance(self) -> None:
        return None

    async def amm_price(self, mint: str) -> float:
        return 0.0

    async def buy(self, mint: str, spend: int, min_tokens: int, token_program: str, priority_fee_lamports=None) -> OrderResult:
        self.calls.append({"side": "BUY", "spend": spend, "min_tokens": min_tokens})
        self.held = 3_500_000_000_000
        return OrderResult(True, "CONFIRMED", "BUY", "CURVE", sig="BUYSIG", slot=200, block_time=2_000, lamports_delta=-(spend + 2_500_000), token_delta_raw=self.held, price_sol_per_m=spend / 1e9 / 3.5)

    async def sell_curve(self, mint, tokens, min_out, token_program, priority_fee_lamports, urgent=False, close_ata=False) -> OrderResult:
        self.calls.append({"side": "SELL", "tokens": tokens, "min_out": min_out, "fee": priority_fee_lamports, "close_ata": close_ata})
        if self.fail_first_sell:
            self.fail_first_sell = False
            return OrderResult(False, "EXPIRED", "SELL", "CURVE", sig="SELLSIG1", error="blockhash expired")
        self.held -= tokens
        return OrderResult(True, "CONFIRMED", "SELL", "CURVE", sig="SELLSIG2", slot=210, block_time=2_020, lamports_delta=170_000_000, token_delta_raw=-tokens, price_sol_per_m=0.05)

    async def sell_amm(self, *a, **k) -> OrderResult:  # pragma: no cover
        raise AssertionError("unexpected AMM sell")


def _card(mint: str, price: float) -> SignalCard:
    return SignalCard(
        signal_id="SIG_LIVE", mint=mint, structure="S1", branch="S1_B_CLEAN_WASHOUT", slot=150, block_time=1_990,
        elapsed_sec=30, dev_wallet="Dev", has_genesis_mint=True, curve_pct=25.0, peak_curve_pct=25.0,
        signal_price_sol_per_m=price, live_vwap_sol_per_m=price * 0.9, u10s_buyers=9, net10s_sol=3.0,
        buyer_dispersion=0.8, organic_buyers_count=12, s01_supply_pct=5.0, s01_offload_ratio=0.9,
        s01_unexited_pct=1.0, live_purity_score=90.0, cabal_hold_pct=0.0, early_float_turnover=0.5,
        max_buy_slippage_pct=0.10, mm_syndicate_badge=None, target_channels=("BOT",),
    )


def _setup(tmp_path: Path, risk_cfg: RiskCfg | None = None):
    cfg = StrategyConfig.load()
    store = TradeStore(tmp_path / "t.db")
    rcfg = risk_cfg or RiskCfg(kill_switch_file=str(tmp_path / "KILL"))
    risk = RiskManager(rcfg, "live", store)
    live_cfg = LiveConfig(run_mode="live", risk=rcfg)
    ex = FakeExecutor()
    trader = LiveTrader(cfg, ExitStateMachine(cfg), ex, risk, store, live_cfg, "live")  # type: ignore[arg-type]
    st = TokenLiveState(MINT, cfg, ReputationStore(cfg))
    st.apply_event(ChainEvent(mint=MINT, kind=EventKind.MINT, slot=100, block_time=1_960, token_amount_ui=1e9, ori_sender="DevWallet1111111111111111111111111111111111", token_program=str(TOKEN_PROGRAM)))
    st.apply_event(ChainEvent(mint=MINT, kind=EventKind.BUY, slot=140, block_time=1_985, sol_amount=1.0, token_amount_ui=35_000_000.0, trader_wallet="Retail0001111111111111111111111111111111111", fee_bps_total=125))
    return cfg, store, risk, ex, trader, st


def test_live_trader_full_lifecycle_exact_pnl_and_sell_escalation(tmp_path: Path) -> None:
    _cfg, store, risk, ex, trader, st = _setup(tmp_path)
    price0 = st.last_price_sol_per_m

    async def scenario() -> None:
        pos = trader.on_bot_signal(_card(MINT, price0), st)
        assert pos is not None and pos.state == PositionLifecycleState.PENDING_BUY
        assert trader.on_bot_signal(_card(MINT, price0), st) is None  # single entry per mint
        await trader.drain()
        assert MINT in trader.active_positions
        p = trader.active_positions[MINT]
        assert p.state == PositionLifecycleState.HOLDING_INNER
        assert p.cost_lamports == 82_500_000 and p.held_token_raw == 3_500_000_000_000

        # +75% pump -> fixed take-profit -> sell (first attempt expires, escalated retry fills)
        tick = st.apply_event(ChainEvent(mint=MINT, kind=EventKind.BUY, slot=209, block_time=2_015, sol_amount=1.0, token_amount_ui=20_000_000.0, trader_wallet="Retail0002111111111111111111111111111111111"))
        trader.on_tick(st, tick, 209, 2_015)
        await trader.drain()

    asyncio.run(scenario())

    buy_call = ex.calls[0]
    assert buy_call["spend"] == 80_000_000  # risk.order_sol=0.1 * S1 multiplier 0.8
    assert buy_call["min_tokens"] < 3_500_000_000_000  # chain-enforced 10% max-price cap
    sells = [c for c in ex.calls if c["side"] == "SELL"]
    assert len(sells) == 2 and sells[1]["fee"] > sells[0]["fee"]  # escalated priority fee
    assert sells[0]["close_ata"] is True and sells[1]["close_ata"] is True  # retry still reclaims ATA rent

    assert MINT not in trader.active_positions and len(trader.closed_positions) == 1
    closed = trader.closed_positions[0]
    assert closed.state == PositionLifecycleState.CLOSED and closed.exit_reason == "EXIT_ALL_TP"
    assert closed.realized_net_sol == round((170_000_000 - 82_500_000) / 1e9, 9)
    assert abs(closed.realized_pnl_pct - 87_500_000 / 82_500_000 * 100) < 1e-3
    assert abs(risk.daily_net_sol - closed.realized_net_sol) < 1e-12
    assert abs(store.daily_realized_net_sol(modes=("live",)) - closed.realized_net_sol) < 1e-9
    assert store.load_open_positions("live") == []
    s = trader.summary()
    assert s["closed_trades"] == 1 and s["win_rate_pct"] == 100.0


def test_risk_manager_blocks_kill_switch_exposure_balance_and_loss_limit(tmp_path: Path) -> None:
    rcfg = RiskCfg(order_sol=0.3, max_total_exposure_sol=0.5, daily_loss_limit_sol=0.2, max_consecutive_losses=2,
                   consecutive_loss_cooldown_sec=600, kill_switch_file=str(tmp_path / "KILL"))
    _cfg, store, risk, ex, trader, st = _setup(tmp_path, rcfg)
    card = _card(MINT, 0.03)
    assert risk.check_entry(card, 0, 0.0, 5.0).order_sol == 0.24  # S1 = 0.8x * 0.30
    s2_card = _card(MINT, 0.03)
    s2_card.structure = "S2"
    assert risk.check_entry(s2_card, 0, 0.0, 5.0).order_sol == 0.36  # S2 = 1.2x * 0.30
    assert risk.check_entry(card, 0, 0.3, 5.0).reason.startswith("MAX_EXPOSURE")
    assert risk.check_entry(card, 0, 0.0, 0.28).reason.startswith("INSUFFICIENT_BALANCE")
    s3 = _card(MINT, 0.03)
    s3.structure = "S3"
    assert risk.check_entry(s3, 0, 0.0, 5.0).reason.startswith("STRUCTURE_NOT_ALLOWED")

    risk.set_kill_switch(True, "test")
    assert (tmp_path / "KILL").exists()
    assert trader.on_bot_signal(card, st) is None and trader.rejected_signals == 1
    risk.set_kill_switch(False, "test")

    risk.record_trade_result(-0.05)
    risk.record_trade_result(-0.06)  # 2 losses -> cooldown
    assert risk.check_entry(card, 0, 0.0, 5.0).reason.startswith("LOSS_STREAK_COOLDOWN")
    risk.cooldown_until = 0
    risk.record_trade_result(-0.10)
    assert risk.check_entry(card, 0, 0.0, 5.0).reason.startswith("DAILY_LOSS_LIMIT")

    # Persisted across restarts
    risk2 = RiskManager(rcfg, "live", store)
    assert risk2.consecutive_losses == risk.consecutive_losses
    assert risk2.snapshot()["rejections"] == {}


def test_canary_caps_size_and_recovery_reconciles_zero_balance(tmp_path: Path) -> None:
    rcfg = RiskCfg(order_sol=0.8, canary_max_order_sol=0.2, kill_switch_file=str(tmp_path / "K"))
    canary = RiskManager(rcfg, "canary")
    assert canary.size_for(_card(MINT, 0.03)) == 0.2

    _cfg, store, risk, ex, trader, st = _setup(tmp_path)

    async def scenario() -> int:
        trader.on_bot_signal(_card(MINT, st.last_price_sol_per_m), st)
        await trader.drain()
        assert MINT in trader.active_positions
        # Restart: new trader instance restores from SQLite; tokens vanished on-chain -> reconciled closed
        ex2 = FakeExecutor()
        ex2.held = 0
        t2 = LiveTrader(trader.cfg, ExitStateMachine(trader.cfg), ex2, RiskManager(risk.cfg, "live", store), store, trader.live_cfg, "live")  # type: ignore[arg-type]
        n = await t2.recover_open_positions()
        assert MINT not in t2.active_positions
        assert t2.closed_positions and "RECOVERED_ZERO_BALANCE" in t2.closed_positions[0].exit_reason
        return n

    assert asyncio.run(scenario()) == 0
    assert store.load_open_positions("live") == []
