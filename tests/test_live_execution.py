"""Live execution layer conformance: official IDL account orders, PDAs, Borsh decoders, curve math, config, ingest."""

from __future__ import annotations

import base64
import json
import os
from pathlib import Path
import struct

from solders.keypair import Keypair
from solders.pubkey import Pubkey

from pump_aegis.chain.constants import (
    DISC_AMM_SELL_V2,
    DISC_BUY_EXACT_QUOTE_IN_V3,
    DISC_BUY_V3,
    DISC_SELL_V3,
    PUMP_AMM_PROGRAM,
    PUMP_FEES_PROGRAM,
    PUMP_PROGRAM,
    SYSTEM_PROGRAM,
    TOKEN_2022_PROGRAM,
    TOKEN_PROGRAM,
    amm_event_authority,
    amm_global_config_pda,
    bonding_curve_pda,
    fee_config_pda,
    pump_event_authority,
    pump_global_pda,
)
from pump_aegis.execution.curve_math import (
    min_sol_out_for_price,
    min_tokens_out_for_max_price,
    price_sol_per_m_from_reserves,
    quote_sol_out_for_tokens_in,
    quote_tokens_out_for_sol_in,
)
from pump_aegis.execution.pump_instructions import (
    AmmPoolInfo,
    build_amm_sell_v2_ix,
    build_buy_exact_quote_in_v3_ix,
    build_sell_v3_ix,
    compute_budget_ixs,
    decode_amm_pool_account,
    sign_transaction,
)
from pump_aegis.ingest.live_sources import MultiSourceStream, RawTxEnvelope, WsLogsSource, parse_logs_notification
from pump_aegis.ingest.pumpfun_decoder import (
    ANCHOR_DISC_CREATE_EVENT,
    ANCHOR_DISC_TRADE_EVENT,
    PurePumpScopeGuard,
    decode_program_logs,
)
from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker
from pump_aegis.config import StrategyConfig
from pump_aegis.live_config import load_live_config, redact_url
from pump_aegis.models import EventKind

REPO = Path(__file__).resolve().parents[1]
IDL_PUMP = json.loads((REPO / "config" / "idl" / "pump.json").read_text())
IDL_AMM = json.loads((REPO / "config" / "idl" / "pump_amm.json").read_text())

USER = Keypair.from_seed(bytes(range(32)))
MINT = Pubkey.from_string("9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin")


def _ix(idl: dict, name: str) -> dict:
    return next(i for i in idl["instructions"] if i["name"] == name)


def _assert_matches_idl(idl_ix: dict, metas: list) -> None:
    accs = idl_ix["accounts"]
    assert len(metas) == len(accs), f"{idl_ix['name']}: {len(metas)} != {len(accs)}"
    for meta, spec in zip(metas, accs):
        assert meta.is_writable == bool(spec.get("writable")), spec["name"]
        assert meta.is_signer == bool(spec.get("signer")), spec["name"]
        if "address" in spec:
            assert str(meta.pubkey) == spec["address"], spec["name"]


def test_discriminators_and_known_pdas_match_official_idl() -> None:
    assert list(DISC_BUY_V3) == _ix(IDL_PUMP, "buy_v3")["discriminator"]
    assert list(DISC_BUY_EXACT_QUOTE_IN_V3) == _ix(IDL_PUMP, "buy_exact_quote_in_v3")["discriminator"]
    assert list(DISC_SELL_V3) == _ix(IDL_PUMP, "sell_v3")["discriminator"]
    assert list(DISC_AMM_SELL_V2) == _ix(IDL_AMM, "sell_v2")["discriminator"]
    ev = {e["name"]: e["discriminator"] for e in IDL_PUMP["events"]}
    assert list(ANCHOR_DISC_TRADE_EVENT) == ev["TradeEvent"]
    assert list(ANCHOR_DISC_CREATE_EVENT) == ev["CreateEvent"]

    assert str(pump_global_pda()) == "4wTV1YmiEkRvAtNtsSGPtUrqRYQMe5SKy2uB4Jjaxnjf"
    assert str(pump_event_authority()) == "Ce6TQqeHC9p8KetsN6JsjHK7UTZk7nasjjnr7XxXp9F1"
    assert str(fee_config_pda(PUMP_PROGRAM)) == "8Wf5TiAheLUqBrKXeYg2JtAFFMWtKdG2BSFgqUcPVwTt"
    assert str(amm_global_config_pda()) == "ADyA8hdefvWN2dbGGWFotbzWxrAvLW83WG6QCVXvJKqw"
    assert str(amm_event_authority()) == "GS4CU59F31iL7aR2Q8zVS8DRrcRnXX1yjQ66TqNVQnaR"


def test_curve_v3_and_amm_sell_v2_account_lists_match_idl() -> None:
    user = USER.pubkey()
    buy = build_buy_exact_quote_in_v3_ix(user, MINT, TOKEN_2022_PROGRAM, 100_000_000, 1_000_000)
    _assert_matches_idl(_ix(IDL_PUMP, "buy_exact_quote_in_v3"), buy.accounts)
    assert buy.program_id == PUMP_PROGRAM
    assert bytes(buy.data[:8]) == DISC_BUY_EXACT_QUOTE_IN_V3
    assert struct.unpack_from("<QQ", bytes(buy.data), 8) == (100_000_000, 1_000_000)
    assert buy.accounts[5].pubkey == bonding_curve_pda(MINT)
    assert buy.accounts[3].pubkey == TOKEN_2022_PROGRAM

    sell = build_sell_v3_ix(user, MINT, TOKEN_PROGRAM, 5_000_000, 0)
    _assert_matches_idl(_ix(IDL_PUMP, "sell_v3"), sell.accounts)

    pool = AmmPoolInfo(Pubkey.new_unique(), MINT, Pubkey.from_string("So11111111111111111111111111111111111111112"), Pubkey.new_unique(), Pubkey.new_unique())
    amm = build_amm_sell_v2_ix(user, pool, TOKEN_2022_PROGRAM, 1_000, 1)
    _assert_matches_idl(_ix(IDL_AMM, "sell_v2"), amm.accounts)
    assert amm.program_id == PUMP_AMM_PROGRAM
    assert amm.accounts[13].pubkey == fee_config_pda(PUMP_AMM_PROGRAM)

    # Full tx compiles & signs within packet limits
    ixs = compute_budget_ixs(140_000, 100_000) + [buy]
    _tx, raw, sig = sign_transaction(USER, ixs, "11111111111111111111111111111111")
    assert len(raw) < 1232 and len(sig) > 60


def test_amm_pool_account_decoder_offsets() -> None:
    base, quote, pb, pq = (Pubkey.new_unique() for _ in range(4))
    data = bytearray(8 + 1 + 2 + 32)
    data += bytes(base) + bytes(quote) + bytes(32) + bytes(pb) + bytes(pq) + struct.pack("<Q", 1) + bytes(32)
    data += bytes([0, 1]) + (123_456_789).to_bytes(16, "little", signed=True)
    info = decode_amm_pool_account(Pubkey.new_unique(), bytes(data))
    assert (info.base_mint, info.quote_mint, info.pool_base_token_account, info.pool_quote_token_account) == (base, quote, pb, pq)
    assert info.is_cashback_coin is True and info.virtual_quote_reserves == 123_456_789


def _borsh_str(s: str) -> bytes:
    b = s.encode()
    return struct.pack("<I", len(b)) + b


def _trade_event_bytes(mint: Pubkey, user: Pubkey, is_buy: bool, sol: int, tok: int, quote_mint: Pubkey | None = None) -> bytes:
    b = ANCHOR_DISC_TRADE_EVENT + bytes(mint) + struct.pack("<QQB", sol, tok, int(is_buy)) + bytes(user)
    b += struct.pack("<q", 1_765_000_000)
    b += struct.pack("<4Q", 40_000_000_000, 800_000_000_000_000, 10_000_000_000, 700_000_000_000_000)
    b += bytes(32) + struct.pack("<QQ", 95, 1000) + bytes(Pubkey.new_unique()) + struct.pack("<QQ", 30, 300)
    b += bytes([1]) + struct.pack("<QQQq", 0, 0, 0, 0) + _borsh_str("buy_v3") + bytes([0])
    b += struct.pack("<QQQQ", 0, 0, 5, 50) + struct.pack("<I", 1) + bytes(34)
    b += bytes(quote_mint or Pubkey.from_string("So11111111111111111111111111111111111111112"))
    b += struct.pack("<QQQQQQQQ", sol, 0, 0, 0, 0, 0, 0, 0)
    return b


def _create_event_bytes(mint: Pubkey, user: Pubkey) -> bytes:
    b = ANCHOR_DISC_CREATE_EVENT + _borsh_str("Name") + _borsh_str("SYM") + _borsh_str("https://x/y.json")
    b += bytes(mint) + bytes(bonding_curve_pda(mint)) + bytes(user) + bytes(user)
    b += struct.pack("<qQQQQ", 1_765_000_000, 1_073_000_000_000_000, 30_000_000_000, 793_100_000_000_000, 1_000_000_000_000_000)
    b += bytes(TOKEN_2022_PROGRAM) + bytes([0, 0]) + bytes(Pubkey.default()) + struct.pack("<QQ", 0, 0) + bytes([0, 0])
    return b


def _logs(*payloads: bytes) -> list[str]:
    out = ["Program 6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P invoke [1]"]
    out += ["Program data: " + base64.b64encode(p).decode() for p in payloads]
    return out


def test_full_create_and_trade_event_decoding() -> None:
    mint = Pubkey.from_string("2eGPVuhr6nJLzRANVb1rWaeHzwCFrcpxWv1Xh1Gwpump")
    dev = USER.pubkey()
    evs = decode_program_logs(
        _logs(_create_event_bytes(mint, dev), _trade_event_bytes(mint, dev, True, 1_500_000_000, 50_000_000_000_000)),
        slot=321,
        tx_sig="SIG1",
        gas_lamports=85_000,
        source="t",
    )
    assert [e.kind for e in evs] == [EventKind.MINT, EventKind.BUY]
    create, buy = evs
    assert create.mint == str(mint) and create.trader_wallet == str(dev)
    assert create.token_amount_ui == 1_000_000_000.0 and create.token_program == str(TOKEN_2022_PROGRAM)
    assert create.gas_lamports == 85_000 and create.slot == 321
    assert buy.sol_amount == 1.5 and buy.token_amount_ui == 50_000_000.0
    assert buy.virtual_sol_reserves_lamports == 40_000_000_000
    assert buy.real_token_reserves_ui == 700_000_000.0
    assert buy.fee_bps_total == 95 + 30 and buy.buyback_bps == 5 and buy.ix_name == "buy_v3"
    assert buy.quote_mint == "So11111111111111111111111111111111111111112"
    assert buy.block_time == 1_765_000_000 and buy.seq_order > create.seq_order


def test_scope_guard_rejects_non_sol_quote_curves() -> None:
    cfg = StrategyConfig.load()
    guard = PurePumpScopeGuard(cfg)
    usdc = Pubkey.from_string("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v")
    mint = Pubkey.from_string("2eGPVuhr6nJLzRANVb1rWaeHzwCFrcpxWv1Xh1Gwpump")
    ev = decode_program_logs(_logs(_trade_event_bytes(mint, USER.pubkey(), True, 1_000_000_000, 30_000_000_000_000, usdc)), slot=1)[0]
    assert guard.allow_event(ev) is False and guard.rejected_non_sol_quote_count == 1


def test_curve_math_bounds() -> None:
    v_sol, v_tok = 30_000_000_000, 1_073_000_000_000_000
    p = price_sol_per_m_from_reserves(v_sol, v_tok)
    assert abs(p - 0.02796) < 1e-4
    tokens = quote_tokens_out_for_sol_in(100_000_000, v_sol, v_tok, 125)
    assert 3_400_000_000_000 < tokens < 3_600_000_000_000
    back = quote_sol_out_for_tokens_in(tokens, v_sol + 98_765_432, v_tok - tokens, 125)
    assert 96_000_000 < back < 100_000_000
    min_tok = min_tokens_out_for_max_price(100_000_000, p * 1.10, 125)
    assert min_tok < tokens  # 10% slippage cap below the spot fill
    assert min_sol_out_for_price(tokens, p, 1.0, 125) == 0
    assert 0 < min_sol_out_for_price(tokens, p, 0.15, 125) < back


def test_live_config_env_interpolation_and_unresolved_skips(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("HELIUS_API_KEY", "abc123SECRET")
    monkeypatch.setenv("QUICKNODE_RPC_URL", "https://demo.solana-mainnet.quiknode.pro/deadbeef0123456789abcdef01234567/")
    monkeypatch.setenv("QUICKNODE_WS_URL", "wss://demo.solana-mainnet.quiknode.pro/deadbeef0123456789abcdef01234567/")
    monkeypatch.delenv("TRITON_RPC_URL", raising=False)
    monkeypatch.delenv("ZAN_API_KEY", raising=False)
    monkeypatch.delenv("ZAN_API_KEYS", raising=False)
    monkeypatch.delenv("PUMP_AEGIS_MODE", raising=False)
    cfg = load_live_config(REPO / "config" / "live.example.toml", dotenv_path=tmp_path / "none.env")
    names = [e.name for e in cfg.active_rpc_endpoints]
    assert "helius" in names and "quicknode" in names and "triton" not in names and "zan" not in names
    assert any(s.kind == "ws_logs" for s in cfg.active_stream_sources)
    assert all(s.name != "helius-ws" for s in cfg.active_stream_sources)
    assert cfg.risk.order_sol == 0.1 and cfg.risk.allowed_structures == ("S1", "S2")
    assert "abc123SECRET" not in redact_url(cfg.active_rpc_endpoints[0].http_url)
    assert "deadbeef0123456789abcdef01234567" not in redact_url(
        next(e.http_url for e in cfg.active_rpc_endpoints if e.name == "quicknode")
    )
    assert cfg.validate() == []  # shadow mode needs only a stream


def test_multisource_dedup_first_arrival_and_gap_detection() -> None:
    cb = StreamCircuitBreaker(max_lag_ms=1500)
    a = WsLogsSource("helius", "wss://a")
    b = WsLogsSource("triton", "wss://b")
    gaps: list = []
    ms = MultiSourceStream([a, b], cb, stall_gap_sec=2.0, on_gap=gaps.append)
    mint = Pubkey.from_string("2eGPVuhr6nJLzRANVb1rWaeHzwCFrcpxWv1Xh1Gwpump")
    logs = _logs(_trade_event_bytes(mint, USER.pubkey(), True, 1_000_000_000, 30_000_000_000_000))
    first = ms.ingest_envelope(RawTxEnvelope(10, "SIGX", logs, None, "triton", 100.0))
    dup = ms.ingest_envelope(RawTxEnvelope(10, "SIGX", logs, None, "helius", 100.1))
    assert len(first) == 1 and dup == [] and ms.duplicate_txs == 1
    assert b.stats.first_arrivals == 1 and a.stats.first_arrivals == 0
    assert first[0].gas_lamports == 5000  # logsSubscribe carries no fee

    ms._check_gap(103.0)  # 3s silence -> gap opened, entries halted
    assert cb.connected is False
    ms.ingest_envelope(RawTxEnvelope(11, "SIGY", logs, 12_345, "helius", 103.5))
    assert len(gaps) == 1 and cb.connected is True

    raw = json.dumps({"params": {"result": {"context": {"slot": 77}, "value": {"signature": "S", "err": None, "logs": logs}}}})
    env = parse_logs_notification(raw, "x")
    assert env is not None and env.slot == 77 and env.logs == logs


def test_engine_live_guards_block_unobserved_create_and_gap_pools() -> None:
    from pump_aegis.engine import PumpAegisEngine

    fx = REPO / "tests" / "fixtures" / "oos_sample_slice.parquet"
    base = PumpAegisEngine(load_dev_history=True)
    base.replay_parquet(fx)
    guarded = PumpAegisEngine(load_dev_history=True, require_observed_create=True, block_entries_after_gap=True)
    guarded.replay_parquet(fx)

    def _mints(e: PumpAegisEngine) -> set:
        return {p.mint for p in e.trader.closed_positions} | {p.mint for p in e.trader.cancelled_buys}

    non_genesis = {c.mint for c in base.emitted_signals if not c.has_genesis_mint}
    entered_non_genesis = _mints(base) & non_genesis
    assert entered_non_genesis, "fixture should contain non-genesis bot entries"
    assert _mints(guarded) == _mints(base) - non_genesis
    assert guarded.live_guard_blocks["NO_OBSERVED_CREATE"] >= len(entered_non_genesis)

    # Gap taint: every in-RAM pool is excluded from auto entries after a stream gap
    from pump_aegis.state.token_live_state import TokenLiveState

    guarded.active_pools["X" * 40 + "pump"] = TokenLiveState("X" * 40 + "pump", guarded.cfg, guarded.reputation)
    assert guarded.mark_data_gap() == 1
    assert all(st.data_gap for st in guarded.active_pools.values())


def test_yellowstone_update_parsing_and_target_normalization() -> None:
    from pump_aegis.ingest.live_sources import YellowstoneGrpcSource, parse_yellowstone_tx_update
    from pump_aegis.ingest.yellowstone import geyser_pb2

    src = YellowstoneGrpcSource("triton", "https://abc.rpcpool.com", x_token="t")
    assert src._target() == ("abc.rpcpool.com:443", True)
    assert YellowstoneGrpcSource("l", "http://127.0.0.1:10000")._target() == ("127.0.0.1:10000", False)

    mint = Pubkey.from_string("2eGPVuhr6nJLzRANVb1rWaeHzwCFrcpxWv1Xh1Gwpump")
    upd = geyser_pb2.SubscribeUpdateTransaction()
    upd.slot = 4242
    upd.transaction.signature = bytes(range(64))
    upd.transaction.meta.fee = 105_000
    upd.transaction.meta.log_messages.extend(_logs(_trade_event_bytes(mint, USER.pubkey(), False, 2_000_000_000, 40_000_000_000_000)))
    env = parse_yellowstone_tx_update(upd, "triton")
    assert env is not None and env.slot == 4242 and env.fee_lamports == 105_000 and len(env.signature) > 80
    evs = decode_program_logs(env.logs, env.slot, env.signature, env.fee_lamports)
    assert evs[0].kind == EventKind.SELL and evs[0].gas_lamports == 105_000


def test_runner_assembles_dryrun_stack_with_env_key(tmp_path: Path, monkeypatch) -> None:
    from pump_aegis.execution.live_trader import LiveTrader
    from pump_aegis.live_runner import LiveBotRunner

    kp = Keypair()
    monkeypatch.setenv("PUMP_AEGIS_PRIVATE_KEY", str(kp))
    monkeypatch.setenv("HELIUS_API_KEY", "ZZSECRETKEY987")
    monkeypatch.setenv("ZAN_API_KEY", "ZANSECRETKEY1234567890abcdef1234")
    monkeypatch.delenv("ZAN_API_KEYS", raising=False)
    monkeypatch.delenv("PUMP_AEGIS_MODE", raising=False)
    cfg = load_live_config(REPO / "config" / "live.example.toml", dotenv_path=tmp_path / "none.env")
    cfg.sqlite_path = str(tmp_path / "bot.db")
    cfg.risk.kill_switch_file = str(tmp_path / "KILL")
    runner = LiveBotRunner(cfg, mode="dryrun")
    eng = runner.build()
    assert isinstance(eng.trader, LiveTrader) and eng.trader is eng.shadow_trader
    assert runner.executor is not None and runner.executor.simulate_only is True
    assert runner.executor.wallet_str == str(kp.pubkey())
    assert eng.require_observed_create and eng.block_entries_after_gap and eng.trading_mode == "dryrun"
    assert runner.stream is not None and len(runner.stream.sources) >= 1
    desc = json.dumps(runner.describe())
    assert "ZZSECRETKEY987" not in desc and "ZANSECRETKEY1234567890abcdef1234" not in desc
    runner.store.close()
