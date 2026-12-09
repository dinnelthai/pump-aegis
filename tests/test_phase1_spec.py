"""Unit tests for SPEC.md Phase-1 Non-gRPC Baseline Optimizations (Tasks 1-4)."""
from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from types import SimpleNamespace
from typing import Any, List

import orjson
import pytest

from pump_aegis.config import HotReloadConfigManager
from pump_aegis.diagnostics import DiagnosticAuditLogger
from pump_aegis.engine import PumpAegisEngine
from pump_aegis.execution.live_trader import LiveTrader
from pump_aegis.execution.order_executor import OrderResult
from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader
from pump_aegis.ingest.live_sources import (
    MultiSourceStream,
    RotatingWsLogsSource,
    build_sources_from_config,
)
from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker
from pump_aegis.live_config import LiveConfig, load_live_config, redact_url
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

REPO = Path(__file__).resolve().parents[1]
MINT_CLOSED = "ClosedLedgerMint111111111111111111111111pump"
MINT_GAP = "UnclosedLedgerMint1111111111111111111111pump"


def _sample_card(mint: str = MINT_CLOSED, *, slot: int = 100, price: float = 0.05, curve_pct: float = 52.5, purity: float = 84.2) -> SignalCard:
    return SignalCard(
        signal_id="SIG_TEST_1",
        mint=mint,
        structure="S2",
        branch="S2_B_VWAP_CONSOLIDATION",
        slot=slot,
        block_time=1_700_000_100,
        elapsed_sec=25,
        dev_wallet="DevWallet1111111111111111111111111111111111",
        has_genesis_mint=True,
        curve_pct=curve_pct,
        peak_curve_pct=curve_pct,
        signal_price_sol_per_m=price,
        live_vwap_sol_per_m=price * 0.96,
        u10s_buyers=12,
        net10s_sol=3.5,
        buyer_dispersion=0.92,
        organic_buyers_count=20,
        s01_supply_pct=3.0,
        s01_offload_ratio=0.1,
        s01_unexited_pct=2.7,
        live_purity_score=purity,
        cabal_hold_pct=0.0,
        early_float_turnover=0.65,
        max_buy_slippage_pct=0.10,
        mm_syndicate_badge=None,
        target_channels=("BOT", "HUMAN"),
        token_name="TestCoin",
        token_symbol="TST",
    )


# ---------------------------------------------------------------------------
# Task 1: live.example.toml single source of truth defaults
# ---------------------------------------------------------------------------
def test_task1_live_example_defaults_aligned_with_strategy(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("ZAN_API_KEY", "zan-single-key-1234567890abcdef123456")
    monkeypatch.delenv("ZAN_API_KEYS", raising=False)
    monkeypatch.setenv("HELIUS_API_KEY", "helius-key-123456")
    monkeypatch.delenv("PUMP_AEGIS_MODE", raising=False)

    cfg = load_live_config(REPO / "config" / "live.example.toml", dotenv_path=tmp_path / "none.env")

<<<<<<< HEAD
    assert cfg.execution.cohort_exit_enabled is True
    assert cfg.execution.cohort_min_whale_sol == 3.0
    assert cfg.execution.cohort_min_whale_supply_pct == 1.5
    assert cfg.execution.live_s1_s2_curve_min_pct == 42.0
    assert cfg.execution.live_s1_s2_curve_max_pct == 78.0
=======
    strat_cfg = HotReloadConfigManager().current
    assert strat_cfg.s1.curve_pct_min == 18.0 and strat_cfg.s1.curve_pct_max == 65.0
    assert strat_cfg.s2.curve_pct_min == 20.0 and strat_cfg.s2.curve_pct_max == 78.0
    assert cfg.execution.cohort_exit_enabled is False
    assert cfg.execution.live_s1_s2_curve_min_pct == 0.0
    assert cfg.execution.live_s1_s2_curve_max_pct == 100.0
>>>>>>> 233a521d822082da970cdfe2ed1de79ec4bff4fa
    assert cfg.execution.max_entry_chase_pct == 0.10
    assert cfg.execution.max_negative_buy_slippage_pct == 0.0
    assert cfg.execution.pre_buy_holder_check is True
    assert cfg.execution.pre_buy_holder_check_async_post_fill is True
    assert cfg.execution.reject_cashback_coins is True
    assert cfg.execution.reject_mayhem_coins is True
    assert cfg.execution.max_allowed_fee_bps == 250
    assert cfg.stream.stall_gap_sec == 4.0

    src_map = {s.name: s for s in cfg.stream_sources}
    assert src_map["zan-ws"].enabled is True
    assert src_map["helius-ws"].enabled is False
    active_names = [s.name for s in cfg.active_stream_sources]
    assert "zan-ws" in active_names and "helius-ws" not in active_names


# ---------------------------------------------------------------------------
# Task 2: mark_data_gap() ledger-closed isolation
# ---------------------------------------------------------------------------
def test_task2_mark_data_gap_preserves_closed_ledger_and_taints_unclosed(monkeypatch) -> None:
    eng = PumpAegisEngine(load_dev_history=False, require_observed_create=True, block_entries_after_gap=True)
    p = eng.cfg.protocol

    # Closed-ledger pool: observed wallet holdings match curve sold tokens within 0.5%
    st_closed = TokenLiveState(MINT_CLOSED, eng.cfg, eng.reputation)
    st_closed.has_genesis_mint = True
    st_closed.curve_pct = 50.0
    sold_tokens_ui = (50.0 / 100.0) * p.real_curve_tokens_init_ui
    st_closed.wallet_net_tokens["BuyerA"] = sold_tokens_ui
    assert st_closed.is_ledger_closed(0.5) is True

    # Unclosed-ledger pool: curve says 50% sold, but observed wallets only hold 10% (missing swaps during gap)
    st_gap = TokenLiveState(MINT_GAP, eng.cfg, eng.reputation)
    st_gap.has_genesis_mint = True
    st_gap.curve_pct = 50.0
    st_gap.wallet_net_tokens["BuyerB"] = sold_tokens_ui * 0.2
    assert st_gap.is_ledger_closed(0.5) is False

    eng.active_pools[MINT_CLOSED] = st_closed
    eng.active_pools[MINT_GAP] = st_gap

    tainted = eng.mark_data_gap(tol_pct=0.5)
    assert tainted == 1
    assert st_closed.data_gap is False
    assert st_gap.data_gap is True

    # Verify signal emission: closed-ledger pool still emits, unclosed pool is blocked by DATA_GAP
    card_closed = _sample_card(MINT_CLOSED, slot=200)
    card_gap = _sample_card(MINT_GAP, slot=201)
    monkeypatch.setattr(eng.evaluator, "evaluate_on_buy_swap", lambda st, ev, now_mono_ms=None: [card_closed if st.mint == MINT_CLOSED else card_gap])

    ev_dummy = ChainEvent(mint=MINT_CLOSED, kind=EventKind.BUY, slot=200, block_time=1_700_000_100, sol_amount=1.0, token_amount_ui=20_000_000.0)
    accepted_closed = eng._on_slow_event(st_closed, -1, ev_dummy, None)
    accepted_gap = eng._on_slow_event(st_gap, -1, ev_dummy, None)

    assert len(accepted_closed) == 1 and accepted_closed[0].mint == MINT_CLOSED
    assert accepted_gap == []
    assert eng.live_guard_blocks["DATA_GAP"] == 1


# ---------------------------------------------------------------------------
# Task 3: Multi-Key Active-Standby Rotation Pool
# ---------------------------------------------------------------------------
def test_task3_multi_key_config_expansion_and_redaction(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("ZAN_API_KEY", raising=False)
    monkeypatch.setenv("ZAN_API_KEYS", "SECRET_ZAN_K1_ABCDEF, SECRET_ZAN_K2_GHIJKL, SECRET_ZAN_K3_MNOPQR")
    monkeypatch.delenv("HELIUS_API_KEY", raising=False)
    monkeypatch.delenv("PUMP_AEGIS_MODE", raising=False)

    cfg = load_live_config(REPO / "config" / "live.example.toml", dotenv_path=tmp_path / "none.env")

    zan_rpcs = [e for e in cfg.active_rpc_endpoints if e.name.startswith("zan")]
    assert [e.name for e in zan_rpcs] == ["zan-1", "zan-2", "zan-3"]
    assert all("SECRET_ZAN_" not in redact_url(e.http_url) for e in zan_rpcs)

    zan_ws = next(s for s in cfg.active_stream_sources if s.name == "zan-ws")
    assert len(zan_ws.urls) == 3
    assert zan_ws.rate_limit_cooldown_sec == 3600.0
    assert "SECRET_ZAN_" not in redact_url(zan_ws.url)

    sources = build_sources_from_config([vars(s) for s in cfg.active_stream_sources], cfg.stream.commitment)
    assert len(sources) == 1
    assert isinstance(sources[0], RotatingWsLogsSource)
    assert len(sources[0].urls) == 3


def test_task3_rotating_ws_active_standby_429_cooldown_and_redaction(monkeypatch, caplog) -> None:
    keys = ["ZAN_SECRET_KEY_AAA111", "ZAN_SECRET_KEY_BBB222", "ZAN_SECRET_KEY_CCC333"]
    urls = [f"wss://api.zan.top/node/ws/v1/solana/mainnet/{k}" for k in keys]

    active_conns = 0
    max_concurrent = 0
    connect_log: List[str] = []
    now_clock = [1000.0]

    msg_ok = json.dumps({
        "params": {"result": {"context": {"slot": 55}, "value": {"signature": "SIG_OK_1", "err": None, "logs": ["Program log: ok"]}}}
    })

    class FakeWs:
        def __init__(self, url: str) -> None:
            self.url = url
            self._sent = 0

        async def __aenter__(self) -> "FakeWs":
            nonlocal active_conns, max_concurrent
            connect_log.append(self.url)
            if keys[0] in self.url:
                raise RuntimeError(f"server rejected WebSocket connection: HTTP 429 for {self.url}")
            if keys[1] in self.url:
                raise RuntimeError("usage cap reached on this plan")
            active_conns += 1
            max_concurrent = max(max_concurrent, active_conns)
            return self

        async def __aexit__(self, *args: Any) -> None:
            nonlocal active_conns
            active_conns = max(0, active_conns - 1)

        async def send(self, _data: str) -> None:
            return None

        async def recv(self) -> str:
            if self._sent == 0:
                self._sent += 1
                return msg_ok
            await asyncio.sleep(0.05)
            src.stop()
            raise asyncio.CancelledError()

    monkeypatch.setattr("pump_aegis.ingest.live_sources.websockets.connect", lambda url, **_kw: FakeWs(url))

    src = RotatingWsLogsSource("zan-ws", urls, rate_limit_cooldown_sec=3600.0, clock=lambda: now_clock[0])
    cb = StreamCircuitBreaker(max_lag_ms=1500)
    ms = MultiSourceStream([src], cb)

    async def _run() -> None:
        q: asyncio.Queue[Any] = asyncio.Queue()
        with caplog.at_level(logging.WARNING, logger="pump_aegis.ingest"):
            try:
                await asyncio.wait_for(src.run(q), timeout=2.0)
            except asyncio.CancelledError:
                pass
        assert q.qsize() == 1

    asyncio.run(_run())

    # Strictly 1 concurrent connection at any time
    assert max_concurrent == 1
    assert connect_log == urls
    # Key 0 and Key 1 cooled down, Key 2 active
    snap = ms.snapshot()["sources"][0]
    assert snap["active_key_index"] == 2
    assert snap["total_keys"] == 3
    assert snap["available_keys"] == 1
    assert snap["cooled_down_keys"] == 2
    assert snap["key_rotations"] == 2

    # Ensure zero plaintext API key leakage in snapshot and logs
    snap_json = json.dumps(snap)
    log_text = "\n".join(r.getMessage() for r in caplog.records)
    for k in keys:
        assert k not in snap_json
        assert k not in log_text


def test_task3_all_keys_cooled_down_sleeps_without_reconnect_storm(monkeypatch) -> None:
    urls = [
        "wss://api.zan.top/node/ws/v1/solana/mainnet/KEY_ONE_SECRET_999999",
        "wss://api.zan.top/node/ws/v1/solana/mainnet/KEY_TWO_SECRET_888888",
    ]
    attempts = 0
    sleeps: List[float] = []

    class Always429:
        def __init__(self, url: str) -> None:
            self.url = url

        async def __aenter__(self) -> "Always429":
            nonlocal attempts
            attempts += 1
            raise RuntimeError("HTTP 429 Too Many Requests")

        async def __aexit__(self, *args: Any) -> None:
            return None

    async def fake_sleep(sec: float) -> None:
        sleeps.append(sec)
        src.stop()

    monkeypatch.setattr("pump_aegis.ingest.live_sources.websockets.connect", lambda url, **_kw: Always429(url))
    monkeypatch.setattr("pump_aegis.ingest.live_sources.asyncio.sleep", fake_sleep)

    src = RotatingWsLogsSource("zan-ws", urls, rate_limit_cooldown_sec=3600.0, max_cooldown_sleep_sec=60.0, clock=lambda: 500.0)
    asyncio.run(src.run(asyncio.Queue()))

    assert attempts == 2  # Tried key 0, rotated to key 1, both cooled down -> slept instead of spinning
    assert sleeps == [60.0]
    snap = src.snapshot_stats()
    assert snap["available_keys"] == 0 and snap["cooled_down_keys"] == 2 and snap["reconnects"] == 0


def test_task3_max_messages_per_key_proactive_rotation(monkeypatch) -> None:
    urls = [
        "wss://api.zan.top/node/ws/v1/solana/mainnet/ROT_KEY_1_ABCDEF",
        "wss://api.zan.top/node/ws/v1/solana/mainnet/ROT_KEY_2_GHIJKL",
    ]
    connected_urls: List[str] = []
    msg_counter = [0]

    class FakeWs:
        def __init__(self, url: str) -> None:
            self.url = url

        async def __aenter__(self) -> "FakeWs":
            connected_urls.append(self.url)
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def send(self, _data: str) -> None:
            return None

        async def recv(self) -> str:
            msg_counter[0] += 1
            if msg_counter[0] > 3:
                src.stop()
                raise asyncio.CancelledError()
            return json.dumps({
                "params": {"result": {"context": {"slot": 100 + msg_counter[0]}, "value": {"signature": f"SIG_ROT_{msg_counter[0]}", "err": None, "logs": ["Program log: tick"]}}}
            })

    monkeypatch.setattr("pump_aegis.ingest.live_sources.websockets.connect", lambda url, **_kw: FakeWs(url))

    src = RotatingWsLogsSource("zan-ws", urls, max_messages_per_key=2)

    async def _run() -> asyncio.Queue[Any]:
        q: asyncio.Queue[Any] = asyncio.Queue()
        try:
            await asyncio.wait_for(src.run(q), timeout=2.0)
        except asyncio.CancelledError:
            pass
        return q

    q = asyncio.run(_run())
    assert q.qsize() == 3
    assert connected_urls == urls  # Rotated cleanly from key 0 -> key 1 after 2 messages
    snap = src.snapshot_stats()
    assert snap["active_key_index"] == 1
    assert snap["key_rotations"] == 1
    assert snap["cooled_down_keys"] == 0


# ---------------------------------------------------------------------------
# Task 4: POSITION_CLOSED audit fields & backward-compatible PositionRecord
# ---------------------------------------------------------------------------
def test_task4_shadow_and_live_position_closed_audit_fields_and_backcompat(tmp_path: Path) -> None:
    cfg = HotReloadConfigManager().current
    audit = DiagnosticAuditLogger(tmp_path / "logs")
    ex_m = ExitStateMachine(cfg)

    # 1. ShadowPaperTrader POSITION_CLOSED audit fields
    shadow = ShadowPaperTrader(cfg, ex_m, order_sol=0.1, ledger_path=tmp_path / "shadow.jsonl", audit=audit)
    st = TokenLiveState(MINT_CLOSED, cfg, PumpAegisEngine(load_dev_history=False).reputation)
    st.has_genesis_mint = True
    st.curve_pct = 52.5
    st.last_price_sol_per_m = 0.05
    card = _sample_card(MINT_CLOSED, slot=100, price=0.05, curve_pct=52.5, purity=84.2)

    pos = shadow.on_bot_signal(card, st)
    assert pos is not None
    # Fill on slot 102 -> slot_lag = 2
    st.last_price_sol_per_m = 0.05
    st.curve_pct = 54.0
    shadow.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), slot=102, block_time=1_700_000_102)
    # Trigger TP on slot 110 at curve 76.4%
    st.last_price_sol_per_m = 0.12
    st.curve_pct = 76.4
    shadow.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), slot=110, block_time=1_700_000_120)
    # Confirm exit fill on slot 111
    shadow.on_tick(st, TickUpdateResult(is_valid_inner_swap=True), slot=111, block_time=1_700_000_122)

    # 2. LiveTrader POSITION_CLOSED audit fields
    store = TradeStore(tmp_path / "live.db")
    live_cfg = LiveConfig()
    risk = RiskManager(live_cfg.risk, "dryrun", store)
    fake_exec = SimpleNamespace(balance_sol=5.0, simulate_only=True)
    lt = LiveTrader(cfg, ExitStateMachine(cfg), fake_exec, risk, store, live_cfg, "dryrun")  # type: ignore[arg-type]
    lt.audit = audit

    st_live = TokenLiveState(MINT_GAP, cfg, PumpAegisEngine(load_dev_history=False).reputation)
    st_live.curve_pct = 68.8
    lt._states[MINT_GAP] = st_live

    card2 = _sample_card(MINT_GAP, slot=300, price=0.04, curve_pct=41.5, purity=91.0)
    pos2 = lt.exit_machine.create_pending_position(card2, order_sol=0.1)
    pos2.cost_lamports = 100_000_000
    pos2.proceeds_lamports = 145_000_000
    pos2.held_token_raw = 1_000_000
    lt.exit_machine.confirm_buy_fill(pos2, fill_slot=303, fill_ts=1_700_000_300, fill_price_sol_per_m=0.04)
    lt.active_positions[MINT_GAP] = pos2
    lt.exit_machine._issue_exit(pos2, PositionLifecycleState.EXIT_ALL_TP, 1.0, 310, 1_700_000_320, 0.06, False, "TP +45% reached")
    lt._apply_sell_fill(pos2, OrderResult(True, "SIMULATED", "SELL", "CURVE", sig="SIG_SELL_1", lamports_delta=145_000_000, token_delta_raw=-1_000_000, price_sol_per_m=0.06, slot=311, block_time=1_700_000_322), 1_000_000, 0.06)
    store.close()

    # Inspect decisions.jsonl
    rows = [orjson.loads(ln) for ln in (tmp_path / "logs" / "decisions.jsonl").read_bytes().splitlines() if ln.strip()]
    closed = [r for r in rows if r.get("event") == "POSITION_CLOSED"]
    assert len(closed) == 2

    sh_rec, lv_rec = closed[0], closed[1]
    assert sh_rec["mint"] == MINT_CLOSED
    assert sh_rec["exit_note"] and "TP" in sh_rec["exit_note"]
    assert sh_rec["entry_curve_pct"] == 52.5
    assert sh_rec["exit_curve_pct"] == 76.4
    assert sh_rec["entry_purity"] == 84.2
    assert sh_rec["slot_lag"] == 2

    assert lv_rec["mint"] == MINT_GAP
    assert lv_rec["exit_note"] == "TP +45% reached"
    assert lv_rec["entry_curve_pct"] == 41.5
    assert lv_rec["exit_curve_pct"] == 68.8
    assert lv_rec["entry_purity"] == 91.0
    assert lv_rec["slot_lag"] == 3

    # 3. Backward compatibility of PositionRecord.from_dict() with legacy dicts missing new fields
    legacy_dict = pos.to_dict()
    for k in ("exit_note", "entry_curve_pct", "exit_curve_pct", "entry_purity"):
        legacy_dict.pop(k, None)
    restored = PositionRecord.from_dict(legacy_dict)
    assert restored.mint == MINT_CLOSED
    assert restored.exit_note == ""
    assert restored.entry_curve_pct == 0.0
    assert restored.exit_curve_pct == 0.0
    assert restored.entry_purity == 0.0
