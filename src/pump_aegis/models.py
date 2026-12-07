"""Core domain events, signal payloads, exit state machine enums, and pool settlement models."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from enum import Enum, IntEnum
from typing import Any, Dict, List, Optional, Set, Tuple


class EventKind(IntEnum):
    BUY = 1
    SELL = 2
    TRANSFER_OR_MIGRATION = 3
    MINT = 8
    CURVE_ACCOUNT_SYNC = 9


class LethalGateCode(str, Enum):
    NONE = "PASS"
    L1_FACTORY_DEV = "L1_FACTORY_DEV"
    L1B_BURNER_BRIDGE = "L1B_BURNER_BRIDGE"
    L2_STEALTH_SPL = "L2_STEALTH_SPL"
    L3_RUGGER_CABAL = "L3_RUGGER_CABAL"
    L4_MID_BLEED = "L4_MID_BLEED"
    L5_FAKE_WASH = "L5_FAKE_WASH"


class PositionLifecycleState(str, Enum):
    IDLE = "IDLE"
    PENDING_BUY = "PENDING_BUY"
    HOLDING_INNER = "HOLDING_INNER"
    BIFURCATION_94 = "BIFURCATION_94"
    HOLDING_OUTER_MOONBAG = "HOLDING_OUTER_MOONBAG"
    EXIT_ALL_EMERGENCY = "EXIT_ALL_EMERGENCY"
    EXIT_ALL_DANGER_94 = "EXIT_ALL_DANGER_94"
    EXIT_ALL_TP = "EXIT_ALL_TP"
    EXIT_ALL_TRAIL = "EXIT_ALL_TRAIL"
    EXIT_ALL_SL = "EXIT_ALL_SL"
    EXIT_ALL_TIMESTOP = "EXIT_ALL_TIMESTOP"
    CLOSED = "CLOSED"


@dataclass(slots=True)
class ChainEvent:
    """Normalized tick-level Solana Pump.fun event (exact integer-derived SOL & UI token precision)."""

    mint: str
    kind: EventKind
    slot: int
    block_time: int
    seq_order: int = 0
    tx_sig: str = ""
    sol_amount: float = 0.0
    token_amount_ui: float = 0.0
    raw_lamports: int = 0
    raw_token_units: int = 0
    trader_wallet: str = ""
    caller: str = ""
    receiver: str = ""
    ori_sender: str = ""
    gas_lamports: int = 5000
    real_token_reserves_ui: Optional[float] = None
    is_outer_pool_hint: bool = False
    precomputed_price_sol_per_m: Optional[float] = None
    precomputed_vwap_sol_per_m: Optional[float] = None
    precomputed_curve_pct: Optional[float] = None
    precomputed_is_valid_swap: Optional[bool] = None
    # ---- Live on-chain enrichment (TradeEvent / CreateEvent; zero in offline replay) ----
    virtual_sol_reserves_lamports: int = 0
    virtual_token_reserves_raw: int = 0
    fee_bps_total: int = 0
    buyback_bps: int = 0
    creator: str = ""
    quote_mint: str = ""
    quote_amount_raw: int = 0
    virtual_quote_reserves_raw: int = 0
    real_quote_reserves_raw: int = 0
    token_program: str = ""
    is_cashback: bool = False
    is_mayhem: bool = False
    ix_name: str = ""
    source: str = ""
    token_name: str = ""
    token_symbol: str = ""


@dataclass(frozen=True, slots=True)
class SyndicateMatch:
    wallet: str
    syndicate_id: str
    role: str
    tag: str


@dataclass(frozen=True, slots=True)
class GateVerdict:
    passed: bool
    blocked_by: LethalGateCode = LethalGateCode.NONE
    detail: str = ""
    mm_syndicate_badge: Optional[str] = None


@dataclass(slots=True)
class SignalCard:
    """Actionable signal emitted by S1 / S2 / S3 after clearing all 6 Global Lethal Gates."""

    signal_id: str
    mint: str
    structure: str  # "S1" | "S2" | "S3" | "GRAD_WATCH"
    branch: str     # "S1_A_LOCKED_BUNDLE" | "S1_B_CLEAN_WASHOUT" | "S2_VELOCITY_SURGE" | "S2_B_VWAP_CONSOLIDATION" | "S3_FAST_SPRINT" | "GRAD_94_*"
    slot: int
    block_time: int
    elapsed_sec: int
    dev_wallet: str
    has_genesis_mint: bool
    curve_pct: float
    peak_curve_pct: float
    signal_price_sol_per_m: float
    live_vwap_sol_per_m: float
    u10s_buyers: int
    net10s_sol: float
    buyer_dispersion: float
    organic_buyers_count: int
    s01_supply_pct: float
    s01_offload_ratio: float
    s01_unexited_pct: float
    live_purity_score: float
    cabal_hold_pct: float
    early_float_turnover: float
    max_buy_slippage_pct: float
    mm_syndicate_badge: Optional[str]
    target_channels: Tuple[str, ...]
    swap_idx: int = 0
    token_name: str = ""
    token_symbol: str = ""

    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d["target_channels"] = list(self.target_channels)
        return d


@dataclass(slots=True)
class ExitInstruction:
    """Atomic sell instruction emitted by ExitStateMachine."""

    mint: str
    reason: PositionLifecycleState
    sell_fraction: float  # 1.0 = 100%, 0.60 = 60% inner lock
    trigger_slot: int
    trigger_ts: int
    trigger_price_sol_per_m: float
    urgent_zero_ms: bool = False
    priority_fee_lamports: int = 50_000
    max_slippage_pct: float = 0.15
    attempt: int = 1
    note: str = ""

    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d["reason"] = self.reason.value
        return d


@dataclass(slots=True)
class PositionRecord:
    """Lifecycle record for an active or closed Auto-Bot / Shadow position."""

    mint: str
    structure: str
    branch: str
    state: PositionLifecycleState
    signal_slot: int
    signal_ts: int
    signal_price_sol_per_m: float
    order_sol: float
    max_buy_slippage_pct: float
    tp_pct: float
    trail_activate_pct: float
    trail_drawdown_pct: float
    sl_pct: float
    max_hold_sec: int

    fill_slot: int = 0
    fill_ts: int = 0
    fill_price_sol_per_m: float = 0.0
    peak_price_sol_per_m: float = 0.0
    remaining_fraction: float = 1.0
    inner_partial_exit_price: float = 0.0
    inner_tp1_done: bool = False
    realized_weighted_ret: float = 0.0
    outer_open_price: float = 0.0
    outer_peak_price: float = 0.0

    pending_exit: Optional[ExitInstruction] = None
    exit_slot: int = 0
    exit_ts: int = 0
    exit_price_sol_per_m: float = 0.0
    exit_reason: str = ""
    realized_pnl_pct: float = 0.0
    realized_net_sol: float = 0.0

    # ---- Live execution accounting (exact on-chain lamports / raw token units) ----
    mode: str = "shadow"
    token_program: str = ""
    held_token_raw: int = 0
    cost_lamports: int = 0
    proceeds_lamports: int = 0
    buy_sig: str = ""
    exit_sigs: List[str] = field(default_factory=list)
    last_error: str = ""
    token_name: str = ""
    token_symbol: str = ""
    anchor_cohort_init: Dict[str, float] = field(default_factory=dict)
    anchor_offload_ratio: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d["state"] = self.state.value
        if self.pending_exit is not None:
            d["pending_exit"] = self.pending_exit.to_dict()
        return d

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "PositionRecord":
        data = dict(d)
        data["state"] = PositionLifecycleState(data["state"])
        pe = data.get("pending_exit")
        if pe:
            pe = dict(pe)
            pe["reason"] = PositionLifecycleState(pe["reason"])
            data["pending_exit"] = ExitInstruction(**pe)
        else:
            data["pending_exit"] = None
        known = set(cls.__dataclass_fields__.keys())
        return cls(**{k: v for k, v in data.items() if k in known})


@dataclass(slots=True)
class CompletedPoolSummary:
    """Archived summary emitted when an inner pool graduates or stays dormant >= 15m."""

    mint: str
    dev_wallet: str
    has_genesis_mint: bool
    is_graduated: bool
    genesis_slot: int
    genesis_ts: int
    end_ts: int
    all_traders: Set[str] = field(default_factory=set)
    bundler_bridge_candidates: Set[str] = field(default_factory=set)
    spl_bridge_candidates: Set[str] = field(default_factory=set)
    insider_net_sol: float = 0.0
    has_spl_dispersion: bool = False
    # Exact (slot, trade_type, gas_lamports) -> set of non-MEV, non-default-gas wallets
    sync_gas_buckets: Dict[Tuple[int, int, int], Set[str]] = field(default_factory=dict)
    wallet_buy_tokens: Dict[str, float] = field(default_factory=dict)
    wallet_sell_tokens: Dict[str, float] = field(default_factory=dict)
