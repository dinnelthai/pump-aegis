"""Core domain events, signal payloads, exit state machine enums, and pool settlement models."""

from __future__ import annotations

from dataclasses import field, make_dataclass
from enum import Enum, IntEnum
from typing import Any, Dict, List, Optional, Set, Tuple

from pump_aegis._accel_loader import accel as _accel

EventKind = IntEnum("EventKind", {"BUY": 1, "SELL": 2, "TRANSFER_OR_MIGRATION": 3, "MINT": 8, "CURVE_ACCOUNT_SYNC": 9})
_accel.bind_enums(EventKind)
ChainEvent = _accel.ChainEvent


class LethalGateCode(str, Enum):
    NONE, L1_FACTORY_DEV, L1B_BURNER_BRIDGE, L2_STEALTH_SPL, L3_RUGGER_CABAL, L4_MID_BLEED, L5_FAKE_WASH = "PASS", "L1_FACTORY_DEV", "L1B_BURNER_BRIDGE", "L2_STEALTH_SPL", "L3_RUGGER_CABAL", "L4_MID_BLEED", "L5_FAKE_WASH"


class PositionLifecycleState(str, Enum):
    IDLE, PENDING_BUY, HOLDING_INNER, BIFURCATION_94, HOLDING_OUTER_MOONBAG = "IDLE", "PENDING_BUY", "HOLDING_INNER", "BIFURCATION_94", "HOLDING_OUTER_MOONBAG"
    EXIT_ALL_EMERGENCY, EXIT_ALL_DANGER_94, EXIT_ALL_TP, EXIT_ALL_TRAIL, EXIT_ALL_SL, EXIT_ALL_TIMESTOP, CLOSED = "EXIT_ALL_EMERGENCY", "EXIT_ALL_DANGER_94", "EXIT_ALL_TP", "EXIT_ALL_TRAIL", "EXIT_ALL_SL", "EXIT_ALL_TIMESTOP", "CLOSED"


SyndicateMatch = make_dataclass("SyndicateMatch", (("wallet", str), ("syndicate_id", str), ("role", str), ("tag", str)), frozen=True, slots=True)
GateVerdict = make_dataclass("GateVerdict", (("passed", bool), ("blocked_by", LethalGateCode, LethalGateCode.NONE), ("detail", str, ""), ("mm_syndicate_badge", Optional[str], None)), frozen=True, slots=True)

_SIG_SPEC = (("signal_id", str), ("mint", str), ("structure", str), ("branch", str), ("slot", int), ("block_time", int), ("elapsed_sec", int), ("dev_wallet", str), ("has_genesis_mint", bool), ("curve_pct", float), ("peak_curve_pct", float), ("signal_price_sol_per_m", float), ("live_vwap_sol_per_m", float), ("u10s_buyers", int), ("net10s_sol", float), ("buyer_dispersion", float), ("organic_buyers_count", int), ("s01_supply_pct", float), ("s01_offload_ratio", float), ("s01_unexited_pct", float), ("live_purity_score", float), ("cabal_hold_pct", float), ("early_float_turnover", float), ("max_buy_slippage_pct", float), ("mm_syndicate_badge", Optional[str]), ("target_channels", Tuple[str, ...]), ("swap_idx", int, 0), ("token_name", str, ""), ("token_symbol", str, ""))
_SIG_KEYS = tuple(x[0] for x in _SIG_SPEC if x[0] != "target_channels")
SignalCard = make_dataclass("SignalCard", _SIG_SPEC, slots=True, namespace={"to_dict": lambda self: {**{k: getattr(self, k) for k in _SIG_KEYS}, "target_channels": list(self.target_channels)}})

_EX_SPEC = (("mint", str), ("reason", PositionLifecycleState), ("sell_fraction", float), ("trigger_slot", int), ("trigger_ts", int), ("trigger_price_sol_per_m", float), ("urgent_zero_ms", bool, False), ("priority_fee_lamports", int, 50_000), ("max_slippage_pct", float, 0.15), ("attempt", int, 1), ("note", str, ""))
_EX_KEYS = tuple(x[0] for x in _EX_SPEC if x[0] != "reason")
ExitInstruction = make_dataclass("ExitInstruction", _EX_SPEC, slots=True, namespace={"to_dict": lambda self: {**{k: getattr(self, k) for k in _EX_KEYS}, "reason": self.reason.value}})

<<<<<<< HEAD
_POS_SPEC = (("mint", str), ("structure", str), ("branch", str), ("state", PositionLifecycleState), ("signal_slot", int), ("signal_ts", int), ("signal_price_sol_per_m", float), ("order_sol", float), ("max_buy_slippage_pct", float), ("tp_pct", float), ("trail_activate_pct", float), ("trail_drawdown_pct", float), ("sl_pct", float), ("max_hold_sec", int), ("fill_slot", int, 0), ("fill_ts", int, 0), ("fill_price_sol_per_m", float, 0.0), ("peak_price_sol_per_m", float, 0.0), ("remaining_fraction", float, 1.0), ("inner_partial_exit_price", float, 0.0), ("inner_tp1_done", bool, False), ("realized_weighted_ret", float, 0.0), ("outer_open_price", float, 0.0), ("outer_peak_price", float, 0.0), ("pending_exit", Optional[Any], None), ("exit_slot", int, 0), ("exit_ts", int, 0), ("exit_price_sol_per_m", float, 0.0), ("exit_reason", str, ""), ("realized_pnl_pct", float, 0.0), ("realized_net_sol", float, 0.0), ("mode", str, "shadow"), ("token_program", str, ""), ("held_token_raw", int, 0), ("cost_lamports", int, 0), ("proceeds_lamports", int, 0), ("buy_sig", str, ""), ("exit_sigs", List[str], field(default_factory=list)), ("last_error", str, ""), ("token_name", str, ""), ("token_symbol", str, ""), ("anchor_cohort_init", Dict[str, float], field(default_factory=dict)), ("anchor_offload_ratio", float, 0.0), ("exit_note", str, ""), ("entry_curve_pct", float, 0.0), ("exit_curve_pct", float, 0.0), ("entry_purity", float, 0.0), ("entry_s01_sold_tokens", float, 0.0), ("post_entry_insider_sell", bool, False))
=======
_POS_SPEC = (("mint", str), ("structure", str), ("branch", str), ("state", PositionLifecycleState), ("signal_slot", int), ("signal_ts", int), ("signal_price_sol_per_m", float), ("order_sol", float), ("max_buy_slippage_pct", float), ("tp_pct", float), ("trail_activate_pct", float), ("trail_drawdown_pct", float), ("sl_pct", float), ("max_hold_sec", int), ("fill_slot", int, 0), ("fill_ts", int, 0), ("fill_price_sol_per_m", float, 0.0), ("peak_price_sol_per_m", float, 0.0), ("remaining_fraction", float, 1.0), ("inner_partial_exit_price", float, 0.0), ("inner_tp1_done", bool, False), ("realized_weighted_ret", float, 0.0), ("outer_open_price", float, 0.0), ("outer_peak_price", float, 0.0), ("pending_exit", Optional[Any], None), ("exit_slot", int, 0), ("exit_ts", int, 0), ("exit_price_sol_per_m", float, 0.0), ("exit_reason", str, ""), ("realized_pnl_pct", float, 0.0), ("realized_net_sol", float, 0.0), ("mode", str, "shadow"), ("token_program", str, ""), ("held_token_raw", int, 0), ("cost_lamports", int, 0), ("proceeds_lamports", int, 0), ("buy_sig", str, ""), ("exit_sigs", List[str], field(default_factory=list)), ("last_error", str, ""), ("token_name", str, ""), ("token_symbol", str, ""), ("anchor_cohort_init", Dict[str, float], field(default_factory=dict)), ("anchor_offload_ratio", float, 0.0), ("exit_note", str, ""), ("entry_curve_pct", float, 0.0), ("exit_curve_pct", float, 0.0), ("entry_purity", float, 0.0), ("trough_price_sol_per_m", float, 0.0), ("fee_tip_sol", float, 0.0))
>>>>>>> 233a521d822082da970cdfe2ed1de79ec4bff4fa
_POS_PLAIN_KEYS = tuple(x[0] for x in _POS_SPEC if x[0] not in ("state", "pending_exit", "exit_sigs", "anchor_cohort_init"))


def _pos_to_dict(self: Any) -> Dict[str, Any]:
    return {**{k: getattr(self, k) for k in _POS_PLAIN_KEYS}, "state": self.state.value, "pending_exit": self.pending_exit.to_dict() if self.pending_exit is not None else None, "exit_sigs": list(self.exit_sigs), "anchor_cohort_init": dict(self.anchor_cohort_init)}


@classmethod  # type: ignore[misc]
def _pos_from_dict(cls: Any, d: Dict[str, Any]) -> Any:
    pe = d.get("pending_exit")
    data = {**d, "state": PositionLifecycleState(d["state"]), "pending_exit": ExitInstruction(**{**pe, "reason": PositionLifecycleState(pe["reason"])}) if pe else None}
    return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


PositionRecord = make_dataclass("PositionRecord", _POS_SPEC, slots=True, namespace={"to_dict": _pos_to_dict, "from_dict": _pos_from_dict})
CompletedPoolSummary = make_dataclass("CompletedPoolSummary", (("mint", str), ("dev_wallet", str), ("has_genesis_mint", bool), ("is_graduated", bool), ("genesis_slot", int), ("genesis_ts", int), ("end_ts", int), ("all_traders", Set[str], field(default_factory=set)), ("bundler_bridge_candidates", Set[str], field(default_factory=set)), ("spl_bridge_candidates", Set[str], field(default_factory=set)), ("insider_net_sol", float, 0.0), ("has_spl_dispersion", bool, False), ("sync_gas_buckets", Dict[Tuple[int, int, int], Set[str]], field(default_factory=dict)), ("wallet_buy_tokens", Dict[str, float], field(default_factory=dict)), ("wallet_sell_tokens", Dict[str, float], field(default_factory=dict)), ("genesis_cobuy_wallets", Set[str], field(default_factory=set))), slots=True)
