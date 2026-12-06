"""Chapter 5.2 Global 6-Gate Lethal Filter + Market-Maker Syndicate Whitelist Tagging."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Set

from pump_aegis.config import StrategyConfig
from pump_aegis.models import GateVerdict, LethalGateCode
from pump_aegis.state.token_live_state import TokenLiveState


@dataclass
class GateTelemetry:
    """Tracks unique-token interception counts across all 6 Global Lethal Gates."""

    evaluated_mints: Set[str] = field(default_factory=set)
    blocked_by_gate: Dict[LethalGateCode, Set[str]] = field(
        default_factory=lambda: {code: set() for code in LethalGateCode if code != LethalGateCode.NONE}
    )
    unmasked_fresh_burner_devs: Set[str] = field(default_factory=set)
    mm_whitelist_mints: Set[str] = field(default_factory=set)

    def record(self, state: TokenLiveState, verdict: GateVerdict) -> None:
        self.evaluated_mints.add(state.mint)
        if verdict.mm_syndicate_badge:
            self.mm_whitelist_mints.add(state.mint)
        if not verdict.passed and verdict.blocked_by != LethalGateCode.NONE:
            self.blocked_by_gate[verdict.blocked_by].add(state.mint)
            if verdict.blocked_by == LethalGateCode.L1B_BURNER_BRIDGE and state.dev_prior_launches == 0:
                self.unmasked_fresh_burner_devs.add(state.mint)

    def snapshot(self) -> Dict[str, int]:
        return {
            "evaluated_tokens": len(self.evaluated_mints),
            "blocked_L1_factory_dev": len(self.blocked_by_gate[LethalGateCode.L1_FACTORY_DEV]),
            "blocked_L1b_burner_bridge": len(self.blocked_by_gate[LethalGateCode.L1B_BURNER_BRIDGE]),
            "unmasked_fresh_burner_devs_prior0": len(self.unmasked_fresh_burner_devs),
            "blocked_L2_stealth_spl": len(self.blocked_by_gate[LethalGateCode.L2_STEALTH_SPL]),
            "blocked_L3_rugger_cabal": len(self.blocked_by_gate[LethalGateCode.L3_RUGGER_CABAL]),
            "blocked_L4_mid_bleed": len(self.blocked_by_gate[LethalGateCode.L4_MID_BLEED]),
            "blocked_L5_fake_wash": len(self.blocked_by_gate[LethalGateCode.L5_FAKE_WASH]),
            "mm_whitelist_seen": len(self.mm_whitelist_mints),
        }


def evaluate_lethal_gates(
    state: TokenLiveState,
    cfg: StrategyConfig,
    min_buyer_dispersion: float,
    telemetry: GateTelemetry | None = None,
) -> GateVerdict:
    """Evaluate all 6 Global Lethal Gates in strict causal order at the current swap tick."""
    mm_badge = None
    if state.seen_mm_whitelist_syndicate is not None:
        syn = state.seen_mm_whitelist_syndicate
        mm_badge = f"🌟 强庄做市桥接组在场 ({syn.syndicate_id})"

    # Gate L1: Serial Factory Dev (0.00% OOS graduation rate)
    if state.dev_prior_launches > cfg.gates.l1_max_prior_launches:
        v = GateVerdict(
            passed=False,
            blocked_by=LethalGateCode.L1_FACTORY_DEV,
            detail=f"dev_prior_launches={state.dev_prior_launches}",
            mm_syndicate_badge=mm_badge,
        )
        if telemetry is not None:
            telemetry.record(state, v)
        return v

    # Gate L1b: Burner Rug Empire Bridge Unmasking (Slot 0..2 / SPL bridge O(1) lookup)
    if state.seen_burner_empire_bridge:
        syn_id = state.seen_burner_match.syndicate_id if state.seen_burner_match else "UNKNOWN_SYN"
        v = GateVerdict(
            passed=False,
            blocked_by=LethalGateCode.L1B_BURNER_BRIDGE,
            detail=f"blacklist_syndicate={syn_id}",
            mm_syndicate_badge=mm_badge,
        )
        if telemetry is not None:
            telemetry.record(state, v)
        return v

    # Gate L2: Stealth SPL Transfer Dispersion or Zero-Buy White-Wallet Dump
    if state.spl_transfer_count > 0 or state.zero_buy_dump_seen:
        v = GateVerdict(
            passed=False,
            blocked_by=LethalGateCode.L2_STEALTH_SPL,
            detail=f"spl_transfers={state.spl_transfer_count}, zero_buy_dump={state.zero_buy_dump_seen}",
            mm_syndicate_badge=mm_badge,
        )
        if telemetry is not None:
            telemetry.record(state, v)
        return v

    # Gate L3: Master 1 Synchronous Non-Default Gas SERIAL_RUGGER Cabal
    if state.seen_serial_rugger:
        v = GateVerdict(
            passed=False,
            blocked_by=LethalGateCode.L3_RUGGER_CABAL,
            detail="early_serial_rugger_cabal_detected",
            mm_syndicate_badge=mm_badge,
        )
        if telemetry is not None:
            telemetry.record(state, v)
        return v

    # Gate L4: Two-Sided Bundle Gate (Cut 5%..70% Mid-Distribution TWAP Bleed)
    if state.s01_mid_bleed:
        v = GateVerdict(
            passed=False,
            blocked_by=LethalGateCode.L4_MID_BLEED,
            detail=f"s01_supply={state.s01_supply_pct:.1f}%, offload={state.s01_offload_ratio:.2f}",
            mm_syndicate_badge=mm_badge,
        )
        if telemetry is not None:
            telemetry.record(state, v)
        return v

    # Gate L5: Low Buyer Dispersion BumpBot Wash Pool
    if state.buyer_dispersion < min_buyer_dispersion:
        v = GateVerdict(
            passed=False,
            blocked_by=LethalGateCode.L5_FAKE_WASH,
            detail=f"dispersion={state.buyer_dispersion:.3f} < {min_buyer_dispersion:.2f}",
            mm_syndicate_badge=mm_badge,
        )
        if telemetry is not None:
            telemetry.record(state, v)
        return v

    v = GateVerdict(passed=True, blocked_by=LethalGateCode.NONE, mm_syndicate_badge=mm_badge)
    if telemetry is not None:
        telemetry.record(state, v)
    return v
