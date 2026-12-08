"""Chapter 5.2 Global 6-Gate Lethal Filter + Market-Maker Syndicate Whitelist Tagging."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Set

from pump_aegis.config import StrategyConfig
from pump_aegis.models import GateVerdict, LethalGateCode
from pump_aegis.state.token_live_state import TokenLiveState


@dataclass
class GateTelemetry:
    evaluated_mints: Set[str] = field(default_factory=set)
    blocked_by_gate: Dict[LethalGateCode, Set[str]] = field(default_factory=lambda: {c: set() for c in LethalGateCode if c != LethalGateCode.NONE})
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
        b = self.blocked_by_gate
        return {"evaluated_tokens": len(self.evaluated_mints), "blocked_L1_factory_dev": len(b[LethalGateCode.L1_FACTORY_DEV]), "blocked_L1b_burner_bridge": len(b[LethalGateCode.L1B_BURNER_BRIDGE]), "unmasked_fresh_burner_devs_prior0": len(self.unmasked_fresh_burner_devs), "blocked_L2_stealth_spl": len(b[LethalGateCode.L2_STEALTH_SPL]), "blocked_L3_rugger_cabal": len(b[LethalGateCode.L3_RUGGER_CABAL]), "blocked_L4_mid_bleed": len(b[LethalGateCode.L4_MID_BLEED]), "blocked_L5_fake_wash": len(b[LethalGateCode.L5_FAKE_WASH]), "mm_whitelist_seen": len(self.mm_whitelist_mints)}


def evaluate_lethal_gates(state: TokenLiveState, cfg: StrategyConfig, min_buyer_dispersion: float, telemetry: GateTelemetry | None = None) -> GateVerdict:
    syn_mm = state.seen_mm_whitelist_syndicate
    mm_badge = f"🌟 强庄做市桥接组在场 ({syn_mm.syndicate_id})" if syn_mm is not None else None
    code, detail = LethalGateCode.NONE, ""
    if state.dev_prior_launches > cfg.gates.l1_max_prior_launches:
        code, detail = LethalGateCode.L1_FACTORY_DEV, f"dev_prior_launches={state.dev_prior_launches}"
    elif state.seen_burner_empire_bridge:
        code, detail = LethalGateCode.L1B_BURNER_BRIDGE, f"blacklist_syndicate={state.seen_burner_match.syndicate_id if state.seen_burner_match else 'UNKNOWN_SYN'}"
    elif state.spl_transfer_count > 0 or state.zero_buy_dump_seen:
        code, detail = LethalGateCode.L2_STEALTH_SPL, f"spl_transfers={state.spl_transfer_count}, zero_buy_dump={state.zero_buy_dump_seen}"
    elif state.seen_serial_rugger:
        code, detail = LethalGateCode.L3_RUGGER_CABAL, "early_serial_rugger_cabal_detected"
    elif state.s01_mid_bleed:
        code, detail = LethalGateCode.L4_MID_BLEED, f"s01_supply={state.s01_supply_pct:.1f}%, offload={state.s01_offload_ratio:.2f}"
    elif state.buyer_dispersion < min_buyer_dispersion:
        code, detail = LethalGateCode.L5_FAKE_WASH, f"dispersion={state.buyer_dispersion:.3f} < {min_buyer_dispersion:.2f}"
    verdict = GateVerdict(passed=(code == LethalGateCode.NONE), blocked_by=code, detail=detail, mm_syndicate_badge=mm_badge)
    if telemetry is not None:
        telemetry.record(state, verdict)
    return verdict
