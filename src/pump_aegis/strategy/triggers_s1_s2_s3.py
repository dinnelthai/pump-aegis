"""Chapter 5.3 Event-Driven Special Structures (S1 / S2 / S3) & Single-Mint Dedup Arbiter."""

from __future__ import annotations

from collections import OrderedDict
import re
from typing import List, Tuple

from pump_aegis.config import StrategyConfig
from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker
from pump_aegis.models import ChainEvent, EventKind, SignalCard
from pump_aegis.state.token_live_state import TokenLiveState
from pump_aegis.strategy.lethal_gates import GateTelemetry, evaluate_lethal_gates


_NORM_SYM_RE = re.compile(r"[^A-Z0-9\u4e00-\u9fff]+")


class SpecialStructureEvaluator:
    """Evaluates S1, S2, and S3 on active BUY impulses and enforces single-entry-per-mint arbitration."""

    def __init__(
        self,
        cfg: StrategyConfig,
        circuit_breaker: StreamCircuitBreaker | None = None,
        telemetry: GateTelemetry | None = None,
        max_tracked_mints: int = 30_000,
    ) -> None:
        self.cfg = cfg
        self.circuit_breaker = circuit_breaker
        self.telemetry = telemetry or GateTelemetry()
        self.max_tracked_mints = max(1_000, int(max_tracked_mints))
        self._bot_entered_mints: "OrderedDict[str, None]" = OrderedDict()
        self._recent_bot_symbols: "OrderedDict[str, Tuple[str, int]]" = OrderedDict()
        self._signal_seq: int = 0

    def has_bot_entered(self, mint: str) -> bool:
        return mint in self._bot_entered_mints

    def mark_bot_entered(self, state: TokenLiveState) -> bool:
        """Atomically claim lifetime Auto-Bot entry quota for `state.mint` (Acceptance Redline #4)."""
        if state.mint in self._bot_entered_mints or state.entry_count >= self.cfg.runtime.max_entries_per_mint:
            return False
        self._bot_entered_mints[state.mint] = None
        self._bot_entered_mints.move_to_end(state.mint)
        while len(self._bot_entered_mints) > self.max_tracked_mints:
            self._bot_entered_mints.popitem(last=False)
        state.entry_count += 1
        state.entry_triggered = True
        return True

    def evaluate_on_buy_swap(
        self,
        state: TokenLiveState,
        ev: ChainEvent,
        now_mono_ms: float | None = None,
    ) -> List[SignalCard]:
        """Return newly triggered SignalCards (`S1`, `S2`, `S3`) at the current active BUY swap."""
        if ev.kind != EventKind.BUY or state.is_outer_pool:
            return []

        # Acceptance Redline #3: Halt ALL new entry signals when stream lag > 1,500ms!
        if self.circuit_breaker is not None and not self.circuit_breaker.can_open_new_positions(now_mono_ms):
            return []

        emitted: List[SignalCard] = []
        cp = state.curve_pct
        price = state.last_price_sol_per_m
        vwap = state.live_vwap_sol_per_m
        elapsed = state.elapsed_sec(ev.block_time)
        swap_idx = max(0, state.valid_swap_count - 1)

        # ------------------------------------------------------------------
        # Structure S1: Heavy Locked Bundle Ride (Branch A) & Clean Washout V-Reversal (Branch B)
        # ------------------------------------------------------------------
        s1 = self.cfg.s1
        if (
            s1.enabled
            and "S1" not in state.triggered_structures
            and state.valid_swap_count >= s1.min_valid_swaps
            and s1.curve_pct_min <= cp <= s1.curve_pct_max
            and (not s1.require_above_vwap or price >= vwap)
        ):
            telem_s1 = None if state.triggered_structures else self.telemetry
            verdict_s1 = evaluate_lethal_gates(state, self.cfg, s1.min_buyer_dispersion, telem_s1)
            if verdict_s1.passed:
                pulse_ok = (
                    (state.u10s_buyers >= s1.min_u10s_buyers)
                    and (state.net10s_sol >= s1.min_net10s_sol)
                    and (state.buy_sell_ratio_10s >= s1.min_buy_sell_ratio_10s)
                )
                branch_a = (
                    pulse_ok
                    and state.has_genesis_mint
                    and (s1.branch_a_wait_sec_min <= elapsed <= s1.branch_a_wait_sec_max)
                    and len(state.s01_holdings) >= s1.branch_a_min_s01_wallets
                    and (s1.branch_a_supply_pct_min <= state.s01_supply_pct <= s1.branch_a_supply_pct_max)
                    and (cp < s1.branch_a_high_curve_pct or state.s01_supply_pct <= s1.branch_a_high_curve_max_supply_pct)
                    and state.s01_offload_ratio <= s1.branch_a_max_offload_ratio
                )
                branch_b = (
                    pulse_ok
                    and state.s01_offload_ratio >= s1.branch_b_min_offload_ratio
                    and state.s01_unexited_pct <= s1.branch_b_max_unexited_pct
                    and state.consec_inflow_slots >= s1.branch_b_min_consec_inflow_slots
                )
                if branch_a or branch_b:
                    state.triggered_structures.add("S1")
                    emitted.append(
                        self._build_card(
                            state=state,
                            ev=ev,
                            structure="S1",
                            branch="S1_A_LOCKED_BUNDLE" if branch_a else "S1_B_CLEAN_WASHOUT",
                            mm_badge=verdict_s1.mm_syndicate_badge,
                            swap_idx=swap_idx,
                        )
                    )

        # ------------------------------------------------------------------
        # Structure S2: All-Curve (20%-88%) Velocity Surge (S2-A) & Above-VWAP Consolidation (S2-B)
        # ------------------------------------------------------------------
        s2 = self.cfg.s2
        if (
            s2.enabled
            and "S2" not in state.triggered_structures
            and state.valid_swap_count >= s2.min_valid_swaps
            and s2.curve_pct_min <= cp <= s2.curve_pct_max
            and not (state.has_genesis_mint and elapsed > s2.zombie_max_elapsed_sec and cp < s2.zombie_min_curve_pct)
            and (not s2.require_above_vwap or price >= vwap)
        ):
            telem_s2 = None if state.triggered_structures else self.telemetry
            verdict_s2 = evaluate_lethal_gates(state, self.cfg, s2.min_buyer_dispersion, telem_s2)
            if (
                verdict_s2.passed
                and state.s01_unexited_pct <= s2.max_s01_unexited_pct
                and (cp < s2.high_curve_pct or state.s01_unexited_pct <= s2.high_curve_max_s01_unexited_pct)
                and len(state.organic_buyers_seen) >= s2.min_organic_buyers
            ):
                req_net10_s2a = s2.low_curve_min_net10s_sol if cp < s2.low_curve_pct else s2.min_net10s_sol
                branch_s2a = (
                    state.u10s_buyers >= s2.min_u10s_buyers
                    and state.net10s_sol >= req_net10_s2a
                    and state.buy_sell_ratio_10s >= s2.min_buy_sell_ratio_10s
                    and cp >= state.peak_curve_pct * s2.near_peak_curve_ratio
                )
                sec_since_peak = state.sec_since_peak(ev.block_time)
                branch_s2b = (
                    s2.branch_b_enabled
                    and vwap > 0.0
                    and price >= vwap * s2.branch_b_min_vwap_ratio
                    and state.peak_ts > 0
                    and (s2.branch_b_min_sec_since_peak <= sec_since_peak <= s2.branch_b_max_sec_since_peak)
                    and (not s2.branch_b_require_zero_insider_sell or not state.s01_first_sell_fired)
                    and state.u10s_buyers >= s2.branch_b_min_u10s_buyers
                    and state.net10s_sol >= s2.branch_b_min_net10s_sol
                )
                if branch_s2a or branch_s2b:
                    state.triggered_structures.add("S2")
                    emitted.append(
                        self._build_card(
                            state=state,
                            ev=ev,
                            structure="S2",
                            branch="S2_VELOCITY_SURGE" if branch_s2a else "S2_B_VWAP_CONSOLIDATION",
                            mm_badge=verdict_s2.mm_syndicate_badge,
                            swap_idx=swap_idx,
                        )
                    )

        # ------------------------------------------------------------------
        # Structure S3: <=120s Pure Fast Graduation Sprint (76%-90%, low insider bag & high purity)
        # ------------------------------------------------------------------
        s3 = self.cfg.s3
        if (
            s3.enabled
            and "S3" not in state.triggered_structures
            and state.valid_swap_count >= s3.min_valid_swaps
            and s3.curve_pct_min <= cp <= s3.curve_pct_max
            and not (state.has_genesis_mint and elapsed > s3.max_elapsed_sec)
            and (not s3.require_above_vwap or price >= vwap)
        ):
            telem_s3 = None if state.triggered_structures else self.telemetry
            verdict_s3 = evaluate_lethal_gates(state, self.cfg, s3.min_buyer_dispersion, telem_s3)
            if verdict_s3.passed:
                if (
                    state.s01_unexited_pct <= s3.max_s01_unexited_pct
                    and state.live_purity_score >= s3.min_live_purity_score
                    and state.u10s_buyers >= s3.min_u10s_buyers
                    and state.net10s_sol >= s3.min_net10s_sol
                    and cp >= state.peak_curve_pct * s3.near_peak_curve_ratio
                ):
                    state.triggered_structures.add("S3")
                    emitted.append(
                        self._build_card(
                            state=state,
                            ev=ev,
                            structure="S3",
                            branch="S3_FAST_SPRINT",
                            mm_badge=verdict_s3.mm_syndicate_badge,
                            swap_idx=swap_idx,
                        )
                    )

        # ------------------------------------------------------------------
        # Human-Only 92%-96% Graduation Bifurcation Watch Card (Non-Buy Advisory)
        # ------------------------------------------------------------------
        rt = self.cfg.runtime
        if (
            rt.grad_watch_enabled
            and "GRAD_WATCH" not in state.triggered_structures
            and state.valid_swap_count >= s3.min_valid_swaps
            and rt.grad_watch_curve_min <= cp <= rt.grad_watch_curve_max
        ):
            prior_signalled = bool(state.triggered_structures.intersection(("S1", "S2", "S3")))
            grad_watch_eligible = prior_signalled or (
                state.dev_prior_launches <= self.cfg.gates.l1_max_prior_launches
                and not state.seen_burner_empire_bridge
                and not state.seen_serial_rugger
                and len(state.organic_buyers_seen) >= self.cfg.s2.min_organic_buyers
            )
            if grad_watch_eligible:
                ex_cfg = self.cfg.exit
                has_spl_risk = (state.spl_transfer_count > 0) or state.zero_buy_dump_seen
                is_danger = (
                    state.cabal_hold_pct > ex_cfg.danger_max_cabal_hold_pct
                    or state.s01_unexited_pct > ex_cfg.danger_max_cabal_hold_pct
                    or state.live_purity_score < ex_cfg.danger_min_purity_score
                    or has_spl_risk
                    or state.seen_burner_empire_bridge
                    or state.seen_serial_rugger
                )
                turnover = state.early_float_turnover
                purity = state.live_purity_score
                is_healthy = (
                    not is_danger
                    and state.dev_prior_launches <= self.cfg.gates.l1_max_prior_launches
                    and (
                        (turnover >= ex_cfg.healthy_RuleA_min_turnover and purity >= ex_cfg.healthy_RuleA_min_purity)
                        or (turnover >= ex_cfg.healthy_RuleB_min_turnover and purity >= ex_cfg.healthy_RuleB_min_purity)
                    )
                )
                grad_branch = (
                    "GRAD_94_DANGER_EXIT_100"
                    if is_danger
                    else ("GRAD_94_HEALTHY_60_40" if is_healthy else "GRAD_94_NEUTRAL_LOCK_100")
                )
                mm_watch_badge = (
                    f"🌟 强庄做市桥接组在场 ({state.seen_mm_whitelist_syndicate.syndicate_id})"
                    if state.seen_mm_whitelist_syndicate is not None
                    else None
                )
                state.triggered_structures.add("GRAD_WATCH")
                emitted.append(
                    self._build_card(
                        state=state,
                        ev=ev,
                        structure="GRAD_WATCH",
                        branch=grad_branch,
                        mm_badge=mm_watch_badge,
                        swap_idx=swap_idx,
                    )
                )

        return emitted

    def _is_copycat_bot_blocked(self, state: TokenLiveState, block_time: int) -> bool:
        cd = self.cfg.runtime.copycat_cooldown_sec
        if cd <= 0 or not state.token_symbol:
            return False
        norm = _NORM_SYM_RE.sub("", state.token_symbol.upper())
        if len(norm) < 2:
            return False
        prev = self._recent_bot_symbols.get(norm)
        if prev is not None:
            prev_mint, prev_ts = prev
            if prev_mint != state.mint and 0 <= (block_time - prev_ts) <= cd:
                if not (state.u10s_buyers >= 35 and state.s01_unexited_pct <= 5.0):
                    return True
        self._recent_bot_symbols[norm] = (state.mint, block_time)
        self._recent_bot_symbols.move_to_end(norm)
        while len(self._recent_bot_symbols) > 2_000:
            self._recent_bot_symbols.popitem(last=False)
        return False

    def _resolve_channels(
        self,
        structure: str,
        branch: str,
        mint: str,
        state: TokenLiveState | None = None,
        block_time: int = 0,
    ) -> Tuple[str, ...]:
        if structure == "GRAD_WATCH":
            return ("HUMAN",) if self.cfg.runtime.grad_watch_enabled else ()
        channels: List[str] = []
        if structure in self.cfg.runtime.bot_enabled_structures and not self.has_bot_entered(mint):
            if state is None or not self._is_copycat_bot_blocked(state, block_time):
                channels.append("BOT")
        if structure in self.cfg.runtime.human_enabled_structures:
            if structure == "S1" and self.cfg.runtime.human_s1_branches and branch not in self.cfg.runtime.human_s1_branches:
                pass
            else:
                channels.append("HUMAN")
        return tuple(channels)

    def _build_card(
        self,
        state: TokenLiveState,
        ev: ChainEvent,
        structure: str,
        branch: str,
        mm_badge: str | None,
        swap_idx: int,
    ) -> SignalCard:
        self._signal_seq += 1
        prof = self.cfg.exit.profiles.get(structure)
        max_slip = prof.max_buy_slippage_pct if prof is not None else 0.0
        channels = self._resolve_channels(structure, branch, state.mint, state=state, block_time=ev.block_time)
        return SignalCard(
            signal_id=f"SIG_{self._signal_seq:06d}_{structure}",
            mint=state.mint,
            structure=structure,
            branch=branch,
            slot=ev.slot,
            block_time=ev.block_time,
            elapsed_sec=state.elapsed_sec(ev.block_time),
            dev_wallet=state.dev_wallet,
            has_genesis_mint=state.has_genesis_mint,
            curve_pct=round(state.curve_pct, 2),
            peak_curve_pct=round(state.peak_curve_pct, 2),
            signal_price_sol_per_m=state.last_price_sol_per_m,
            live_vwap_sol_per_m=state.live_vwap_sol_per_m,
            u10s_buyers=state.u10s_buyers,
            net10s_sol=round(state.net10s_sol, 3),
            buyer_dispersion=round(state.buyer_dispersion, 4),
            organic_buyers_count=len(state.organic_buyers_seen),
            s01_supply_pct=round(state.s01_supply_pct, 2),
            s01_offload_ratio=round(state.s01_offload_ratio, 4),
            s01_unexited_pct=round(state.s01_unexited_pct, 2),
            live_purity_score=round(state.live_purity_score, 2),
            cabal_hold_pct=round(state.cabal_hold_pct, 2),
            early_float_turnover=round(state.early_float_turnover, 4),
            max_buy_slippage_pct=max_slip,
            mm_syndicate_badge=mm_badge,
            target_channels=channels,
            swap_idx=swap_idx,
            token_name=state.token_name,
            token_symbol=state.token_symbol,
        )
