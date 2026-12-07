"""Chapter 6 Four-Tier Adaptive Exit State Machine & Anti-Stuck Retry Escalator."""

from __future__ import annotations

from typing import Optional

from pump_aegis.config import StrategyConfig
from pump_aegis.models import (
    ExitInstruction,
    PositionLifecycleState,
    PositionRecord,
    SignalCard,
)
from pump_aegis.state.token_live_state import TickUpdateResult, TokenLiveState


class ExitStateMachine:
    """Manages active position lifecycles from PENDING_BUY to CLOSED with 0ms insider front-run."""

    def __init__(self, cfg: StrategyConfig) -> None:
        self.cfg = cfg

    def create_pending_position(self, card: SignalCard, order_sol: float) -> PositionRecord:
        prof = self.cfg.exit.profiles[card.structure]
        return PositionRecord(
            mint=card.mint,
            structure=card.structure,
            branch=card.branch,
            state=PositionLifecycleState.PENDING_BUY,
            signal_slot=card.slot,
            signal_ts=card.block_time,
            signal_price_sol_per_m=card.signal_price_sol_per_m,
            order_sol=order_sol,
            max_buy_slippage_pct=prof.max_buy_slippage_pct,
            tp_pct=prof.tp_pct,
            trail_activate_pct=prof.trail_activate_pct,
            trail_drawdown_pct=prof.trail_drawdown_pct,
            sl_pct=prof.sl_pct,
            max_hold_sec=prof.max_hold_sec,
            token_name=card.token_name,
            token_symbol=card.token_symbol,
        )

    def check_pending_buy(
        self,
        pos: PositionRecord,
        current_slot: int,
        candidate_fill_price: Optional[float] = None,
    ) -> bool:
        """Return True if PENDING_BUY remains valid; transitions to IDLE and returns False if expired or slipped."""
        if pos.state != PositionLifecycleState.PENDING_BUY:
            return False
        if (current_slot - pos.signal_slot) > self.cfg.exit.pending_buy_timeout_slots:
            pos.state = PositionLifecycleState.IDLE
            pos.exit_reason = "BUY_CANCELLED_TIMEOUT_2_SLOTS"
            return False
        if candidate_fill_price is not None:
            max_p = pos.signal_price_sol_per_m * (1.0 + pos.max_buy_slippage_pct)
            if candidate_fill_price > max_p:
                pos.state = PositionLifecycleState.IDLE
                pos.exit_reason = f"BUY_CANCELLED_SLIPPAGE_EXCEEDED ({candidate_fill_price:.5f} > {max_p:.5f})"
                return False
        return True

    def confirm_buy_fill(
        self,
        pos: PositionRecord,
        fill_slot: int,
        fill_ts: int,
        fill_price_sol_per_m: float,
    ) -> None:
        pos.state = PositionLifecycleState.HOLDING_INNER
        pos.fill_slot = fill_slot
        pos.fill_ts = fill_ts
        pos.fill_price_sol_per_m = fill_price_sol_per_m
        pos.peak_price_sol_per_m = fill_price_sol_per_m
        pos.remaining_fraction = 1.0

    def evaluate_tick(
        self,
        pos: PositionRecord,
        state: TokenLiveState,
        tick_res: TickUpdateResult,
        current_slot: int,
        current_ts: int,
    ) -> Optional[ExitInstruction]:
        """Evaluate 4-tier exit rules on every incoming swap/transfer event."""
        ex_cfg = self.cfg.exit

        # If an exit order is already in-flight, check anti-stuck escalation (Acceptance Redline #4!)
        if pos.pending_exit is not None:
            return self.escalate_if_stuck(pos, current_slot)

        # ------------------------------------------------------------------
        # Phase A: Inner-Pool Active Position (HOLDING_INNER)
        # ------------------------------------------------------------------
        if pos.state == PositionLifecycleState.HOLDING_INNER:
            price = state.last_price_sol_per_m
            if price > 0:
                pos.peak_price_sol_per_m = max(pos.peak_price_sol_per_m, price)

            # [Priority 1] 0ms Insider First-Sell (>=0.30 SOL) or Zero-Buy White-Wallet Dump!
            if ex_cfg.insider_emergency_exit_on_first_sell and (
                tick_res.insider_sell_just_fired or tick_res.zero_buy_dump_just_fired
            ):
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=price,
                    urgent=True,
                    note="0ms insider first-sell / zero-buy dump front-run",
                )

            if not tick_res.is_valid_inner_swap or price <= 0 or pos.fill_price_sol_per_m <= 0:
                return None

            # [Priority 2] 94% Curve Graduation Bifurcation (Danger 100% Exit vs Healthy 60/40 Split)
            if state.curve_pct >= ex_cfg.bifurcation_curve_pct:
                has_spl_risk = (state.spl_transfer_count > 0) or state.zero_buy_dump_seen
                is_danger = (
                    state.cabal_hold_pct > ex_cfg.danger_max_cabal_hold_pct
                    or state.live_purity_score < ex_cfg.danger_min_purity_score
                    or has_spl_risk
                )
                if is_danger:
                    return self._issue_exit(
                        pos=pos,
                        reason=PositionLifecycleState.EXIT_ALL_DANGER_94,
                        sell_fraction=pos.remaining_fraction,
                        slot=current_slot,
                        ts=current_ts,
                        price=price,
                        urgent=True,
                        note=f"94% danger exit (cabal={state.cabal_hold_pct:.1f}%, purity={state.live_purity_score:.1f})",
                    )

                turnover = state.early_float_turnover
                purity = state.live_purity_score
                is_healthy_moonbag = (not has_spl_risk) and (
                    (turnover >= ex_cfg.healthy_RuleA_min_turnover and purity >= ex_cfg.healthy_RuleA_min_purity)
                    or (turnover >= ex_cfg.healthy_RuleB_min_turnover and purity >= ex_cfg.healthy_RuleB_min_purity)
                )
                if is_healthy_moonbag:
                    if pos.remaining_fraction <= ex_cfg.healthy_outer_keep_fraction + 1e-6:
                        pos.pending_exit = None
                        pos.state = PositionLifecycleState.HOLDING_OUTER_MOONBAG
                        return None
                    return self._issue_exit(
                        pos=pos,
                        reason=PositionLifecycleState.BIFURCATION_94,
                        sell_fraction=min(pos.remaining_fraction, ex_cfg.healthy_inner_sell_fraction),
                        slot=current_slot,
                        ts=current_ts,
                        price=price,
                        urgent=False,
                        note=f"94% healthy split: sell 60% inner, hold 40% outer (purity={purity:.1f})",
                    )

                # Neutral pool at >=94%: lock 100% remaining profit safely on inner curve
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_TP,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=price,
                    urgent=False,
                    note="94% neutral pool full take-profit",
                )

            # [House-Money 30% Inner Runner Mode after TP1]
            if pos.inner_tp1_done:
                hit_runner_trail = price <= pos.peak_price_sol_per_m * (1.0 - ex_cfg.inner_runner_drawdown_pct)
                hit_runner_floor = price <= pos.fill_price_sol_per_m * (1.0 + max(0.03, ex_cfg.breakeven_lock_pct))
                if hit_runner_trail or hit_runner_floor:
                    return self._issue_exit(
                        pos=pos,
                        reason=PositionLifecycleState.EXIT_ALL_TRAIL,
                        sell_fraction=pos.remaining_fraction,
                        slot=current_slot,
                        ts=current_ts,
                        price=price,
                        urgent=False,
                        note="Inner 30% runner trailing stop locked",
                    )
                return None

            # [Priority 3a] Two-Stage or Full Take-Profit (+48% S1/S2, +35% S3)
            if price >= pos.fill_price_sol_per_m * (1.0 + pos.tp_pct):
                can_keep_runner = (
                    0.0 < ex_cfg.inner_tp1_sell_fraction < 1.0
                    and pos.structure in ("S1", "S2")
                    and state.curve_pct >= ex_cfg.inner_runner_min_curve_pct
                    and state.u10s_buyers >= ex_cfg.inner_runner_min_u10s_buyers
                    and state.live_purity_score >= 68.0
                    and not state.s01_first_sell_fired
                    and state.spl_transfer_count == 0
                )
                if can_keep_runner:
                    return self._issue_exit(
                        pos=pos,
                        reason=PositionLifecycleState.HOLDING_INNER,
                        sell_fraction=ex_cfg.inner_tp1_sell_fraction,
                        slot=current_slot,
                        ts=current_ts,
                        price=price,
                        urgent=False,
                        note=f"Inner TP1 +{pos.tp_pct * 100:.0f}%: lock {ex_cfg.inner_tp1_sell_fraction:.0%}, trail {1.0 - ex_cfg.inner_tp1_sell_fraction:.0%} runner",
                    )
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_TP,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=price,
                    urgent=False,
                    note=f"TP +{pos.tp_pct * 100:.0f}% reached",
                )

            # [Priority 3b] Trailing Profit Lock (activate +25%, pullback 14%)
            if (
                pos.peak_price_sol_per_m >= pos.fill_price_sol_per_m * (1.0 + pos.trail_activate_pct)
                and price <= pos.peak_price_sol_per_m * (1.0 - pos.trail_drawdown_pct)
            ):
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_TRAIL,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=price,
                    urgent=False,
                    note="Trailing profit lock pullback triggered",
                )

            # [Priority 3c] Breakeven Profit Ratchet (MFE >= +18% -> never ride back below +3% fee-covered floor!)
            if (
                ex_cfg.breakeven_activate_pct > 0.0
                and pos.peak_price_sol_per_m >= pos.fill_price_sol_per_m * (1.0 + ex_cfg.breakeven_activate_pct)
                and price <= pos.fill_price_sol_per_m * (1.0 + ex_cfg.breakeven_lock_pct)
            ):
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_TRAIL,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=price,
                    urgent=False,
                    note=f"Breakeven ratchet (+{ex_cfg.breakeven_activate_pct * 100:.0f}% -> +{ex_cfg.breakeven_lock_pct * 100:.0f}%) triggered",
                )

            # [Priority 4a] Hard Stop-Loss (-15% S1/S2, -14% S3) — ZERO bag-holding!
            if price <= pos.fill_price_sol_per_m * (1.0 - pos.sl_pct):
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_SL,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=price,
                    urgent=True,
                    note=f"Hard SL -{pos.sl_pct * 100:.0f}% triggered",
                )

            # [Priority 4b] Stagnant Time-Decay Stop (65s S1 / 75s S2 / 120s S3 if gain < +10%)
            if (
                (current_ts - pos.fill_ts) >= pos.max_hold_sec
                and price < pos.fill_price_sol_per_m * (1.0 + ex_cfg.timestop_min_gain_pct)
            ):
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_TIMESTOP,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=price,
                    urgent=False,
                    note=f"Time-stop ({pos.max_hold_sec}s elapsed, gain < +10%)",
                )

            return None

        # ------------------------------------------------------------------
        # Phase B: Outer-Pool 40% Zero-Cost Moonbag (HOLDING_OUTER_MOONBAG)
        # ------------------------------------------------------------------
        if pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG and tick_res.is_outer_pool_swap:
            p_out = state.outer_last_price_sol_per_m
            if p_out <= 0:
                return None
            if pos.outer_open_price <= 0:
                pos.outer_open_price = state.outer_open_price_sol_per_m or p_out
            pos.outer_peak_price = max(pos.outer_peak_price, p_out)

            outer_anchor = max(pos.fill_price_sol_per_m, pos.outer_open_price)
            trail_activated = pos.outer_peak_price >= outer_anchor * ex_cfg.outer_tp_multiple
            hit_outer_trail = (
                trail_activated
                and p_out <= pos.outer_peak_price * (1.0 - ex_cfg.outer_peak_drawdown_pct)
            )
            hit_outer_sl = p_out <= pos.outer_open_price * (1.0 - ex_cfg.outer_open_stop_drawdown_pct)
            if hasattr(state, "compute_cohort_offload_ratio") and pos.anchor_cohort_init:
                pos.anchor_offload_ratio = max(
                    pos.anchor_offload_ratio, state.compute_cohort_offload_ratio(pos.anchor_cohort_init)
                )
            hit_outer_cohort = bool(pos.anchor_cohort_init) and pos.anchor_offload_ratio >= 0.25

            if hit_outer_cohort or hit_outer_trail or hit_outer_sl:
                tag = (
                    f"OUTER_COHORT_OFFLOAD_{int(round(pos.anchor_offload_ratio * 100))}PCT"
                    if hit_outer_cohort
                    else (
                        f"OUTER_TRAIL_{int(round(ex_cfg.outer_peak_drawdown_pct * 100))}PCT_UNCAPPED"
                        if hit_outer_trail
                        else "OUTER_OPEN_SL_25PCT"
                    )
                )
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.CLOSED,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=p_out,
                    urgent=hit_outer_sl or hit_outer_cohort,
                    note=f"Outer moonbag exit ({tag})",
                )

        return None

    def evaluate_cohort_tick(
        self,
        pos: PositionRecord,
        state: TokenLiveState,
        tick_res: TickUpdateResult,
        current_slot: int,
        current_ts: int,
        *,
        offload_exit_ratio: float = 0.20,
        outer_offload_exit_ratio: float = 0.25,
        derisk_gain_pct: float = 0.60,
        derisk_sell_fraction: float = 0.60,
        catastrophe_sl_pct: float = 0.18,
    ) -> Optional[ExitInstruction]:
        """47k-token empirically validated Cohort-Driven Inner -> Outer Exit State Machine.

        Eliminates noisy fixed +45% TP & -14% inner trailing stops:
          - Locks 60% principal at +60% gain OR at >=94% graduation gate, carrying 40% zero-cost runner
            into PumpSwap outer pool (`HOLDING_OUTER_MOONBAG`) on every non-danger pool!
          - Exits atomically across BOTH inner and outer pools when Anchor Cohort offloads >= threshold,
            on stealth SPL/insider dump, or on inner buy-side flow exhaustion.
        """
        ex_cfg = self.cfg.exit
        if pos.pending_exit is not None:
            return self.escalate_if_stuck(pos, current_slot)

        if hasattr(state, "compute_cohort_offload_ratio") and pos.anchor_cohort_init:
            pos.anchor_offload_ratio = max(
                pos.anchor_offload_ratio, state.compute_cohort_offload_ratio(pos.anchor_cohort_init)
            )

        if pos.state == PositionLifecycleState.HOLDING_INNER:
            price = state.last_price_sol_per_m
            if price > 0:
                pos.peak_price_sol_per_m = max(pos.peak_price_sol_per_m, price)

            # [1] 0ms Emergency: Insider / Zero-Buy / Stealth SPL Dump
            has_spl_risk = (getattr(state, "spl_transfer_count", 0) > 0) or getattr(state, "zero_buy_dump_seen", False)
            if (ex_cfg.insider_emergency_exit_on_first_sell and (tick_res.insider_sell_just_fired or tick_res.zero_buy_dump_just_fired)) or has_spl_risk:
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=max(1e-9, price or pos.fill_price_sol_per_m),
                    urgent=True,
                    note="0ms stealth SPL / insider dump abort",
                )

            # [2] Atomic Wave-Whale / Cohort Distribution Exit (X2/X4)
            req_off = outer_offload_exit_ratio if pos.inner_tp1_done else offload_exit_ratio
            if pos.anchor_cohort_init and pos.anchor_offload_ratio >= req_off:
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=max(1e-9, price or pos.fill_price_sol_per_m),
                    urgent=True,
                    note=f"Cohort atomic exit: offload={pos.anchor_offload_ratio:.0%} >= {req_off:.0%}",
                )

            # [3] Seamless Graduation Carry into Outer Pool (>=94% curve or graduated!)
            if getattr(state, "is_graduated", False) or getattr(state, "is_outer_pool", False) or getattr(state, "curve_pct", 0.0) >= ex_cfg.bifurcation_curve_pct:
                is_danger = (
                    getattr(state, "cabal_hold_pct", 0.0) > ex_cfg.danger_max_cabal_hold_pct
                    or getattr(state, "live_purity_score", 100.0) < ex_cfg.danger_min_purity_score
                    or has_spl_risk
                )
                ref_p = max(1e-9, price or pos.fill_price_sol_per_m)
                if is_danger:
                    return self._issue_exit(
                        pos=pos,
                        reason=PositionLifecycleState.EXIT_ALL_DANGER_94,
                        sell_fraction=pos.remaining_fraction,
                        slot=current_slot,
                        ts=current_ts,
                        price=ref_p,
                        urgent=True,
                        note="94% danger exit",
                    )
                # All non-danger pools seamlessly carry 40% zero-cost runner into PumpSwap outer pool!
                keep_outer = round(1.0 - derisk_sell_fraction, 4)
                if pos.remaining_fraction <= keep_outer + 1e-6 or getattr(state, "is_outer_pool", False):
                    pos.pending_exit = None
                    pos.state = PositionLifecycleState.HOLDING_OUTER_MOONBAG
                    return None
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.BIFURCATION_94,
                    sell_fraction=min(pos.remaining_fraction, derisk_sell_fraction),
                    slot=current_slot,
                    ts=current_ts,
                    price=ref_p,
                    urgent=False,
                    note=f"94% cross-pool carry: lock {derisk_sell_fraction:.0%} inner, carry {keep_outer:.0%} outer",
                )

            if not tick_res.is_valid_inner_swap or price <= 0 or pos.fill_price_sol_per_m <= 0:
                return None

            # [4] De-Risked 40% House-Money Runner Mode: ONLY exits on Cohort offload, Graduation carry, or +2% breakeven floor!
            if pos.inner_tp1_done:
                if price <= pos.fill_price_sol_per_m * 1.02:
                    return self._issue_exit(
                        pos=pos,
                        reason=PositionLifecycleState.EXIT_ALL_TRAIL,
                        sell_fraction=pos.remaining_fraction,
                        slot=current_slot,
                        ts=current_ts,
                        price=price,
                        urgent=False,
                        note="Cohort runner breakeven floor (+2%) locked",
                    )
                return None

            # [5] +60% Principal De-Risk (sell 60% to lock principal, ride 40% free cohort runner to outer pool!)
            if derisk_gain_pct > 0 and price >= pos.fill_price_sol_per_m * (1.0 + derisk_gain_pct):
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.HOLDING_INNER,
                    sell_fraction=derisk_sell_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=price,
                    urgent=False,
                    note=f"Cohort de-risk +{derisk_gain_pct:.0%}: lock {derisk_sell_fraction:.0%}, carry {1.0 - derisk_sell_fraction:.0%} runner",
                )

            # [5b] Breakeven Profit Ratchet (MFE >= +18% -> lock >= +3% floor urgently before dump!)
            if (
                ex_cfg.breakeven_activate_pct > 0.0
                and pos.peak_price_sol_per_m >= pos.fill_price_sol_per_m * (1.0 + ex_cfg.breakeven_activate_pct)
                and price <= pos.fill_price_sol_per_m * (1.0 + ex_cfg.breakeven_lock_pct)
            ):
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_TRAIL,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=price,
                    urgent=True,
                    note=f"Cohort breakeven ratchet (+{ex_cfg.breakeven_activate_pct * 100:.0f}% -> +{ex_cfg.breakeven_lock_pct * 100:.0f}%) triggered",
                )

            # [6] Buy-Side Orderflow Exhaustion Pre-Dump Guard (X3)
            hold_sec = max(0, current_ts - pos.fill_ts) if pos.fill_ts > 0 else 0
            vwap = getattr(state, "live_vwap_sol_per_m", 0.0)
            if hold_sec >= 15 and getattr(state, "net10s_sol", 0.0) <= -1.5 and vwap > 0 and price < vwap * 0.96:
                is_underwater = price < pos.fill_price_sol_per_m
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_SL if is_underwater else PositionLifecycleState.EXIT_ALL_TRAIL,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=price,
                    urgent=is_underwater,
                    note="Orderflow exhaustion break (<0.96x VWAP & net10s <= -1.5 SOL)",
                )

            # [7] Hard Stop-Loss Floor (-18% default) & Dead-Pool Stagnant Stop (65s/75s if flat/red; 110s if +5%..+10%)
            if price <= pos.fill_price_sol_per_m * (1.0 - catastrophe_sl_pct):
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_SL,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=price,
                    urgent=True,
                    note=f"Cohort SL floor -{catastrophe_sl_pct:.0%} hit",
                )
            stagnant_sec = (
                max(pos.max_hold_sec, 110)
                if price >= pos.fill_price_sol_per_m * 1.05
                else pos.max_hold_sec
            )
            if hold_sec >= stagnant_sec and price < pos.fill_price_sol_per_m * 1.10:
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_TIMESTOP,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=price,
                    urgent=False,
                    note=f"Stagnant pool time-stop ({stagnant_sec}s)",
                )
            return None

        # Outer-Pool Moonbag: delegate to standard outer evaluation (which now checks outer cohort offload too!)
        return self.evaluate_tick(pos, state, tick_res, current_slot, current_ts)

    def escalate_if_stuck(self, pos: PositionRecord, current_slot: int) -> Optional[ExitInstruction]:
        """Acceptance Redline #4: Escalate Priority Fee / Jito Tip & Slippage if unconfirmed after 2 Slots."""
        inst = pos.pending_exit
        if inst is None:
            return None
        ex_cfg = self.cfg.exit
        slots_waited = current_slot - inst.trigger_slot
        if slots_waited < ex_cfg.emergency_retry_slot_timeout * inst.attempt:
            return None
        return self.escalate_now(pos)

    def escalate_now(self, pos: PositionRecord) -> Optional[ExitInstruction]:
        """Unconditionally escalate the in-flight exit (used by live executor after a failed/expired sell)."""
        inst = pos.pending_exit
        if inst is None:
            return None
        ex_cfg = self.cfg.exit
        fees = ex_cfg.priority_fee_escalation_lamports
        slips = ex_cfg.emergency_slippage_escalation_pct
        next_attempt = inst.attempt + 1
        urgent_base = 1 if inst.reason in (
            PositionLifecycleState.EXIT_ALL_EMERGENCY,
            PositionLifecycleState.EXIT_ALL_DANGER_94,
            PositionLifecycleState.EXIT_ALL_SL,
        ) else 0
        idx = min(urgent_base + next_attempt - 1, len(fees) - 1)
        s_idx = min(urgent_base + next_attempt - 1, len(slips) - 1)

        inst.attempt = next_attempt
        inst.priority_fee_lamports = fees[idx]
        inst.max_slippage_pct = slips[s_idx]
        inst.urgent_zero_ms = True
        inst.note = f"RETRY_ATTEMPT_{next_attempt}_ESCALATED (fee={inst.priority_fee_lamports}, slip={inst.max_slippage_pct:.0%})"
        return inst

    def confirm_exit_fill(
        self,
        pos: PositionRecord,
        exit_slot: int,
        exit_ts: int,
        exit_price_sol_per_m: float,
    ) -> None:
        """Settle partial (60% inner lock) or full (100% close) exit with round-trip 2% swap fee accounting."""
        inst = pos.pending_exit
        fee_mult = 1.0 - 2.0 * self.cfg.protocol.swap_fee_rate
        fp = pos.fill_price_sol_per_m

        if inst is not None and inst.reason == PositionLifecycleState.HOLDING_INNER:
            sold_frac = min(pos.remaining_fraction, inst.sell_fraction)
            tp1_ret = (exit_price_sol_per_m * fee_mult - fp) / fp if fp > 0 else 0.0
            pos.realized_weighted_ret += sold_frac * tp1_ret
            pos.inner_partial_exit_price = exit_price_sol_per_m
            pos.remaining_fraction = round(max(0.0, pos.remaining_fraction - sold_frac), 4)
            pos.inner_tp1_done = True
            pos.pending_exit = None
            pos.state = PositionLifecycleState.HOLDING_INNER
            return

        if inst is not None and inst.reason == PositionLifecycleState.BIFURCATION_94:
            sold_frac = min(pos.remaining_fraction, inst.sell_fraction)
            b94_ret = (exit_price_sol_per_m * fee_mult - fp) / fp if fp > 0 else 0.0
            pos.realized_weighted_ret += sold_frac * b94_ret
            pos.inner_partial_exit_price = exit_price_sol_per_m
            pos.remaining_fraction = round(max(0.0, pos.remaining_fraction - sold_frac), 4)
            pos.pending_exit = None
            pos.state = PositionLifecycleState.HOLDING_OUTER_MOONBAG
            return

        # Full close (either 100% from inner pool or remaining 30%/40% runner/moonbag)
        final_ret = (exit_price_sol_per_m * fee_mult - fp) / fp if fp > 0 else 0.0
        if pos.realized_weighted_ret != 0.0:
            blended_ret = pos.realized_weighted_ret + pos.remaining_fraction * final_ret
        elif pos.inner_partial_exit_price > 0 and pos.remaining_fraction < 1.0:
            inner_frac = 1.0 - pos.remaining_fraction
            inner_ret = (pos.inner_partial_exit_price * fee_mult - fp) / fp
            blended_ret = inner_frac * inner_ret + pos.remaining_fraction * final_ret
        else:
            blended_ret = final_ret

        pos.exit_slot = exit_slot
        pos.exit_ts = exit_ts
        pos.exit_price_sol_per_m = exit_price_sol_per_m
        if pos.inner_tp1_done and inst is not None and inst.reason == PositionLifecycleState.EXIT_ALL_TRAIL:
            pos.exit_reason = "EXIT_TP1_RUNNER_TRAIL"
        else:
            pos.exit_reason = inst.reason.value if inst is not None else pos.state.value
        pos.realized_pnl_pct = round(max(-99.0, min(100_000.0, blended_ret * 100.0)), 3)
        pos.realized_net_sol = round(pos.order_sol * (pos.realized_pnl_pct / 100.0), 6)
        pos.remaining_fraction = 0.0
        pos.pending_exit = None
        pos.state = PositionLifecycleState.CLOSED

    def _issue_exit(
        self,
        pos: PositionRecord,
        reason: PositionLifecycleState,
        sell_fraction: float,
        slot: int,
        ts: int,
        price: float,
        urgent: bool,
        note: str,
    ) -> ExitInstruction:
        ex_cfg = self.cfg.exit
        fee0 = ex_cfg.priority_fee_escalation_lamports[1 if urgent else 0]
        slip0 = ex_cfg.emergency_slippage_escalation_pct[1 if urgent else 0]
        if reason not in (
            PositionLifecycleState.BIFURCATION_94,
            PositionLifecycleState.HOLDING_INNER,
            PositionLifecycleState.CLOSED,
        ):
            pos.state = reason
        inst = ExitInstruction(
            mint=pos.mint,
            reason=reason,
            sell_fraction=sell_fraction,
            trigger_slot=slot,
            trigger_ts=ts,
            trigger_price_sol_per_m=price,
            urgent_zero_ms=urgent,
            priority_fee_lamports=fee0,
            max_slippage_pct=slip0,
            attempt=1,
            note=note,
        )
        pos.pending_exit = inst
        return inst
