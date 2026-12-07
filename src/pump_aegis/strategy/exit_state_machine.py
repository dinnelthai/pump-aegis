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

            if hit_outer_trail or hit_outer_sl:
                tag = (
                    f"OUTER_TRAIL_{int(round(ex_cfg.outer_peak_drawdown_pct * 100))}PCT_UNCAPPED"
                    if hit_outer_trail
                    else "OUTER_OPEN_SL_25PCT"
                )
                return self._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.CLOSED,
                    sell_fraction=pos.remaining_fraction,
                    slot=current_slot,
                    ts=current_ts,
                    price=p_out,
                    urgent=hit_outer_sl,
                    note=f"Outer moonbag exit ({tag})",
                )

        return None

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
