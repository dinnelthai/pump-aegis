"""Chapter 6 Four-Tier Adaptive & Cohort Exit State Machine + Anti-Stuck Retry Escalator."""

from __future__ import annotations

from typing import Optional

from pump_aegis.config import StrategyConfig
from pump_aegis.models import ExitInstruction, PositionLifecycleState, PositionRecord, SignalCard
from pump_aegis.state.token_live_state import TickUpdateResult, TokenLiveState


class ExitStateMachine:
    def __init__(self, cfg: StrategyConfig) -> None: self.cfg = cfg

    def create_pending_position(self, card: SignalCard, order_sol: float) -> PositionRecord:
        p = self.cfg.exit.profiles[card.structure]
        return PositionRecord(mint=card.mint, structure=card.structure, branch=card.branch, state=PositionLifecycleState.PENDING_BUY, signal_slot=card.slot, signal_ts=card.block_time, signal_price_sol_per_m=card.signal_price_sol_per_m, order_sol=order_sol, max_buy_slippage_pct=p.max_buy_slippage_pct, tp_pct=p.tp_pct, trail_activate_pct=p.trail_activate_pct, trail_drawdown_pct=p.trail_drawdown_pct, sl_pct=p.sl_pct, max_hold_sec=p.max_hold_sec, token_name=card.token_name, token_symbol=card.token_symbol, entry_curve_pct=round(float(card.curve_pct), 2), entry_purity=round(float(card.live_purity_score), 2))

    def check_pending_buy(self, pos: PositionRecord, current_slot: int, candidate_fill_price: Optional[float] = None) -> bool:
        if pos.state != PositionLifecycleState.PENDING_BUY:
            return False
        if (current_slot - pos.signal_slot) > self.cfg.exit.pending_buy_timeout_slots:
            pos.state, pos.exit_reason = PositionLifecycleState.IDLE, "BUY_CANCELLED_TIMEOUT_2_SLOTS"
            return False
        if candidate_fill_price is not None and candidate_fill_price > (max_p := pos.signal_price_sol_per_m * (1.0 + pos.max_buy_slippage_pct)):
            pos.state, pos.exit_reason = PositionLifecycleState.IDLE, f"BUY_CANCELLED_SLIPPAGE_EXCEEDED ({candidate_fill_price:.5f} > {max_p:.5f})"
            return False
        return True

    def confirm_buy_fill(self, pos: PositionRecord, fill_slot: int, fill_ts: int, fill_price_sol_per_m: float, entry_s01_sold_tokens: float = 0.0) -> None:
        pos.state, pos.fill_slot, pos.fill_ts = PositionLifecycleState.HOLDING_INNER, fill_slot, fill_ts
        pos.fill_price_sol_per_m = pos.peak_price_sol_per_m = pos.trough_price_sol_per_m = fill_price_sol_per_m
        pos.remaining_fraction = 1.0
        pos.entry_s01_sold_tokens = float(entry_s01_sold_tokens)
        pos.post_entry_insider_sell = False

    def _eval_outer_moonbag(self, pos: PositionRecord, state: TokenLiveState, slot: int, ts: int) -> Optional[ExitInstruction]:
        ex, p_out = self.cfg.exit, state.outer_last_price_sol_per_m
        if p_out <= 0:
            return None
        if pos.outer_open_price <= 0:
            pos.outer_open_price = state.outer_open_price_sol_per_m or p_out
        pos.outer_peak_price = max(pos.outer_peak_price, p_out)
        pos.trough_price_sol_per_m = p_out if pos.trough_price_sol_per_m <= 0 else min(pos.trough_price_sol_per_m, p_out)
        anchor = max(pos.fill_price_sol_per_m, pos.outer_open_price)
        hit_trail = pos.outer_peak_price >= anchor * ex.outer_tp_multiple and p_out <= pos.outer_peak_price * (1.0 - ex.outer_peak_drawdown_pct)
        hit_sl = p_out <= pos.outer_open_price * (1.0 - ex.outer_open_stop_drawdown_pct)
        if hasattr(state, "compute_cohort_offload_ratio") and pos.anchor_cohort_init:
            pos.anchor_offload_ratio = max(pos.anchor_offload_ratio, state.compute_cohort_offload_ratio(pos.anchor_cohort_init))
        if (hit_coh := bool(pos.anchor_cohort_init) and pos.anchor_offload_ratio >= 0.25) or hit_trail or hit_sl:
            tag = f"OUTER_COHORT_OFFLOAD_{int(round(pos.anchor_offload_ratio * 100))}PCT" if hit_coh else (f"OUTER_TRAIL_{int(round(ex.outer_peak_drawdown_pct * 100))}PCT_UNCAPPED" if hit_trail else "OUTER_OPEN_SL_25PCT")
            return self._issue_exit(pos, PositionLifecycleState.CLOSED, pos.remaining_fraction, slot, ts, p_out, hit_sl or hit_coh, f"Outer moonbag exit ({tag})")
        return None

    def evaluate_tick(self, pos: PositionRecord, state: TokenLiveState, tick_res: TickUpdateResult, current_slot: int, current_ts: int) -> Optional[ExitInstruction]:
        ex = self.cfg.exit
        if pos.pending_exit is not None:
            return self.escalate_if_stuck(pos, current_slot)
        if pos.state == PositionLifecycleState.HOLDING_INNER:
            price, fp = state.last_price_sol_per_m, pos.fill_price_sol_per_m
<<<<<<< HEAD
            if price > 0: pos.peak_price_sol_per_m = max(pos.peak_price_sol_per_m, price)
            if tick_res.insider_sell_just_fired or (getattr(state, "s01_sold_tokens", 0.0) > pos.entry_s01_sold_tokens + 1.0):
                pos.post_entry_insider_sell = True
=======
            if price > 0:
                pos.peak_price_sol_per_m = max(pos.peak_price_sol_per_m, price)
                pos.trough_price_sol_per_m = price if pos.trough_price_sol_per_m <= 0 else min(pos.trough_price_sol_per_m, price)
>>>>>>> 233a521d822082da970cdfe2ed1de79ec4bff4fa
            if ex.insider_emergency_exit_on_first_sell and (tick_res.insider_sell_just_fired or tick_res.zero_buy_dump_just_fired):
                return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_EMERGENCY, pos.remaining_fraction, current_slot, current_ts, price, True, "0ms insider first-sell / zero-buy dump front-run")
            if not tick_res.is_valid_inner_swap or price <= 0 or fp <= 0:
                return None
            if state.curve_pct >= ex.bifurcation_curve_pct:
                spl_r = (state.spl_transfer_count > 0) or state.zero_buy_dump_seen
                if state.cabal_hold_pct > ex.danger_max_cabal_hold_pct or state.live_purity_score < ex.danger_min_purity_score or spl_r:
                    return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_DANGER_94, pos.remaining_fraction, current_slot, current_ts, price, True, f"94% danger exit (cabal={state.cabal_hold_pct:.1f}%, purity={state.live_purity_score:.1f})")
                to, pur = state.early_float_turnover, state.live_purity_score
                if not spl_r and ((to >= ex.healthy_RuleA_min_turnover and pur >= ex.healthy_RuleA_min_purity) or (to >= ex.healthy_RuleB_min_turnover and pur >= ex.healthy_RuleB_min_purity)):
                    if pos.remaining_fraction <= ex.healthy_outer_keep_fraction + 1e-6:
                        pos.pending_exit, pos.state = None, PositionLifecycleState.HOLDING_OUTER_MOONBAG
                        return None
                    return self._issue_exit(pos, PositionLifecycleState.BIFURCATION_94, min(pos.remaining_fraction, ex.healthy_inner_sell_fraction), current_slot, current_ts, price, False, f"94% healthy split: sell 60% inner, hold 40% outer (purity={pur:.1f})")
                return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_TP, pos.remaining_fraction, current_slot, current_ts, price, False, "94% neutral pool full take-profit")
            if pos.inner_tp1_done:
                if price <= pos.peak_price_sol_per_m * (1.0 - ex.inner_runner_drawdown_pct) or price <= fp * (1.0 + max(0.06, ex.breakeven_lock_pct)):
                    return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_TRAIL, pos.remaining_fraction, current_slot, current_ts, price, False, "Inner 30% runner trailing stop locked")
                return None
            if price >= fp * (1.0 + pos.tp_pct):
<<<<<<< HEAD
                if 0.0 < ex.inner_tp1_sell_fraction < 1.0 and pos.structure in ("S1", "S2") and state.curve_pct >= ex.inner_runner_min_curve_pct and state.u10s_buyers >= ex.inner_runner_min_u10s_buyers and state.live_purity_score >= 68.0 and not pos.post_entry_insider_sell and state.spl_transfer_count == 0:
=======
                if 0.0 < ex.inner_tp1_sell_fraction < 1.0 and pos.structure in ("S1", "S2") and state.curve_pct >= ex.inner_runner_min_curve_pct and state.u10s_buyers >= ex.inner_runner_min_u10s_buyers and state.live_purity_score >= ex.inner_runner_min_purity and not state.s01_first_sell_fired and state.spl_transfer_count == 0:
>>>>>>> 233a521d822082da970cdfe2ed1de79ec4bff4fa
                    return self._issue_exit(pos, PositionLifecycleState.HOLDING_INNER, ex.inner_tp1_sell_fraction, current_slot, current_ts, price, False, f"Inner TP1 +{pos.tp_pct * 100:.0f}%: lock {ex.inner_tp1_sell_fraction:.0%}, trail {1.0 - ex.inner_tp1_sell_fraction:.0%} runner")
                return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_TP, pos.remaining_fraction, current_slot, current_ts, price, False, f"TP +{pos.tp_pct * 100:.0f}% reached")
            if pos.peak_price_sol_per_m >= fp * (1.0 + pos.trail_activate_pct) and price <= pos.peak_price_sol_per_m * (1.0 - pos.trail_drawdown_pct):
                return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_TRAIL, pos.remaining_fraction, current_slot, current_ts, price, False, "Trailing profit lock pullback triggered")
            if ex.breakeven_activate_pct > 0.0 and pos.peak_price_sol_per_m >= fp * (1.0 + ex.breakeven_activate_pct) and price <= fp * (1.0 + ex.breakeven_lock_pct):
                return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_TRAIL, pos.remaining_fraction, current_slot, current_ts, price, False, f"Breakeven ratchet (+{ex.breakeven_activate_pct * 100:.0f}% -> +{ex.breakeven_lock_pct * 100:.0f}%) triggered")
            if price <= fp * (1.0 - pos.sl_pct):
                return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_SL, pos.remaining_fraction, current_slot, current_ts, price, True, f"Hard SL -{pos.sl_pct * 100:.0f}% triggered")
            if (current_ts - pos.fill_ts) >= pos.max_hold_sec and price < fp * (1.0 + ex.timestop_min_gain_pct):
                return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_TIMESTOP, pos.remaining_fraction, current_slot, current_ts, price, False, f"Time-stop ({pos.max_hold_sec}s elapsed, gain < +10%)")
            return None
        return self._eval_outer_moonbag(pos, state, current_slot, current_ts) if (pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG and tick_res.is_outer_pool_swap) else None

    def evaluate_cohort_tick(self, pos: PositionRecord, state: TokenLiveState, tick_res: TickUpdateResult, current_slot: int, current_ts: int, *, offload_exit_ratio: float = 0.20, outer_offload_exit_ratio: float = 0.25, derisk_gain_pct: float = 0.60, derisk_sell_fraction: float = 0.60, catastrophe_sl_pct: float = 0.18) -> Optional[ExitInstruction]:
        ex = self.cfg.exit
        if pos.pending_exit is not None:
            return self.escalate_if_stuck(pos, current_slot)
        if hasattr(state, "compute_cohort_offload_ratio") and pos.anchor_cohort_init:
            pos.anchor_offload_ratio = max(pos.anchor_offload_ratio, state.compute_cohort_offload_ratio(pos.anchor_cohort_init))
        if pos.state == PositionLifecycleState.HOLDING_INNER:
            price, fp = state.last_price_sol_per_m, pos.fill_price_sol_per_m
<<<<<<< HEAD
            if price > 0: pos.peak_price_sol_per_m = max(pos.peak_price_sol_per_m, price)
            if tick_res.insider_sell_just_fired or (getattr(state, "s01_sold_tokens", 0.0) > pos.entry_s01_sold_tokens + 1.0):
                pos.post_entry_insider_sell = True
=======
            if price > 0:
                pos.peak_price_sol_per_m = max(pos.peak_price_sol_per_m, price)
                pos.trough_price_sol_per_m = price if pos.trough_price_sol_per_m <= 0 else min(pos.trough_price_sol_per_m, price)
>>>>>>> 233a521d822082da970cdfe2ed1de79ec4bff4fa
            ref_p, spl_r = max(1e-9, price or fp), ((getattr(state, "spl_transfer_count", 0) > 0) or getattr(state, "zero_buy_dump_seen", False))
            if (ex.insider_emergency_exit_on_first_sell and (tick_res.insider_sell_just_fired or tick_res.zero_buy_dump_just_fired)) or spl_r:
                return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_EMERGENCY, pos.remaining_fraction, current_slot, current_ts, ref_p, True, "0ms stealth SPL / insider dump abort")
            req_off = outer_offload_exit_ratio if pos.inner_tp1_done else offload_exit_ratio
            if pos.anchor_cohort_init and pos.anchor_offload_ratio >= req_off:
                return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_EMERGENCY, pos.remaining_fraction, current_slot, current_ts, ref_p, True, f"Cohort atomic exit: offload={pos.anchor_offload_ratio:.0%} >= {req_off:.0%}")
            if getattr(state, "is_graduated", False) or getattr(state, "is_outer_pool", False) or getattr(state, "curve_pct", 0.0) >= ex.bifurcation_curve_pct:
                if getattr(state, "cabal_hold_pct", 0.0) > ex.danger_max_cabal_hold_pct or getattr(state, "live_purity_score", 100.0) < ex.danger_min_purity_score or spl_r:
                    return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_DANGER_94, pos.remaining_fraction, current_slot, current_ts, ref_p, True, "94% danger exit")
                keep_outer = round(1.0 - derisk_sell_fraction, 4)
                if pos.remaining_fraction <= keep_outer + 1e-6 or getattr(state, "is_outer_pool", False):
                    pos.pending_exit, pos.state = None, PositionLifecycleState.HOLDING_OUTER_MOONBAG
                    return None
                return self._issue_exit(pos, PositionLifecycleState.BIFURCATION_94, min(pos.remaining_fraction, derisk_sell_fraction), current_slot, current_ts, ref_p, False, f"94% cross-pool carry: lock {derisk_sell_fraction:.0%} inner, carry {keep_outer:.0%} outer")
            if not tick_res.is_valid_inner_swap or price <= 0 or fp <= 0:
                return None
            if pos.inner_tp1_done:
                floor_pct = max(0.06, ex.breakeven_lock_pct)
                if price <= pos.peak_price_sol_per_m * (1.0 - ex.inner_runner_drawdown_pct) or price <= fp * (1.0 + floor_pct):
                    return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_TRAIL, pos.remaining_fraction, current_slot, current_ts, price, False, f"Cohort runner profit floor (+{floor_pct * 100:.0f}%) / trail locked")
                return None
            if derisk_gain_pct > 0 and price >= fp * (1.0 + derisk_gain_pct):
                return self._issue_exit(pos, PositionLifecycleState.HOLDING_INNER, derisk_sell_fraction, current_slot, current_ts, price, False, f"Cohort de-risk +{derisk_gain_pct:.0%}: lock {derisk_sell_fraction:.0%}, carry {1.0 - derisk_sell_fraction:.0%} runner")
            if ex.breakeven_activate_pct > 0.0 and pos.peak_price_sol_per_m >= fp * (1.0 + ex.breakeven_activate_pct) and price <= fp * (1.0 + ex.breakeven_lock_pct):
                return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_TRAIL, pos.remaining_fraction, current_slot, current_ts, price, True, f"Cohort breakeven ratchet (+{ex.breakeven_activate_pct * 100:.0f}% -> +{ex.breakeven_lock_pct * 100:.0f}%) triggered")
            hold_sec, vwap = (max(0, current_ts - pos.fill_ts) if pos.fill_ts > 0 else 0), getattr(state, "live_vwap_sol_per_m", 0.0)
            if hold_sec >= 12 and getattr(state, "net10s_sol", 0.0) <= -2.0 and vwap > 0 and price < vwap * 0.96:
                uw = price < fp
                return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_SL if uw else PositionLifecycleState.EXIT_ALL_TRAIL, pos.remaining_fraction, current_slot, current_ts, price, uw, "Orderflow exhaustion break (<0.96x VWAP & net10s <= -2.0 SOL)")
            if price <= fp * (1.0 - catastrophe_sl_pct):
                return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_SL, pos.remaining_fraction, current_slot, current_ts, price, True, f"Cohort SL floor -{catastrophe_sl_pct:.0%} hit")
            stag = max(pos.max_hold_sec, 110) if price >= fp * 1.05 else pos.max_hold_sec
            return self._issue_exit(pos, PositionLifecycleState.EXIT_ALL_TIMESTOP, pos.remaining_fraction, current_slot, current_ts, price, False, f"Stagnant pool time-stop ({stag}s)") if (hold_sec >= stag and price < fp * 1.10) else None
        return self.evaluate_tick(pos, state, tick_res, current_slot, current_ts)

    def escalate_if_stuck(self, pos: PositionRecord, current_slot: int) -> Optional[ExitInstruction]:
        inst = pos.pending_exit
        return None if (inst is None or (current_slot - inst.trigger_slot) < self.cfg.exit.emergency_retry_slot_timeout * inst.attempt) else self.escalate_now(pos)

    def escalate_now(self, pos: PositionRecord) -> Optional[ExitInstruction]:
        if (inst := pos.pending_exit) is None:
            return None
        fees, slips = self.cfg.exit.priority_fee_escalation_lamports, self.cfg.exit.emergency_slippage_escalation_pct
        nxt, ub = inst.attempt + 1, (1 if inst.reason in (PositionLifecycleState.EXIT_ALL_EMERGENCY, PositionLifecycleState.EXIT_ALL_DANGER_94, PositionLifecycleState.EXIT_ALL_SL) else 0)
        inst.attempt, inst.priority_fee_lamports, inst.max_slippage_pct, inst.urgent_zero_ms = nxt, fees[min(ub + nxt - 1, len(fees) - 1)], slips[min(ub + nxt - 1, len(slips) - 1)], True
        inst.note = f"RETRY_ATTEMPT_{nxt}_ESCALATED (fee={inst.priority_fee_lamports}, slip={inst.max_slippage_pct:.0%})"
        return inst

    def confirm_exit_fill(self, pos: PositionRecord, exit_slot: int, exit_ts: int, exit_price_sol_per_m: float) -> None:
        inst, fee_mult, fp = pos.pending_exit, (1.0 - 2.0 * self.cfg.protocol.swap_fee_rate), pos.fill_price_sol_per_m
        leg_ret = (exit_price_sol_per_m * fee_mult - fp) / fp if fp > 0 else 0.0
        if inst is not None and inst.reason in (PositionLifecycleState.HOLDING_INNER, PositionLifecycleState.BIFURCATION_94):
            sold_frac = min(pos.remaining_fraction, inst.sell_fraction)
            pos.realized_weighted_ret += sold_frac * leg_ret
            pos.inner_partial_exit_price, pos.remaining_fraction = exit_price_sol_per_m, round(max(0.0, pos.remaining_fraction - sold_frac), 4)
            if inst.reason == PositionLifecycleState.HOLDING_INNER: pos.inner_tp1_done, pos.state = True, PositionLifecycleState.HOLDING_INNER
            else: pos.state = PositionLifecycleState.HOLDING_OUTER_MOONBAG
            pos.pending_exit = None
            return
        blended = (pos.realized_weighted_ret + pos.remaining_fraction * leg_ret) if pos.realized_weighted_ret != 0.0 else (((1.0 - pos.remaining_fraction) * ((pos.inner_partial_exit_price * fee_mult - fp) / fp) + pos.remaining_fraction * leg_ret) if (pos.inner_partial_exit_price > 0 and pos.remaining_fraction < 1.0 and fp > 0) else leg_ret)
        pos.exit_slot, pos.exit_ts, pos.exit_price_sol_per_m = exit_slot, exit_ts, exit_price_sol_per_m
        pos.exit_reason = "EXIT_TP1_RUNNER_TRAIL" if (pos.inner_tp1_done and inst is not None and inst.reason == PositionLifecycleState.EXIT_ALL_TRAIL) else (inst.reason.value if inst is not None else pos.state.value)
        if inst is not None and inst.note:
            pos.exit_note = inst.note
        pos.realized_pnl_pct = round(max(-99.0, min(100_000.0, blended * 100.0)), 3)
        pos.realized_net_sol = round(pos.order_sol * (pos.realized_pnl_pct / 100.0), 6)
        pos.remaining_fraction, pos.pending_exit, pos.state = 0.0, None, PositionLifecycleState.CLOSED

    def _issue_exit(self, pos: PositionRecord, reason: PositionLifecycleState, sell_fraction: float, slot: int, ts: int, price: float, urgent: bool, note: str) -> ExitInstruction:
        ex = self.cfg.exit
        if reason not in (PositionLifecycleState.BIFURCATION_94, PositionLifecycleState.HOLDING_INNER, PositionLifecycleState.CLOSED):
            pos.state = reason
        pos.exit_note = note
        pos.pending_exit = inst = ExitInstruction(mint=pos.mint, reason=reason, sell_fraction=sell_fraction, trigger_slot=slot, trigger_ts=ts, trigger_price_sol_per_m=price, urgent_zero_ms=urgent, priority_fee_lamports=ex.priority_fee_escalation_lamports[1 if urgent else 0], max_slippage_pct=ex.emergency_slippage_escalation_pct[1 if urgent else 0], attempt=1, note=note)
        return inst
