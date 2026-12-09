"""Shared execution helpers for ShadowPaperTrader and LiveTrader (DRY adverse-selection, filters, exits & PnL)."""

from __future__ import annotations

from collections import OrderedDict, deque
import time
from types import SimpleNamespace
from typing import Any, Deque, Dict, List, Optional, Tuple

import numpy as np

from pump_aegis.models import PositionRecord, SignalCard
from pump_aegis.state.token_live_state import TickUpdateResult, TokenLiveState


class TraderMixin:
    active_positions: Dict[str, PositionRecord]
    closed_positions: List[PositionRecord]
    cancelled_buys: List[PositionRecord]
    _closed_grad_flags: Dict[str, bool]
    _missed_signals: "OrderedDict[str, Dict[str, Any]]"
    _missed_outcomes: Deque[Dict[str, Any]]
    _post_exit_signals: "OrderedDict[str, Dict[str, Any]]"
    _post_exit_outcomes: Deque[Dict[str, Any]]
    _pending_emergency_notes: Dict[str, str]
    exit_machine: Any
    audit: Optional[Any]
    _scope_guard: Optional[Any]

    def _init_trader_common(self) -> None:
        self._missed_signals, self._missed_outcomes = OrderedDict(), deque(maxlen=500)
        self._post_exit_signals, self._post_exit_outcomes = OrderedDict(), deque(maxlen=500)
        self._closed_grad_flags, self._pending_emergency_notes, self._scope_guard = {}, {}, None

    @staticmethod
    def _position_excursion_fields(pos: PositionRecord) -> Dict[str, float]:
        fp = float(pos.fill_price_sol_per_m)
        tp_low = float(pos.trough_price_sol_per_m) if pos.trough_price_sol_per_m > 0 else fp
        eff_peak = max(float(pos.peak_price_sol_per_m), float(pos.outer_peak_price))
        mae_pct = round(min(0.0, ((tp_low / fp) - 1.0) * 100.0), 2) if (fp > 0 and tp_low > 0) else 0.0
        peak_gain_pct = round(max(0.0, ((eff_peak / fp) - 1.0) * 100.0), 2) if (fp > 0 and eff_peak > 0) else 0.0
        return {
            "trough_price": tp_low,
            "mae_pct": mae_pct,
            "peak_gain_pct": peak_gain_pct,
            "fee_tip_sol": round(float(pos.fee_tip_sol), 6),
        }

    def bind_scope_guard(self, guard: Any) -> None:
        self._scope_guard = guard
        if guard is not None:
            for m in self.active_positions:
                guard.protect_mint(m)

    def update_graduation_flag(self, mint: str, is_graduated: bool) -> None:
        if is_graduated:
            if hasattr(self, "_graduated"):
                self._graduated.add(mint)  # type: ignore[attr-defined]
            if mint in self._closed_grad_flags:
                self._closed_grad_flags[mint] = True

    def _record_closed_ring(self, pos: PositionRecord, is_graduated: bool, max_mem: int) -> None:
        self.closed_positions.append(pos)
        self._closed_grad_flags[pos.mint] = is_graduated
        if (drop := len(self.closed_positions) - max_mem) > 0:
            for dp in self.closed_positions[:drop]:
                if dp.mint not in self.active_positions:
                    self._closed_grad_flags.pop(dp.mint, None)
            del self.closed_positions[:drop]

    def _record_cancelled_ring(self, pos: PositionRecord, max_mem: int) -> None:
        self.cancelled_buys.append(pos)
        if len(self.cancelled_buys) > max_mem:
            del self.cancelled_buys[: len(self.cancelled_buys) - max_mem]

    def _eval_outer_moonbag_price(self, pos: PositionRecord, price: float, now: int) -> None:
        fake = SimpleNamespace(outer_last_price_sol_per_m=price, outer_open_price_sol_per_m=pos.outer_open_price or price)
        self.exit_machine.evaluate_tick(pos, fake, TickUpdateResult(is_outer_pool_swap=True), 0, now)  # type: ignore[arg-type]

    def _track_missed_signal(self, mint: str, symbol: str, structure: str, branch: str, signal_price: float, reason: str) -> None:
        if signal_price <= 0 or mint in self._missed_signals or mint in self.active_positions:
            return
        sp = float(signal_price)
        self._missed_signals[mint] = {"mint": mint, "symbol": symbol, "structure": structure, "branch": branch, "signal_price": sp, "peak_price": sp, "last_price": sp, "reason": reason[:120], "created_ts": int(time.time())}
        self._missed_signals.move_to_end(mint)
        while len(self._missed_signals) > 300:
            self._missed_signals.popitem(last=False)

    def _update_missed_signal_tick(self, state: TokenLiveState, now_ts: int) -> None:
        if (rec := self._missed_signals.get(state.mint)) is None:
            return
        if (p := (state.outer_last_price_sol_per_m if state.is_outer_pool else state.last_price_sol_per_m)) > 0:
            rec["last_price"], rec["peak_price"] = p, max(rec["peak_price"], p)
        if now_ts - rec["created_ts"] >= 60:
            self._finalize_missed_signal(state.mint)

    def _finalize_missed_signal(self, mint: str) -> None:
        if (rec := self._missed_signals.pop(mint, None)) is None:
            return
        sp = rec["signal_price"]
        out = {"mint": mint, "symbol": rec["symbol"], "structure": rec["structure"], "branch": rec["branch"], "reason": rec["reason"], "peak_gain_60s_pct": round(((rec["peak_price"] / sp) - 1.0) * 100.0, 2) if sp > 0 else 0.0, "end_gain_60s_pct": round(((rec["last_price"] / sp) - 1.0) * 100.0, 2) if sp > 0 else 0.0}
        self._missed_outcomes.append(out)
        if self.audit is not None:
            self.audit.record_decision("MISSED_SIGNAL_OUTCOME", **out)

    def _track_post_exit(self, pos: PositionRecord, exit_ts: int = 0) -> None:
        ep, fp = float(pos.exit_price_sol_per_m), float(pos.fill_price_sol_per_m)
        if ep <= 0 or pos.mint in self.active_positions:
            return
        start_ts = int(exit_ts or pos.exit_ts or time.time())
        self._post_exit_signals[pos.mint] = {
            "mint": pos.mint,
            "symbol": pos.token_symbol,
            "structure": pos.structure,
            "branch": pos.branch,
            "exit_reason": pos.exit_reason or pos.state.value,
            "exit_note": pos.exit_note,
            "fill_price": fp,
            "exit_price": ep,
            "realized_pnl_pct": round(float(pos.realized_pnl_pct), 3),
            "peak_price": ep,
            "trough_price": ep,
            "last_price": ep,
            "created_ts": start_ts,
        }
        self._post_exit_signals.move_to_end(pos.mint)
        while len(self._post_exit_signals) > 300:
            self._post_exit_signals.popitem(last=False)

    def _update_post_exit_tick(self, state: TokenLiveState, now_ts: int) -> None:
        if (rec := self._post_exit_signals.get(state.mint)) is None:
            return
        if (p := (state.outer_last_price_sol_per_m if state.is_outer_pool else state.last_price_sol_per_m)) > 0:
            rec["last_price"] = p
            rec["peak_price"] = max(rec["peak_price"], p)
            rec["trough_price"] = min(rec["trough_price"], p)
        if now_ts > 0 and rec["created_ts"] > 0 and (now_ts - rec["created_ts"]) >= 60:
            self._finalize_post_exit(state.mint)

    def _finalize_post_exit(self, mint: str) -> None:
        if (rec := self._post_exit_signals.pop(mint, None)) is None:
            return
        ep, fp = rec["exit_price"], rec["fill_price"]
        post_peak = round(((rec["peak_price"] / ep) - 1.0) * 100.0, 2) if ep > 0 else 0.0
        post_trough = round(((rec["trough_price"] / ep) - 1.0) * 100.0, 2) if ep > 0 else 0.0
        post_end = round(((rec["last_price"] / ep) - 1.0) * 100.0, 2) if ep > 0 else 0.0
        regret = round(max(0.0, ((rec["peak_price"] - ep) / fp) * 100.0), 2) if fp > 0 else 0.0
        out = {
            "mint": mint,
            "symbol": rec["symbol"],
            "structure": rec["structure"],
            "branch": rec["branch"],
            "exit_reason": rec["exit_reason"],
            "exit_note": rec["exit_note"],
            "realized_pnl_pct": rec["realized_pnl_pct"],
            "post_exit_peak_60s_pct": post_peak,
            "post_exit_trough_60s_pct": post_trough,
            "post_exit_end_60s_pct": post_end,
            "shakeout_regret_pct": regret,
        }
        self._post_exit_outcomes.append(out)
        if self.audit is not None:
            self.audit.record_decision("POST_EXIT_OUTCOME", **out)

    def post_exit_summary(self) -> Dict[str, Any]:
        done, n_p = list(self._post_exit_outcomes), len(self._post_exit_outcomes)
        peaks = [float(x["post_exit_peak_60s_pct"]) for x in done]
        ends = [float(x["post_exit_end_60s_pct"]) for x in done]
        regrets = [float(x["shakeout_regret_pct"]) for x in done]
        shakeouts = sum(
            1
            for x in done
            if (float(x["realized_pnl_pct"]) <= 10.0 or "Breakeven ratchet" in str(x.get("exit_note") or ""))
            and float(x["post_exit_peak_60s_pct"]) >= 25.0
            and str(x["exit_reason"]).startswith(("EXIT_ALL_SL", "EXIT_ALL_TRAIL", "EXIT_ALL_TIMESTOP"))
        )
        return {
            "tracking_post_exit": len(self._post_exit_signals),
            "completed_post_exit": n_p,
            "mean_post_exit_peak_60s_pct": round(sum(peaks) / n_p, 2) if n_p else 0.0,
            "mean_post_exit_end_60s_pct": round(sum(ends) / n_p, 2) if n_p else 0.0,
            "mean_shakeout_regret_pct": round(sum(regrets) / n_p, 2) if n_p else 0.0,
            "sl_ratchet_shakeout_count": shakeouts,
        }

    def _sweep_missed_signals(self, pools: Optional[Dict[str, TokenLiveState]], fallback: Optional[Dict[str, TokenLiveState]], now: int) -> None:
        for m, rec in list(self._missed_signals.items()):
            if (st := (pools or {}).get(m) or (fallback or {}).get(m)) is not None:
                self._update_missed_signal_tick(st, now)
            elif now - rec["created_ts"] >= 60:
                self._finalize_missed_signal(m)
        for m, rec in list(self._post_exit_signals.items()):
            if (st := (pools or {}).get(m) or (fallback or {}).get(m)) is not None:
                self._update_post_exit_tick(st, max(now, int(st.last_event_ts or 0)))
            elif now - rec["created_ts"] >= 60:
                self._finalize_post_exit(m)

    def adverse_selection_summary(self) -> Dict[str, Any]:
        done, n_m = list(self._missed_outcomes), len(self._missed_outcomes)
        filled_mean = round(float(np.mean([p.realized_pnl_pct for p in self.closed_positions])), 2) if self.closed_positions else 0.0
        peaks, ends = [float(x["peak_gain_60s_pct"]) for x in done], [float(x["end_gain_60s_pct"]) for x in done]
        return {"tracking_missed": len(self._missed_signals), "completed_missed": n_m, "missed_mean_peak_60s_pct": round(sum(peaks) / n_m, 2) if n_m else 0.0, "missed_mean_end_60s_pct": round(sum(ends) / n_m, 2) if n_m else 0.0, "missed_winners_gt20_pct": round(sum(1 for v in peaks if v >= 20.0) / n_m * 100.0, 1) if n_m else 0.0, "filled_mean_ev_pct": filled_mean}

    def _check_exec_entry_filters(self, card: SignalCard, state: Optional[TokenLiveState], ecfg: Any) -> Tuple[bool, str, bool]:
        if ecfg is None:
            return True, "", False
        if state is not None:
            if getattr(ecfg, "reject_cashback_coins", False) and state.is_cashback: return False, "CASHBACK_COIN_V3_UNSUPPORTED", True
            if getattr(ecfg, "reject_mayhem_coins", False) and state.is_mayhem: return False, "MAYHEM_COIN", True
            if (mf := int(getattr(ecfg, "max_allowed_fee_bps", 0))) > 0 and state.fee_bps_total > mf: return False, f"HIGH_FEE_BPS:{state.fee_bps_total}", True
        if (ab := getattr(ecfg, "allowed_branches", ())) and card.branch not in ab: return False, f"BRANCH_DISABLED:{card.branch}", False
        if card.structure in ("S1", "S2") and not (float(getattr(ecfg, "live_s1_s2_curve_min_pct", 0.0)) <= card.curve_pct <= float(getattr(ecfg, "live_s1_s2_curve_max_pct", 100.0))):
            return False, f"CURVE_REGIME_OUTSIDE_BAND:{card.curve_pct:.1f}%", False
        return True, "", False

    def _validate_and_size_signal(self, card: SignalCard, state: Optional[TokenLiveState], ecfg: Any, risk: Any, open_count: int, open_exp: float, bal_sol: Optional[float], default_order_sol: float) -> Tuple[Optional[PositionRecord], str, bool]:
        ok_flt, rsn, is_proto = self._check_exec_entry_filters(card, state, ecfg)
        if not ok_flt:
            if not is_proto:
                self._track_missed_signal(card.mint, card.token_symbol, card.structure, card.branch, card.signal_price_sol_per_m, rsn)
                if self.audit is not None: self.audit.record_decision("ENTRY_REJECTED", mint=card.mint, symbol=card.token_symbol, structure=card.structure, branch=card.branch, reason=rsn, curve_pct=round(card.curve_pct, 2))
            return None, rsn, is_proto
        order_size = default_order_sol
        if risk is not None:
            dec = risk.check_entry(card, open_count, open_exp, bal_sol)
            if not dec.ok:
                self._track_missed_signal(card.mint, card.token_symbol, card.structure, card.branch, card.signal_price_sol_per_m, f"REJECTED:{dec.reason}")
                if self.audit is not None: self.audit.record_decision("ENTRY_REJECTED", mint=card.mint, symbol=card.token_symbol, structure=card.structure, branch=card.branch, reason=dec.reason, wallet_balance_sol=bal_sol, open_exposure_sol=open_exp)
                return None, dec.reason, False
            order_size = dec.order_sol
            risk.record_entry()
        pos = self.exit_machine.create_pending_position(card, order_sol=order_size)
        if state is not None and state.token_program: pos.token_program = state.token_program
        if ecfg is not None and (chase := float(getattr(ecfg, "max_entry_chase_pct", 0.0))) > 0:
            pos.max_buy_slippage_pct = min(pos.max_buy_slippage_pct, chase)
        return pos, "", False

    def _eval_exit_tick(self, pos: PositionRecord, state: TokenLiveState, tick_res: TickUpdateResult, slot: int, ts: int, ecfg: Any) -> Any:
        if ecfg is not None and getattr(ecfg, "cohort_exit_enabled", False):
            return self.exit_machine.evaluate_cohort_tick(pos, state, tick_res, slot, ts, offload_exit_ratio=float(getattr(ecfg, "cohort_offload_exit_ratio", 0.20)), outer_offload_exit_ratio=float(getattr(ecfg, "cohort_outer_offload_exit_ratio", 0.25)), derisk_gain_pct=float(getattr(ecfg, "cohort_derisk_gain_pct", 0.60)), derisk_sell_fraction=float(getattr(ecfg, "cohort_derisk_sell_fraction", 0.60)), catastrophe_sl_pct=float(getattr(ecfg, "cohort_catastrophe_sl_pct", 0.18)))
        return self.exit_machine.evaluate_tick(pos, state, tick_res, slot, ts)

    def _compute_pnl_metrics(self, net_sol_override: Optional[float] = None, net_decimals: int = 4) -> Dict[str, Any]:
        if not self.closed_positions:
            return {"win_rate_pct": 0.0, "grad_rate_pct": 0.0, "mean_ev_pct": 0.0, "median_ev_pct": 0.0, "profit_factor": 0.0, "total_net_sol": 0.0}
        arr = np.array([p.realized_pnl_pct for p in self.closed_positions], dtype=np.float64)
        wins, losses = arr[arr > 0], arr[arr <= 0]
        pf = float(wins.sum() / max(1e-6, abs(losses.sum()))) if len(wins) > 0 else 0.0
        grads = [1 if self._closed_grad_flags.get(p.mint, False) else 0 for p in self.closed_positions]
        net = net_sol_override if net_sol_override is not None else sum(p.realized_net_sol for p in self.closed_positions)
        return {"win_rate_pct": round(float((arr > 0).mean() * 100.0), 2), "grad_rate_pct": round(float(np.mean(grads) * 100.0), 2), "mean_ev_pct": round(float(arr.mean()), 3), "median_ev_pct": round(float(np.median(arr)), 3), "profit_factor": round(min(99.9, pf), 3), "total_net_sol": round(net, net_decimals)}
