"""Zero-Capital Shadow Paper Trader with Realistic 1-2 Slot Fill & JSONL Audit Ledger."""

from __future__ import annotations

from collections import OrderedDict, deque
from dataclasses import dataclass, field
from pathlib import Path
import time
from types import SimpleNamespace
from typing import Any, Awaitable, Callable, Deque, Dict, List, Optional

import numpy as np
import orjson

from pump_aegis.config import StrategyConfig
from pump_aegis.models import (
    PositionLifecycleState,
    PositionRecord,
    SignalCard,
)
from pump_aegis.state.token_live_state import TickUpdateResult, TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine


@dataclass(slots=True)
class _PendingFillTracker:
    pos: PositionRecord
    swaps_seen_after_signal: int = 0
    accum_prices: List[float] = field(default_factory=list)
    created_mono: float = field(default_factory=time.monotonic)
    holder_check_done: bool = True
    holder_check_ok: bool = True
    holder_check_reason: str = ""


class ShadowPaperTrader:
    """Simulates realistic live Auto-Bot execution (1-2 slots OR +3 swaps fill, 2% round-trip fee)."""

    _MAX_CLOSED_MEM = 1000
    _MAX_CANCELLED_MEM = 500

    def __init__(
        self,
        cfg: StrategyConfig,
        exit_machine: ExitStateMachine,
        order_sol: float = 0.25,
        ledger_path: str | Path | None = None,
        enforce_buy_slippage_guard: bool = True,
        initial_balance_sol: Optional[float] = None,
        risk: Optional[Any] = None,
        audit: Optional[Any] = None,
        live_pending_timeout_slots: Optional[int] = None,
        active_fill_after_sec: float = 1.2,
        exec_cfg: Optional[Any] = None,
        sender_cfg: Optional[Any] = None,
        holder_check_fn: Optional[Callable[..., Awaitable[Any]]] = None,
    ) -> None:
        self.cfg = cfg
        self.exit_machine = exit_machine
        self.order_sol = order_sol
        self.enforce_buy_slippage_guard = enforce_buy_slippage_guard
        self.initial_balance_sol = initial_balance_sol
        self.risk = risk
        self.audit = audit
        self.live_pending_timeout_slots = live_pending_timeout_slots
        self.active_fill_after_sec = max(0.4, float(active_fill_after_sec))
        self.exec_cfg = exec_cfg
        self.sender_cfg = sender_cfg
        self.holder_check_fn = holder_check_fn
        self._last_amm_poll_mono: float = 0.0
        self._last_prices: Dict[str, float] = {}
        self._last_v_sol_ui: Dict[str, float] = {}
        self._last_fee_bps: Dict[str, int] = {}
        self._pending_emergency_notes: Dict[str, str] = {}
        self._missed_signals: "OrderedDict[str, Dict[str, Any]]" = OrderedDict()
        self._missed_outcomes: Deque[Dict[str, Any]] = deque(maxlen=500)
        self.pre_buy_holder_blocks: int = 0
        self._cum_realized_net_sol: float = 0.0
        self.ledger_path = Path(ledger_path) if ledger_path else None
        if self.ledger_path is not None:
            self.ledger_path.parent.mkdir(parents=True, exist_ok=True)

        self._pending_buys: Dict[str, _PendingFillTracker] = {}
        self.active_positions: Dict[str, PositionRecord] = {}
        self.closed_positions: List[PositionRecord] = []
        self.cancelled_buys: List[PositionRecord] = []
        self._closed_grad_flags: Dict[str, bool] = {}
        if self.ledger_path is not None and self.ledger_path.exists():
            try:
                all_lines = self.ledger_path.read_bytes().splitlines()
                for raw_line in all_lines:
                    if not raw_line.strip():
                        continue
                    obj = orjson.loads(raw_line)
                    self._cum_realized_net_sol += float(obj.get("realized_net_sol") or 0.0)
                for raw_line in all_lines[-self._MAX_CLOSED_MEM :]:
                    if not raw_line.strip():
                        continue
                    obj = orjson.loads(raw_line)
                    rec = PositionRecord.from_dict(obj)
                    self.closed_positions.append(rec)
                    self._closed_grad_flags[rec.mint] = bool(obj.get("is_graduated", False))
            except Exception:
                pass

    def open_exposure_sol(self) -> float:
        act = sum(p.order_sol * p.remaining_fraction for p in self.active_positions.values())
        pend = sum(t.pos.order_sol for t in self._pending_buys.values())
        return round(act + pend, 6)

    @property
    def wallet_balance_sol(self) -> Optional[float]:
        if self.initial_balance_sol is None:
            return None
        return round(max(0.0, self.initial_balance_sol + self._cum_realized_net_sol - self.open_exposure_sol()), 6)

    def _trim_cancelled(self) -> None:
        if len(self.cancelled_buys) > self._MAX_CANCELLED_MEM:
            del self.cancelled_buys[: len(self.cancelled_buys) - self._MAX_CANCELLED_MEM]

    def _apply_live_friction(self, pos: PositionRecord) -> None:
        """Deduct realistic Creator Fee delta + Jito/Helius tips + priority fees in live-stream shadow mode."""
        if self.initial_balance_sol is None or (self.exec_cfg is None and self.sender_cfg is None) or pos.order_sol <= 0:
            return
        ecfg = self.exec_cfg
        scfg = self.sender_cfg
        # 1. Extra fee beyond base 100 bps/leg already modeled in ExitStateMachine (e.g. +25 bps/leg = +0.50% round-trip)
        default_bps = int(getattr(ecfg, "default_total_fee_bps", 125)) if ecfg is not None else 125
        fee_bps = self._last_fee_bps.get(pos.mint, 0) or default_bps
        extra_fee_rate = max(0.0, 2.0 * (fee_bps - 100) / 10_000.0)
        extra_fee_sol = pos.order_sol * extra_fee_rate

        # 2. Priority fees + Jito/Helius tips (with urgent 5x tip on SL/Emergency exits)
        is_urgent = (pos.exit_reason or "").startswith(("EXIT_ALL_SL", "EXIT_ALL_EMERGENCY", "EXIT_ALL_DANGER_94"))
        buy_prio = int(getattr(ecfg, "buy_priority_fee_lamports", 100_000)) if ecfg is not None else 100_000
        sell_prio = int(self.cfg.exit.priority_fee_escalation_lamports[1 if is_urgent else 0])
        buy_tip = int(getattr(scfg, "buy_tip_lamports", 100_000)) if scfg is not None else 100_000
        base_sell_tip = int(getattr(scfg, "sell_tip_lamports", 100_000)) if scfg is not None else 100_000
        urg_mult = float(getattr(scfg, "urgent_tip_multiplier", 5.0)) if scfg is not None else 5.0
        max_bps = int(getattr(scfg, "max_tip_bps_of_order", 150)) if scfg is not None else 150
        notional_lam = int(round(pos.order_sol * 1e9))
        if max_bps > 0 and notional_lam > 0:
            buy_tip = min(buy_tip, max(1_000, notional_lam * max_bps // 10_000))
            if not is_urgent:
                base_sell_tip = min(base_sell_tip, max(1_000, notional_lam * max_bps // 10_000))
        sell_tip = int(base_sell_tip * (urg_mult if is_urgent else 1.0))
        fixed_gas_tip_sol = (buy_prio + sell_prio + buy_tip + sell_tip) / 1e9

        # 3. Self sell curve price impact (inner-curve exits push price down by ~order_sol / v_sol)
        v_sol = self._last_v_sol_ui.get(pos.mint, 38.0)
        sell_impact_sol = (pos.order_sol * (pos.order_sol / max(30.0, v_sol))) if pos.outer_open_price <= 0 else 0.0

        total_extra_drag_sol = extra_fee_sol + fixed_gas_tip_sol + sell_impact_sol
        pos.realized_net_sol = round(float(pos.realized_net_sol) - total_extra_drag_sol, 6)
        pos.realized_pnl_pct = round((pos.realized_net_sol / pos.order_sol) * 100.0, 3)

    def _track_missed_signal(
        self,
        mint: str,
        symbol: str,
        structure: str,
        branch: str,
        signal_price: float,
        reason: str,
    ) -> None:
        if signal_price <= 0 or mint in self._missed_signals or mint in self.active_positions:
            return
        self._missed_signals[mint] = {
            "mint": mint,
            "symbol": symbol,
            "structure": structure,
            "branch": branch,
            "signal_price": float(signal_price),
            "peak_price": float(signal_price),
            "last_price": float(signal_price),
            "reason": reason[:120],
            "created_ts": int(time.time()),
        }
        self._missed_signals.move_to_end(mint)
        while len(self._missed_signals) > 300:
            self._missed_signals.popitem(last=False)

    def _update_missed_signal_tick(self, state: TokenLiveState, now_ts: int) -> None:
        rec = self._missed_signals.get(state.mint)
        if rec is None:
            return
        p = state.outer_last_price_sol_per_m if state.is_outer_pool else state.last_price_sol_per_m
        if p > 0:
            rec["last_price"] = p
            if p > rec["peak_price"]:
                rec["peak_price"] = p
        if now_ts - rec["created_ts"] >= 60:
            self._finalize_missed_signal(state.mint)

    def _finalize_missed_signal(self, mint: str) -> None:
        rec = self._missed_signals.pop(mint, None)
        if rec is None:
            return
        sp = rec["signal_price"]
        peak_pct = round(((rec["peak_price"] / sp) - 1.0) * 100.0, 2) if sp > 0 else 0.0
        end_pct = round(((rec["last_price"] / sp) - 1.0) * 100.0, 2) if sp > 0 else 0.0
        out = {
            "mint": mint,
            "symbol": rec["symbol"],
            "structure": rec["structure"],
            "branch": rec["branch"],
            "reason": rec["reason"],
            "peak_gain_60s_pct": peak_pct,
            "end_gain_60s_pct": end_pct,
        }
        self._missed_outcomes.append(out)
        if self.audit is not None:
            self.audit.record_decision("MISSED_SIGNAL_OUTCOME", **out)

    def adverse_selection_summary(self) -> Dict[str, Any]:
        done = list(self._missed_outcomes)
        n_m = len(done)
        filled_mean = (
            round(float(np.mean([p.realized_pnl_pct for p in self.closed_positions])), 2)
            if self.closed_positions
            else 0.0
        )
        if n_m == 0:
            return {
                "tracking_missed": len(self._missed_signals),
                "completed_missed": 0,
                "missed_mean_peak_60s_pct": 0.0,
                "missed_mean_end_60s_pct": 0.0,
                "missed_winners_gt20_pct": 0.0,
                "filled_mean_ev_pct": filled_mean,
            }
        peaks = [float(x["peak_gain_60s_pct"]) for x in done]
        ends = [float(x["end_gain_60s_pct"]) for x in done]
        gt20 = sum(1 for v in peaks if v >= 20.0)
        return {
            "tracking_missed": len(self._missed_signals),
            "completed_missed": n_m,
            "missed_mean_peak_60s_pct": round(sum(peaks) / n_m, 2),
            "missed_mean_end_60s_pct": round(sum(ends) / n_m, 2),
            "missed_winners_gt20_pct": round(gt20 / n_m * 100.0, 1),
            "filled_mean_ev_pct": filled_mean,
        }

    def _on_closed(self, pos: PositionRecord, is_graduated: bool) -> None:
        self._apply_live_friction(pos)
        self._last_prices.pop(pos.mint, None)
        self._last_v_sol_ui.pop(pos.mint, None)
        self._last_fee_bps.pop(pos.mint, None)
        self._pending_emergency_notes.pop(pos.mint, None)
        self._cum_realized_net_sol += float(pos.realized_net_sol)
        self.closed_positions.append(pos)
        self._closed_grad_flags[pos.mint] = is_graduated
        if len(self.closed_positions) > self._MAX_CLOSED_MEM:
            evicted = self.closed_positions[: len(self.closed_positions) - self._MAX_CLOSED_MEM]
            del self.closed_positions[: len(self.closed_positions) - self._MAX_CLOSED_MEM]
            for old_p in evicted:
                if old_p.mint not in self.active_positions:
                    self._closed_grad_flags.pop(old_p.mint, None)
        self._append_ledger(pos, is_graduated)
        if self.risk is not None:
            self.risk.record_trade_result(pos.realized_net_sol)
        if self.audit is not None:
            hold_sec = max(0, int(pos.exit_ts - pos.fill_ts)) if (pos.exit_ts and pos.fill_ts) else 0
            peak_gain_pct = (
                round(((pos.peak_price_sol_per_m / pos.fill_price_sol_per_m) - 1.0) * 100.0, 2)
                if pos.fill_price_sol_per_m > 0 and pos.peak_price_sol_per_m > 0
                else 0.0
            )
            outer_peak_mult = (
                round(pos.outer_peak_price / pos.outer_open_price, 3)
                if pos.outer_open_price > 0 and pos.outer_peak_price > 0
                else 0.0
            )
            self.audit.record_decision(
                "POSITION_CLOSED",
                mint=pos.mint,
                symbol=pos.token_symbol,
                structure=pos.structure,
                branch=pos.branch,
                order_sol=pos.order_sol,
                fill_price=pos.fill_price_sol_per_m,
                peak_price=pos.peak_price_sol_per_m,
                peak_gain_pct=peak_gain_pct,
                outer_peak_mult=outer_peak_mult,
                exit_price=pos.exit_price_sol_per_m,
                exit_reason=pos.exit_reason or pos.state.value,
                hold_sec=hold_sec,
                realized_pnl_pct=round(pos.realized_pnl_pct, 3),
                realized_net_sol=round(pos.realized_net_sol, 6),
                is_graduated=is_graduated,
                wallet_balance_sol=self.wallet_balance_sol,
            )

    def on_bot_signal(self, card: SignalCard, state: Optional[TokenLiveState] = None) -> Optional[PositionRecord]:
        if card.mint in self._pending_buys or card.mint in self.active_positions:
            return None
        ecfg = self.exec_cfg
        if state is not None and ecfg is not None:
            if getattr(ecfg, "reject_cashback_coins", False) and state.is_cashback:
                return None
            if getattr(ecfg, "reject_mayhem_coins", False) and state.is_mayhem:
                return None
            max_fee = int(getattr(ecfg, "max_allowed_fee_bps", 0))
            if max_fee > 0 and state.fee_bps_total > max_fee:
                return None
        if ecfg is not None:
            allowed_br = getattr(ecfg, "allowed_branches", ())
            if allowed_br and card.branch not in allowed_br:
                reason = f"BRANCH_DISABLED:{card.branch}"
                self._track_missed_signal(
                    card.mint, card.token_symbol, card.structure, card.branch, card.signal_price_sol_per_m, reason
                )
                if self.audit is not None:
                    self.audit.record_decision(
                        "ENTRY_REJECTED",
                        mint=card.mint,
                        symbol=card.token_symbol,
                        structure=card.structure,
                        branch=card.branch,
                        reason=reason,
                    )
                return None
        if ecfg is not None and card.structure in ("S1", "S2"):
            c_min = float(getattr(ecfg, "live_s1_s2_curve_min_pct", 0.0))
            c_max = float(getattr(ecfg, "live_s1_s2_curve_max_pct", 100.0))
            if card.curve_pct < c_min or card.curve_pct > c_max:
                reason = f"CURVE_REGIME_OUTSIDE_BAND:{card.curve_pct:.1f}%"
                self._track_missed_signal(
                    card.mint, card.token_symbol, card.structure, card.branch, card.signal_price_sol_per_m, reason
                )
                if self.audit is not None:
                    self.audit.record_decision(
                        "ENTRY_REJECTED",
                        mint=card.mint,
                        symbol=card.token_symbol,
                        structure=card.structure,
                        branch=card.branch,
                        reason=reason,
                        curve_pct=round(card.curve_pct, 2),
                    )
                return None
        order_size = self.order_sol
        if self.risk is not None:
            dec = self.risk.check_entry(
                card=card,
                open_positions=len(self.active_positions) + len(self._pending_buys),
                open_exposure_sol=self.open_exposure_sol(),
                wallet_balance_sol=self.wallet_balance_sol,
            )
            if not dec.ok:
                self._track_missed_signal(
                    card.mint, card.token_symbol, card.structure, card.branch, card.signal_price_sol_per_m, f"REJECTED:{dec.reason}"
                )
                if self.audit is not None:
                    self.audit.record_decision(
                        "ENTRY_REJECTED",
                        mint=card.mint,
                        symbol=card.token_symbol,
                        structure=card.structure,
                        branch=card.branch,
                        reason=dec.reason,
                        wallet_balance_sol=self.wallet_balance_sol,
                        open_exposure_sol=self.open_exposure_sol(),
                    )
                return None
            order_size = dec.order_sol
            self.risk.record_entry()
        pos = self.exit_machine.create_pending_position(card, order_sol=order_size)
        if state is not None and state.token_program:
            pos.token_program = state.token_program
        if ecfg is not None and float(getattr(ecfg, "max_entry_chase_pct", 0.0)) > 0:
            pos.max_buy_slippage_pct = min(pos.max_buy_slippage_pct, float(ecfg.max_entry_chase_pct))
        tracker = _PendingFillTracker(pos=pos)
        if self.holder_check_fn is not None and (ecfg is None or getattr(ecfg, "pre_buy_holder_check", True)):
            import asyncio

            try:
                loop = asyncio.get_running_loop()
                tracker.holder_check_done = False
                obs_ui = dict(state.wallet_cum_bought_tokens) if state is not None else None
                has_gen = bool(state.has_genesis_mint) if state is not None else False
                tok_prog = state.token_program if state is not None else ""

                async def _run_hcheck() -> None:
                    try:
                        ok_h, rsn_h, _ = await self.holder_check_fn(  # type: ignore[misc]
                            card.mint,
                            tok_prog,
                            observed_buyer_ui=obs_ui,
                            has_genesis=has_gen,
                            max_top10_pct=float(getattr(ecfg, "pre_buy_max_top10_pct", 45.0)),
                            stealth_min_pct=float(getattr(ecfg, "pre_buy_stealth_min_pct", 1.5)),
                            timeout_sec=float(getattr(ecfg, "pre_buy_holder_check_timeout_sec", 1.0)),
                        )
                        tracker.holder_check_ok = bool(ok_h)
                        tracker.holder_check_reason = str(rsn_h or "")
                    except Exception:  # noqa: BLE001
                        tracker.holder_check_ok = True
                    finally:
                        tracker.holder_check_done = True

                loop.create_task(_run_hcheck(), name=f"shadow-hchk:{card.mint[:8]}")
            except RuntimeError:
                tracker.holder_check_done = True
        self._pending_buys[card.mint] = tracker
        self._pending_emergency_notes.pop(card.mint, None)
        if state is not None and state.last_price_sol_per_m > 0:
            self._last_prices[card.mint] = state.last_price_sol_per_m
        if self.audit is not None:
            self.audit.record_decision(
                "PENDING_BUY_CREATED",
                mint=card.mint,
                symbol=card.token_symbol,
                structure=card.structure,
                branch=card.branch,
                order_sol=order_size,
                signal_slot=card.slot,
                signal_price=card.signal_price_sol_per_m,
                max_buy_slippage_pct=pos.max_buy_slippage_pct,
            )
        return pos

    def on_tick(
        self,
        state: TokenLiveState,
        tick_res: TickUpdateResult,
        slot: int,
        block_time: int,
    ) -> Optional[PositionRecord]:
        """Advance pending buy fills and active position exits causally on every tick."""
        mint = state.mint
        if mint in self._missed_signals:
            self._update_missed_signal_tick(state, block_time or int(time.time()))
        tracker = self._pending_buys.get(mint)
        pos_active = self.active_positions.get(mint)
        if tracker is None and pos_active is None:
            return None
        if state.last_price_sol_per_m > 0:
            self._last_prices[mint] = state.last_price_sol_per_m
        if state.last_v_sol_lamports > 0:
            self._last_v_sol_ui[mint] = state.last_v_sol_lamports / 1e9
        if state.fee_bps_total > 0:
            self._last_fee_bps[mint] = state.fee_bps_total

        # Latch 0ms insider sell / zero-buy dump while buy is still pending confirmation!
        if tracker is not None and self.cfg.exit.insider_emergency_exit_on_first_sell and (
            tick_res.insider_sell_just_fired or tick_res.zero_buy_dump_just_fired
        ):
            self._pending_emergency_notes[mint] = "0ms insider sell / zero-buy dump during pending buy"

        # 1. Advance PENDING_BUY realistic 1-2 slot / +3 trade fill (or live_pending_timeout_slots = 5 ~ 2.0s on live stream)
        if tracker is not None and tick_res.is_valid_inner_swap and state.last_price_sol_per_m > 0:
            pos = tracker.pos
            tracker.swaps_seen_after_signal += 1
            slot_diff = slot - pos.signal_slot

            if (slot_diff >= 1 or tracker.swaps_seen_after_signal >= 3) and tracker.holder_check_done:
                if not tracker.holder_check_ok:
                    self.pre_buy_holder_blocks += 1
                    pos.state = PositionLifecycleState.IDLE
                    pos.exit_reason = tracker.holder_check_reason or "PRE_BUY_HOLDER_BLOCKED"
                    del self._pending_buys[mint]
                    self._last_prices.pop(mint, None)
                    self._pending_emergency_notes.pop(mint, None)
                    self.cancelled_buys.append(pos)
                    self._trim_cancelled()
                    self._track_missed_signal(mint, pos.token_symbol, pos.structure, pos.branch, pos.signal_price_sol_per_m, pos.exit_reason)
                    if self.audit is not None:
                        self.audit.record_decision(
                            "BUY_CANCELLED",
                            mint=mint,
                            symbol=pos.token_symbol,
                            structure=pos.structure,
                            branch=pos.branch,
                            slot_lag=slot_diff,
                            signal_price=pos.signal_price_sol_per_m,
                            candidate_price=state.last_price_sol_per_m,
                            slippage_pct=0.0,
                            reason=pos.exit_reason,
                        )
                    return pos
                v_sol_ui = (state.last_v_sol_lamports / 1e9) if state.last_v_sol_lamports > 0 else 38.0
                # Include realistic self-buy curve price impact in live-stream shadow mode
                impact_mult = (1.0 + (pos.order_sol / max(30.0, v_sol_ui))) if self.initial_balance_sol is not None else 1.0
                fill_p = state.last_price_sol_per_m * impact_mult
                slip_pct = ((fill_p / pos.signal_price_sol_per_m) - 1.0) * 100.0 if pos.signal_price_sol_per_m > 0 else 0.0
                if self.enforce_buy_slippage_guard:
                    timeout_slots = (
                        self.live_pending_timeout_slots
                        if self.live_pending_timeout_slots is not None
                        else self.cfg.exit.pending_buy_timeout_slots
                    )
                    max_p = pos.signal_price_sol_per_m * (1.0 + pos.max_buy_slippage_pct)
                    neg_cap = float(getattr(self.exec_cfg, "max_negative_buy_slippage_pct", 0.0)) if self.exec_cfg is not None else 0.0
                    min_p = pos.signal_price_sol_per_m * (1.0 - neg_cap) if neg_cap > 0 else 0.0
                    timed_out = slot_diff > timeout_slots
                    slipped = fill_p > max_p
                    broken_down = min_p > 0 and state.last_price_sol_per_m < min_p
                    if timed_out or slipped or broken_down:
                        pos.state = PositionLifecycleState.IDLE
                        if broken_down:
                            raw_drop = ((state.last_price_sol_per_m / pos.signal_price_sol_per_m) - 1.0) * 100.0
                            pos.exit_reason = f"BUY_CANCELLED_MOMENTUM_BROKEN ({raw_drop:.2f}%)"
                        elif timed_out:
                            pos.exit_reason = f"BUY_CANCELLED_TIMEOUT_{timeout_slots}_SLOTS"
                        else:
                            pos.exit_reason = f"BUY_CANCELLED_SLIPPAGE_EXCEEDED ({fill_p:.5f} > {max_p:.5f})"
                        del self._pending_buys[mint]
                        self._last_prices.pop(mint, None)
                        self._pending_emergency_notes.pop(mint, None)
                        self.cancelled_buys.append(pos)
                        self._trim_cancelled()
                        self._track_missed_signal(mint, pos.token_symbol, pos.structure, pos.branch, pos.signal_price_sol_per_m, pos.exit_reason)
                        if self.audit is not None:
                            self.audit.record_decision(
                                "BUY_CANCELLED",
                                mint=mint,
                                symbol=pos.token_symbol,
                                structure=pos.structure,
                                branch=pos.branch,
                                slot_lag=slot_diff,
                                signal_price=pos.signal_price_sol_per_m,
                                candidate_price=fill_p,
                                slippage_pct=round(slip_pct, 2),
                                reason=pos.exit_reason,
                            )
                        return pos
                self.exit_machine.confirm_buy_fill(pos, fill_slot=slot, fill_ts=block_time, fill_price_sol_per_m=fill_p)
                pos.anchor_cohort_init = state.snapshot_anchor_cohort(
                    min_whale_sol=float(getattr(self.exec_cfg, "cohort_min_whale_sol", 1.0)) if self.exec_cfg is not None else 1.0
                )
                del self._pending_buys[mint]
                self.active_positions[mint] = pos
                latched = self._pending_emergency_notes.pop(mint, None)
                if latched is not None:
                    self.exit_machine._issue_exit(
                        pos=pos,
                        reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                        sell_fraction=pos.remaining_fraction,
                        slot=slot,
                        ts=block_time,
                        price=fill_p,
                        urgent=True,
                        note=latched,
                    )
                if self.audit is not None:
                    self.audit.record_decision(
                        "BUY_FILLED",
                        mint=mint,
                        symbol=pos.token_symbol,
                        structure=pos.structure,
                        branch=pos.branch,
                        order_sol=pos.order_sol,
                        fill_slot=slot,
                        slot_lag=slot_diff,
                        signal_price=pos.signal_price_sol_per_m,
                        fill_price=fill_p,
                        entry_slippage_pct=round(slip_pct, 2),
                    )
                return None

        # 2. Manage active position & settle pending exit on the NEXT tradeable tick (zero lookahead!)
        if pos_active is None:
            return None

        if pos_active.pending_exit is not None:
            can_fill_inner = (not state.is_outer_pool) and tick_res.is_valid_inner_swap and state.last_price_sol_per_m > 0
            can_fill_outer = state.is_outer_pool and tick_res.is_outer_pool_swap and state.outer_last_price_sol_per_m > 0
            if can_fill_inner or can_fill_outer:
                fill_exit_p = state.outer_last_price_sol_per_m if can_fill_outer else state.last_price_sol_per_m
                self.exit_machine.confirm_exit_fill(pos_active, exit_slot=slot, exit_ts=block_time, exit_price_sol_per_m=fill_exit_p)
                if pos_active.state == PositionLifecycleState.CLOSED:
                    del self.active_positions[mint]
                    self._on_closed(pos_active, state.is_graduated)
                    return pos_active
            else:
                self.exit_machine.escalate_if_stuck(pos_active, slot)
            return None

        if self.exec_cfg is not None and getattr(self.exec_cfg, "cohort_exit_enabled", False):
            self.exit_machine.evaluate_cohort_tick(
                pos_active,
                state,
                tick_res,
                slot,
                block_time,
                offload_exit_ratio=float(getattr(self.exec_cfg, "cohort_offload_exit_ratio", 0.20)),
                outer_offload_exit_ratio=float(getattr(self.exec_cfg, "cohort_outer_offload_exit_ratio", 0.25)),
                derisk_gain_pct=float(getattr(self.exec_cfg, "cohort_derisk_gain_pct", 0.60)),
                derisk_sell_fraction=float(getattr(self.exec_cfg, "cohort_derisk_sell_fraction", 0.60)),
                catastrophe_sl_pct=float(getattr(self.exec_cfg, "cohort_catastrophe_sl_pct", 0.18)),
            )
        else:
            self.exit_machine.evaluate_tick(pos_active, state, tick_res, slot, block_time)
        return None

    def force_settle_dormant_pool(self, state: TokenLiveState) -> Optional[PositionRecord]:
        """Settle any remaining open position at final pool price when a pool archives."""
        mint = state.mint
        if mint in self._pending_buys:
            p = self._pending_buys.pop(mint).pos
            self._last_prices.pop(mint, None)
            self._pending_emergency_notes.pop(mint, None)
            p.state = PositionLifecycleState.IDLE
            p.exit_reason = "POOL_DORMANT_UNFILLED"
            self.cancelled_buys.append(p)
            self._trim_cancelled()
            if self.audit is not None:
                self.audit.record_decision(
                    "BUY_CANCELLED",
                    mint=mint,
                    symbol=p.token_symbol,
                    structure=p.structure,
                    branch=p.branch,
                    reason="POOL_DORMANT_UNFILLED",
                )

        existing = self.active_positions.get(mint)
        if existing is None:
            return None
        # In live shadow mode (`initial_balance_sol` set), NEVER prematurely close an outer 40% moonbag when the
        # inner bonding curve archives after 15m of silence — outer trades happen on PumpSwap AMM (`maintenance_once`)!
        if self.initial_balance_sol is not None and existing.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG:
            return None

        pos = self.active_positions.pop(mint)

        last_p = (
            state.outer_last_price_sol_per_m
            if (state.is_outer_pool and state.outer_last_price_sol_per_m > 0)
            else state.last_price_sol_per_m
        )
        if pos.pending_exit is None:
            pos.state = PositionLifecycleState.EXIT_ALL_TIMESTOP
        self.exit_machine.confirm_exit_fill(
            pos,
            exit_slot=state.last_event_slot,
            exit_ts=state.last_event_ts,
            exit_price_sol_per_m=max(1e-9, last_p),
        )
        self._on_closed(pos, state.is_graduated)
        return pos

    async def maintenance_once(
        self,
        engine_pools: Dict[str, TokenLiveState],
        amm_price_fn: Optional[Callable[[str], Any]] = None,
        amm_poll_interval_sec: float = 0.0,
        cohort_poll_fn: Optional[Callable[[str, str, Dict[str, float]], Any]] = None,
    ) -> List[PositionRecord]:
        """Actively settle quiet-pool pending buys, poll PumpSwap AMM moonbags, and enforce stale time-stops."""
        now = int(time.time())
        now_mono = time.monotonic()
        updated_out: List[PositionRecord] = []
        for m_miss, rec in list(self._missed_signals.items()):
            st_m = engine_pools.get(m_miss)
            if st_m is not None:
                self._update_missed_signal_tick(st_m, now)
            elif now - rec["created_ts"] >= 60:
                self._finalize_missed_signal(m_miss)

        # 1. Active curve-impact buy fill in live shadow mode when a pool goes quiet >= active_fill_after_sec (~3 slots):
        #    mirrors real Jito/RPC order submission instead of waiting passively for another trader and timing out.
        if self.initial_balance_sol is not None and self._pending_buys:
            for mint, tracker in list(self._pending_buys.items()):
                if (now_mono - tracker.created_mono) < self.active_fill_after_sec or not tracker.holder_check_done:
                    continue
                pos = tracker.pos
                if not tracker.holder_check_ok:
                    self.pre_buy_holder_blocks += 1
                    pos.state = PositionLifecycleState.IDLE
                    pos.exit_reason = tracker.holder_check_reason or "PRE_BUY_HOLDER_BLOCKED"
                    self._pending_buys.pop(mint, None)
                    self._last_prices.pop(mint, None)
                    self._pending_emergency_notes.pop(mint, None)
                    self.cancelled_buys.append(pos)
                    self._trim_cancelled()
                    self._track_missed_signal(mint, pos.token_symbol, pos.structure, pos.branch, pos.signal_price_sol_per_m, pos.exit_reason)
                    if self.audit is not None:
                        self.audit.record_decision(
                            "BUY_CANCELLED",
                            mint=mint,
                            symbol=pos.token_symbol,
                            structure=pos.structure,
                            branch=pos.branch,
                            slot_lag=2,
                            signal_price=pos.signal_price_sol_per_m,
                            candidate_price=0.0,
                            slippage_pct=0.0,
                            reason=pos.exit_reason,
                        )
                    updated_out.append(pos)
                    continue
                st = engine_pools.get(mint)
                if st is None or st.is_outer_pool:
                    pos.state = PositionLifecycleState.IDLE
                    pos.exit_reason = "BUY_CANCELLED_POOL_GRADUATED_OR_MISSING"
                    self._pending_buys.pop(mint, None)
                    self._last_prices.pop(mint, None)
                    self._pending_emergency_notes.pop(mint, None)
                    self.cancelled_buys.append(pos)
                    self._trim_cancelled()
                    if self.audit is not None:
                        self.audit.record_decision(
                            "BUY_CANCELLED",
                            mint=mint,
                            symbol=pos.token_symbol,
                            structure=pos.structure,
                            branch=pos.branch,
                            slot_lag=0,
                            signal_price=pos.signal_price_sol_per_m,
                            candidate_price=0.0,
                            slippage_pct=0.0,
                            reason=pos.exit_reason,
                        )
                    updated_out.append(pos)
                    continue

                base_p = st.last_price_sol_per_m if st.last_price_sol_per_m > 0 else pos.signal_price_sol_per_m
                v_sol_ui = (st.last_v_sol_lamports / 1_000_000_000.0) if st.last_v_sol_lamports > 0 else 38.0
                fill_p = base_p * (1.0 + (pos.order_sol / max(30.0, v_sol_ui)))
                slip_pct = ((fill_p / pos.signal_price_sol_per_m) - 1.0) * 100.0 if pos.signal_price_sol_per_m > 0 else 0.0
                max_p = pos.signal_price_sol_per_m * (1.0 + pos.max_buy_slippage_pct)
                neg_cap = float(getattr(self.exec_cfg, "max_negative_buy_slippage_pct", 0.0)) if self.exec_cfg is not None else 0.0
                min_p = pos.signal_price_sol_per_m * (1.0 - neg_cap) if neg_cap > 0 else 0.0
                broken_down = min_p > 0 and base_p < min_p
                if self.enforce_buy_slippage_guard and (fill_p > max_p or broken_down):
                    pos.state = PositionLifecycleState.IDLE
                    if broken_down:
                        raw_drop = ((base_p / pos.signal_price_sol_per_m) - 1.0) * 100.0
                        pos.exit_reason = f"BUY_CANCELLED_MOMENTUM_BROKEN ({raw_drop:.2f}%)"
                    else:
                        pos.exit_reason = f"BUY_CANCELLED_SLIPPAGE_EXCEEDED ({fill_p:.5f} > {max_p:.5f})"
                    self._pending_buys.pop(mint, None)
                    self._last_prices.pop(mint, None)
                    self._pending_emergency_notes.pop(mint, None)
                    self.cancelled_buys.append(pos)
                    self._trim_cancelled()
                    self._track_missed_signal(mint, pos.token_symbol, pos.structure, pos.branch, pos.signal_price_sol_per_m, pos.exit_reason)
                    if self.audit is not None:
                        self.audit.record_decision(
                            "BUY_CANCELLED",
                            mint=mint,
                            symbol=pos.token_symbol,
                            structure=pos.structure,
                            branch=pos.branch,
                            slot_lag=max(2, st.last_event_slot - pos.signal_slot),
                            signal_price=pos.signal_price_sol_per_m,
                            candidate_price=fill_p,
                            slippage_pct=round(slip_pct, 2),
                            reason=pos.exit_reason,
                        )
                    updated_out.append(pos)
                    continue

                fill_slot = max(pos.signal_slot + 2, st.last_event_slot)
                self.exit_machine.confirm_buy_fill(pos, fill_slot=fill_slot, fill_ts=now, fill_price_sol_per_m=fill_p)
                pos.anchor_cohort_init = st.snapshot_anchor_cohort(
                    min_whale_sol=float(getattr(self.exec_cfg, "cohort_min_whale_sol", 1.0)) if self.exec_cfg is not None else 1.0
                )
                self._pending_buys.pop(mint, None)
                self.active_positions[mint] = pos
                self._last_prices[mint] = fill_p
                latched = self._pending_emergency_notes.pop(mint, None)
                if latched is not None:
                    self.exit_machine._issue_exit(
                        pos=pos,
                        reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                        sell_fraction=pos.remaining_fraction,
                        slot=fill_slot,
                        ts=now,
                        price=fill_p,
                        urgent=True,
                        note=latched,
                    )
                if self.audit is not None:
                    self.audit.record_decision(
                        "BUY_FILLED",
                        mint=mint,
                        symbol=pos.token_symbol,
                        structure=pos.structure,
                        branch=pos.branch,
                        order_sol=pos.order_sol,
                        fill_slot=fill_slot,
                        slot_lag=fill_slot - pos.signal_slot,
                        signal_price=pos.signal_price_sol_per_m,
                        fill_price=fill_p,
                        entry_slippage_pct=round(slip_pct, 2),
                        fill_source="ACTIVE_CURVE_QUOTE",
                    )
                updated_out.append(pos)

        should_poll_amm = amm_price_fn is not None and (
            amm_poll_interval_sec <= 0.0 or (now_mono - self._last_amm_poll_mono) >= (amm_poll_interval_sec - 0.05)
        )
        if should_poll_amm:
            self._last_amm_poll_mono = now_mono

        for mint, pos in list(self.active_positions.items()):
            st = engine_pools.get(mint)
            if not pos.token_program and st is not None and st.token_program:
                pos.token_program = st.token_program
            # Only RPC-poll cohort ATAs for outer moonbags / graduated / missing inner streams;
            # live inner curves already update `compute_cohort_offload_ratio()` in 0ms on every WS swap.
            need_cohort_rpc = (
                pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG
                or st is None
                or st.is_outer_pool
                or st.is_graduated
            )
            if (
                should_poll_amm
                and need_cohort_rpc
                and cohort_poll_fn is not None
                and self.exec_cfg is not None
                and getattr(self.exec_cfg, "cohort_exit_enabled", False)
                and pos.anchor_cohort_init
            ):
                try:
                    p_off = await cohort_poll_fn(mint, pos.token_program or (st.token_program if st else ""), pos.anchor_cohort_init)
                    if p_off is not None:
                        pos.anchor_offload_ratio = max(pos.anchor_offload_ratio, float(p_off))
                except Exception:  # noqa: BLE001
                    pass
            if pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG and should_poll_amm and amm_price_fn is not None:
                try:
                    price = await amm_price_fn(mint)
                except Exception:  # noqa: BLE001
                    price = 0.0
                if price > 0:
                    self._last_prices[mint] = price
                    if st is not None:
                        st.is_outer_pool = True
                        st.outer_last_price_sol_per_m = price
                        if st.outer_open_price_sol_per_m <= 0:
                            st.outer_open_price_sol_per_m = pos.outer_open_price or price
                    fake = SimpleNamespace(
                        outer_last_price_sol_per_m=price,
                        outer_open_price_sol_per_m=pos.outer_open_price or price,
                    )
                    if pos.pending_exit is None:
                        self.exit_machine.evaluate_tick(pos, fake, TickUpdateResult(is_outer_pool_swap=True), 0, now)  # type: ignore[arg-type]
                    if pos.pending_exit is not None:
                        self.exit_machine.confirm_exit_fill(pos, exit_slot=0, exit_ts=now, exit_price_sol_per_m=price)
                        if pos.state == PositionLifecycleState.CLOSED:
                            self.active_positions.pop(mint, None)
                            self._on_closed(pos, True)
                            updated_out.append(pos)
            elif pos.state == PositionLifecycleState.HOLDING_INNER:
                ref_p = (st.last_price_sol_per_m if st is not None and st.last_price_sol_per_m > 0 else self._last_prices.get(mint)) or pos.fill_price_sol_per_m
                cohort_on = bool(self.exec_cfg is not None and getattr(self.exec_cfg, "cohort_exit_enabled", False))
                req_off = (
                    float(getattr(self.exec_cfg, "cohort_outer_offload_exit_ratio", 0.25))
                    if pos.inner_tp1_done
                    else float(getattr(self.exec_cfg, "cohort_offload_exit_ratio", 0.20))
                ) if cohort_on else 1.0
                if cohort_on and need_cohort_rpc and pos.anchor_cohort_init and pos.anchor_offload_ratio >= req_off:
                    if pos.pending_exit is None:
                        self.exit_machine._issue_exit(
                            pos=pos,
                            reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                            sell_fraction=pos.remaining_fraction,
                            slot=st.last_event_slot if st is not None else 0,
                            ts=now,
                            price=max(1e-9, ref_p),
                            urgent=True,
                            note=f"Shadow polled cohort offload={pos.anchor_offload_ratio:.0%} >= {req_off:.0%}",
                        )
                    self.exit_machine.confirm_exit_fill(pos, exit_slot=st.last_event_slot if st is not None else 0, exit_ts=now, exit_price_sol_per_m=max(1e-9, ref_p))
                    self.active_positions.pop(mint, None)
                    self._on_closed(pos, st.is_graduated if st is not None else False)
                    updated_out.append(pos)
                    continue
                hold_elapsed = (now - pos.fill_ts) if pos.fill_ts > 0 else 0
                stagnant_limit = (
                    max(pos.max_hold_sec, 110)
                    if (cohort_on and pos.fill_price_sol_per_m > 0 and ref_p >= pos.fill_price_sol_per_m * 1.05)
                    else pos.max_hold_sec
                )
                if pos.fill_ts > 0 and hold_elapsed > stagnant_limit + 15:
                    if pos.pending_exit is None:
                        self.exit_machine._issue_exit(
                            pos=pos,
                            reason=PositionLifecycleState.EXIT_ALL_TIMESTOP,
                            sell_fraction=pos.remaining_fraction,
                            slot=st.last_event_slot if st is not None else 0,
                            ts=now,
                            price=ref_p,
                            urgent=False,
                            note="Shadow maintenance stale-pool time-stop",
                        )
                    self.exit_machine.confirm_exit_fill(pos, exit_slot=st.last_event_slot if st is not None else 0, exit_ts=now, exit_price_sol_per_m=max(1e-9, ref_p))
                    self.active_positions.pop(mint, None)
                    self._on_closed(pos, st.is_graduated if st is not None else False)
                    updated_out.append(pos)
        return updated_out

    async def close_position(self, mint: str, reason: str = "API_SINGLE_CLOSE") -> bool:
        pos = self.active_positions.pop(mint, None)
        if pos is None:
            return False
        now = int(time.time())
        ref_p = self._last_prices.get(mint) or pos.outer_peak_price or pos.fill_price_sol_per_m or pos.signal_price_sol_per_m
        if pos.pending_exit is None:
            self.exit_machine._issue_exit(
                pos=pos,
                reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                sell_fraction=pos.remaining_fraction,
                slot=0,
                ts=now,
                price=max(1e-9, ref_p),
                urgent=True,
                note=reason,
            )
        self.exit_machine.confirm_exit_fill(pos, exit_slot=0, exit_ts=now, exit_price_sol_per_m=max(1e-9, ref_p))
        self._on_closed(pos, pos.outer_open_price > 0)
        return True

    async def flatten_all(self, reason: str = "API_FLATTEN") -> int:
        now = int(time.time())
        n = 0
        for mint, pos in list(self.active_positions.items()):
            ref_p = self._last_prices.get(mint) or pos.fill_price_sol_per_m or pos.signal_price_sol_per_m
            if pos.pending_exit is None:
                self.exit_machine._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                    sell_fraction=pos.remaining_fraction,
                    slot=0,
                    ts=now,
                    price=max(1e-9, ref_p),
                    urgent=True,
                    note=reason,
                )
            self.exit_machine.confirm_exit_fill(pos, exit_slot=0, exit_ts=now, exit_price_sol_per_m=max(1e-9, ref_p))
            self.active_positions.pop(mint, None)
            self._on_closed(pos, pos.outer_open_price > 0)
            n += 1
        return n

    def update_graduation_flag(self, mint: str, is_graduated: bool) -> None:
        if is_graduated and mint in self._closed_grad_flags:
            self._closed_grad_flags[mint] = True

    def _append_ledger(self, pos: PositionRecord, is_graduated: bool) -> None:
        if self.ledger_path is None:
            return
        rec = pos.to_dict()
        rec["is_graduated"] = is_graduated
        with self.ledger_path.open("ab") as fh:
            fh.write(orjson.dumps(rec) + b"\n")

    def summary(self) -> Dict[str, Any]:
        n = len(self.closed_positions)
        extra: Dict[str, Any] = {
            "pending_buys": len(self._pending_buys),
            "open_exposure_sol": self.open_exposure_sol(),
            "pre_buy_holder_blocks": self.pre_buy_holder_blocks,
            "adverse_selection": self.adverse_selection_summary(),
        }
        if self.initial_balance_sol is not None:
            extra["initial_balance_sol"] = self.initial_balance_sol
            extra["wallet_balance_sol"] = self.wallet_balance_sol
        if self.risk is not None:
            extra["risk"] = self.risk.snapshot()
        if n == 0:
            return {
                "closed_trades": 0,
                "active_positions": len(self.active_positions),
                "cancelled_buys": len(self.cancelled_buys),
                "win_rate_pct": 0.0,
                "grad_rate_pct": 0.0,
                "mean_ev_pct": 0.0,
                "median_ev_pct": 0.0,
                "profit_factor": 0.0,
                "total_net_sol": 0.0,
                **extra,
            }
        arr = np.array([p.realized_pnl_pct for p in self.closed_positions], dtype=np.float64)
        grads = [1 if self._closed_grad_flags.get(p.mint, False) else 0 for p in self.closed_positions]
        wins = arr[arr > 0]
        losses = arr[arr <= 0]
        pf = float(wins.sum() / max(1e-6, abs(losses.sum()))) if len(wins) > 0 else 0.0
        net_sol = self._cum_realized_net_sol if self.initial_balance_sol is not None else sum(p.realized_net_sol for p in self.closed_positions)
        return {
            "closed_trades": n,
            "active_positions": len(self.active_positions),
            "cancelled_buys": len(self.cancelled_buys),
            "win_rate_pct": round(float((arr > 0).mean() * 100.0), 2),
            "grad_rate_pct": round(float(np.mean(grads) * 100.0), 2),
            "mean_ev_pct": round(float(arr.mean()), 3),
            "median_ev_pct": round(float(np.median(arr)), 3),
            "profit_factor": round(min(99.9, pf), 3),
            "total_net_sol": round(net_sol, 4),
            **extra,
        }
