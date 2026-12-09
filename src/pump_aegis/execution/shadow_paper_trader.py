"""Zero-Capital Shadow Paper Trader with Realistic 1-2 Slot Fill & JSONL Audit Ledger."""
from __future__ import annotations
import asyncio
from dataclasses import field, make_dataclass
from pathlib import Path
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional
import orjson
from pump_aegis.config import StrategyConfig
from pump_aegis.execution._trader_common import TraderMixin
from pump_aegis.models import PositionLifecycleState, PositionRecord, SignalCard
from pump_aegis.state.token_live_state import TickUpdateResult, TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine
_PendingFillTracker = make_dataclass("_PendingFillTracker", (
    ("pos", PositionRecord), ("swaps_seen_after_signal", int, 0), ("accum_prices", List[float], field(default_factory=list)),
    ("created_mono", float, field(default_factory=time.monotonic)), ("holder_check_done", bool, True), ("holder_check_ok", bool, True), ("holder_check_reason", str, ""),
), slots=True)

class ShadowPaperTrader(TraderMixin):
    _MAX_CLOSED_MEM, _MAX_CANCELLED_MEM = 1000, 500

    def __init__(
        self, cfg: StrategyConfig, exit_machine: ExitStateMachine, order_sol: float = 0.25, ledger_path: str | Path | None = None,
        enforce_buy_slippage_guard: bool = True, initial_balance_sol: Optional[float] = None, risk: Optional[Any] = None,
        audit: Optional[Any] = None, live_pending_timeout_slots: Optional[int] = None, active_fill_after_sec: float = 1.2,
        exec_cfg: Optional[Any] = None, sender_cfg: Optional[Any] = None, holder_check_fn: Optional[Callable[..., Awaitable[Any]]] = None,
    ) -> None:
        self._init_trader_common()
        self.cfg, self.exit_machine, self.order_sol = cfg, exit_machine, order_sol
        self.enforce_buy_slippage_guard, self.initial_balance_sol, self.risk, self.audit = enforce_buy_slippage_guard, initial_balance_sol, risk, audit
        self.live_pending_timeout_slots, self.active_fill_after_sec = live_pending_timeout_slots, max(0.4, float(active_fill_after_sec))
        self.exec_cfg, self.sender_cfg, self.holder_check_fn = exec_cfg, sender_cfg, holder_check_fn
        self._last_amm_poll_mono = self._cum_realized_net_sol = 0.0
        self._last_prices, self._last_v_sol_ui, self._last_fee_bps, self._last_curve_pct = {}, {}, {}, {}
        self.pre_buy_holder_blocks = 0
        self.ledger_path = Path(ledger_path) if ledger_path else None
        if self.ledger_path is not None:
            self.ledger_path.parent.mkdir(parents=True, exist_ok=True)
        self._pending_buys: Dict[str, Any] = {}
        self.active_positions: Dict[str, PositionRecord] = {}
        self.closed_positions, self.cancelled_buys = [], []
        if self.ledger_path is not None and self.ledger_path.exists():
            try:
                all_lines = [ln for ln in self.ledger_path.read_bytes().splitlines() if ln.strip()]
                for raw in all_lines:
                    self._cum_realized_net_sol += float(orjson.loads(raw).get("realized_net_sol") or 0.0)
                for raw in all_lines[-self._MAX_CLOSED_MEM:]:
                    obj = orjson.loads(raw)
                    rec = PositionRecord.from_dict(obj)
                    self.closed_positions.append(rec)
                    self._closed_grad_flags[rec.mint] = bool(obj.get("is_graduated", False))
            except Exception:
                pass

    def open_exposure_sol(self) -> float:
        return round(sum(p.order_sol * p.remaining_fraction for p in self.active_positions.values()) + sum(t.pos.order_sol for t in self._pending_buys.values()), 6)

    @property
    def wallet_balance_sol(self) -> Optional[float]:
        return None if self.initial_balance_sol is None else round(max(0.0, self.initial_balance_sol + self._cum_realized_net_sol - self.open_exposure_sol()), 6)

    def _apply_live_friction(self, pos: PositionRecord) -> None:
        if self.initial_balance_sol is None or (self.exec_cfg is None and self.sender_cfg is None) or pos.order_sol <= 0:
            return
        ecfg, scfg = self.exec_cfg, self.sender_cfg
        fee_bps = self._last_fee_bps.get(pos.mint, 0) or (int(getattr(ecfg, "default_total_fee_bps", 125)) if ecfg else 125)
        extra_fee = pos.order_sol * max(0.0, 2.0 * (fee_bps - 100) / 10_000.0)
        urgent = (pos.exit_reason or "").startswith(("EXIT_ALL_SL", "EXIT_ALL_EMERGENCY", "EXIT_ALL_DANGER_94"))
        buy_prio = int(getattr(ecfg, "buy_priority_fee_lamports", 100_000)) if ecfg else 100_000
        sell_prio = int(self.cfg.exit.priority_fee_escalation_lamports[1 if urgent else 0])
        buy_tip, sell_tip = (int(getattr(scfg, "buy_tip_lamports", 100_000)) if scfg else 100_000), (int(getattr(scfg, "sell_tip_lamports", 100_000)) if scfg else 100_000)
        urg_mult = float(getattr(scfg, "urgent_tip_multiplier", 5.0)) if scfg else 5.0
        if (max_bps := int(getattr(scfg, "max_tip_bps_of_order", 150)) if scfg else 150) > 0 and (notional := int(round(pos.order_sol * 1e9))) > 0:
            cap = max(1_000, notional * max_bps // 10_000)
            buy_tip, sell_tip = min(buy_tip, cap), (sell_tip if urgent else min(sell_tip, cap))
        gas_tip = (buy_prio + sell_prio + buy_tip + int(sell_tip * (urg_mult if urgent else 1.0))) / 1e9
        pos.fee_tip_sol = round(gas_tip, 6)
        impact = (pos.order_sol * (pos.order_sol / max(30.0, self._last_v_sol_ui.get(pos.mint, 38.0)))) if pos.outer_open_price <= 0 else 0.0
        pos.realized_net_sol = round(float(pos.realized_net_sol) - (extra_fee + gas_tip + impact), 6)
        pos.realized_pnl_pct = round((pos.realized_net_sol / pos.order_sol) * 100.0, 3)

    def _on_closed(self, pos: PositionRecord, is_graduated: bool) -> None:
        self._apply_live_friction(pos)
        last_curve = self._last_curve_pct.pop(pos.mint, 0.0)
        if pos.exit_curve_pct <= 0 and last_curve > 0:
            pos.exit_curve_pct = round(float(last_curve), 2)
        for d in (self._last_prices, self._last_v_sol_ui, self._last_fee_bps, self._pending_emergency_notes):
            d.pop(pos.mint, None)
        self._cum_realized_net_sol += float(pos.realized_net_sol)
        self._record_closed_ring(pos, is_graduated, self._MAX_CLOSED_MEM)
        if self.ledger_path is not None:
            with self.ledger_path.open("ab") as fh:
                fh.write(orjson.dumps({**pos.to_dict(), "is_graduated": is_graduated}) + b"\n")
        if self.risk is not None:
            self.risk.record_trade_result(pos.realized_net_sol)
        self._track_post_exit(pos, exit_ts=pos.exit_ts)
        if self.audit is not None:
            fp = pos.fill_price_sol_per_m
            slot_lag = max(0, int(pos.fill_slot - pos.signal_slot)) if (pos.fill_slot > 0 and pos.signal_slot > 0) else 0
            self.audit.record_decision("POSITION_CLOSED", mint=pos.mint, symbol=pos.token_symbol, structure=pos.structure, branch=pos.branch, order_sol=pos.order_sol, fill_price=fp, peak_price=pos.peak_price_sol_per_m, outer_peak_mult=round(pos.outer_peak_price / pos.outer_open_price, 3) if (pos.outer_open_price > 0 and pos.outer_peak_price > 0) else 0.0, exit_price=pos.exit_price_sol_per_m, exit_reason=pos.exit_reason or pos.state.value, exit_note=pos.exit_note, entry_curve_pct=round(pos.entry_curve_pct, 2), exit_curve_pct=(round(pos.exit_curve_pct, 2) if pos.exit_curve_pct > 0 else None), entry_purity=round(pos.entry_purity, 2), slot_lag=slot_lag, hold_sec=max(0, int(pos.exit_ts - pos.fill_ts)) if (pos.exit_ts and pos.fill_ts) else 0, realized_pnl_pct=round(pos.realized_pnl_pct, 3), realized_net_sol=round(pos.realized_net_sol, 6), is_graduated=is_graduated, wallet_balance_sol=self.wallet_balance_sol, **self._position_excursion_fields(pos))

    def _abort_pending(self, mint: str, pos: PositionRecord, reason: str, slot_lag: int = 0, cand_p: float = 0.0, slip_pct: float = 0.0, track_missed: bool = True) -> PositionRecord:
        pos.state, pos.exit_reason = PositionLifecycleState.IDLE, reason
        for d in (self._pending_buys, self._last_prices, self._last_curve_pct, self._pending_emergency_notes):
            d.pop(mint, None)
        if self.risk is not None and hasattr(self.risk, "rollback_entry"):
            self.risk.rollback_entry()
        self._record_cancelled_ring(pos, self._MAX_CANCELLED_MEM)
        if track_missed:
            self._track_missed_signal(mint, pos.token_symbol, pos.structure, pos.branch, pos.signal_price_sol_per_m, reason)
        if self.audit is not None:
            self.audit.record_decision("BUY_CANCELLED", mint=mint, symbol=pos.token_symbol, structure=pos.structure, branch=pos.branch, slot_lag=slot_lag, signal_price=pos.signal_price_sol_per_m, candidate_price=cand_p, slippage_pct=round(slip_pct, 2), reason=reason)
        return pos

    def _activate_fill(self, mint: str, pos: PositionRecord, state: TokenLiveState, slot: int, ts: int, fill_p: float, slip_pct: float, extra_audit: Optional[Dict[str, Any]] = None) -> None:
        self.exit_machine.confirm_buy_fill(pos, fill_slot=slot, fill_ts=ts, fill_price_sol_per_m=fill_p, entry_s01_sold_tokens=getattr(state, "s01_sold_tokens", 0.0))
        pos.anchor_cohort_init = state.snapshot_anchor_cohort(
            min_whale_sol=float(getattr(self.exec_cfg, "cohort_min_whale_sol", 1.0)) if self.exec_cfg else 1.0,
            min_supply_pct=float(getattr(self.exec_cfg, "cohort_min_whale_supply_pct", 0.0)) if self.exec_cfg else 0.0,
        )
        self._pending_buys.pop(mint, None)
        self.active_positions[mint], self._last_prices[mint] = pos, fill_p
        if (latched := self._pending_emergency_notes.pop(mint, None)) is not None:
            self.exit_machine._issue_exit(pos, PositionLifecycleState.EXIT_ALL_EMERGENCY, pos.remaining_fraction, slot, ts, fill_p, True, latched)
        if self.audit is not None:
            self.audit.record_decision("BUY_FILLED", mint=mint, symbol=pos.token_symbol, structure=pos.structure, branch=pos.branch, order_sol=pos.order_sol, fill_slot=slot, slot_lag=slot - pos.signal_slot, signal_price=pos.signal_price_sol_per_m, fill_price=fill_p, entry_slippage_pct=round(slip_pct, 2), **(extra_audit or {}))

    def on_bot_signal(self, card: SignalCard, state: Optional[TokenLiveState] = None) -> Optional[PositionRecord]:
        if card.mint in self._pending_buys or card.mint in self.active_positions:
            return None
        ecfg = self.exec_cfg
        pos, _, _ = self._validate_and_size_signal(card, state, ecfg, self.risk, len(self.active_positions) + len(self._pending_buys), self.open_exposure_sol(), self.wallet_balance_sol, self.order_sol)
        if pos is None:
            return None
        tracker = _PendingFillTracker(pos=pos)
        if self.holder_check_fn is not None and (ecfg is None or getattr(ecfg, "pre_buy_holder_check", True)):
            try:
                loop = asyncio.get_running_loop()
                obs_ui = dict(state.wallet_cum_bought_tokens) if state is not None else None
                net_ui = dict(state.wallet_net_tokens) if state is not None else None
                has_gen, tok_prog = (bool(state.has_genesis_mint), state.token_program) if state is not None else (False, "")
                closed_l2 = bool(state is not None and getattr(ecfg, "pre_buy_closed_ledger_bypass", True) and state.is_ledger_closed(float(getattr(ecfg, "pre_buy_ledger_tol_pct", 0.5))))
                async_post = bool(ecfg is not None and getattr(ecfg, "pre_buy_holder_check_async_post_fill", False) and not closed_l2)
                tracker.holder_check_done = True if async_post else False

                async def _hchk() -> None:
                    try:
                        ok_h, rsn_h, _ = await self.holder_check_fn(card.mint, tok_prog, observed_buyer_ui=obs_ui, has_genesis=has_gen, max_top10_pct=float(getattr(ecfg, "pre_buy_max_top10_pct", 45.0)), stealth_min_pct=float(getattr(ecfg, "pre_buy_stealth_min_pct", 1.5)), timeout_sec=float(getattr(ecfg, "pre_buy_holder_check_timeout_sec", 1.0)), net_holdings_ui=net_ui, ledger_closed=closed_l2)  # type: ignore[misc]
                        tracker.holder_check_ok, tracker.holder_check_reason = bool(ok_h), str(rsn_h or "")
                        if async_post and not ok_h:
                            self.pre_buy_holder_blocks += 1
                            if (act := self.active_positions.get(card.mint)) is not None and act.pending_exit is None:
                                ref_p = max(1e-9, self._last_prices.get(card.mint) or act.fill_price_sol_per_m or act.signal_price_sol_per_m)
                                self.exit_machine._issue_exit(act, PositionLifecycleState.EXIT_ALL_EMERGENCY, act.remaining_fraction, act.fill_slot, int(time.time()), ref_p, True, f"Async post-fill holder check failed ({tracker.holder_check_reason})")
                            elif card.mint in self._pending_buys:
                                self._abort_pending(card.mint, pos, tracker.holder_check_reason or "PRE_BUY_HOLDER_BLOCKED", slot_lag=0)
                    except Exception: tracker.holder_check_ok = True
                    finally: tracker.holder_check_done = True
                loop.create_task(_hchk(), name=f"shadow-hchk:{card.mint[:8]}")
            except RuntimeError:
                tracker.holder_check_done = True
        self._pending_buys[card.mint] = tracker
        self._pending_emergency_notes.pop(card.mint, None)
        if state is not None and state.last_price_sol_per_m > 0:
            self._last_prices[card.mint] = state.last_price_sol_per_m
        if state is not None and state.curve_pct > 0:
            self._last_curve_pct[card.mint] = float(state.curve_pct)
        if self.audit is not None:
            self.audit.record_decision("PENDING_BUY_CREATED", mint=card.mint, symbol=card.token_symbol, structure=card.structure, branch=card.branch, order_sol=pos.order_sol, signal_slot=card.slot, signal_price=card.signal_price_sol_per_m, max_buy_slippage_pct=pos.max_buy_slippage_pct)
        return pos

    def _check_slippage_guards(self, pos: PositionRecord, base_p: float, fill_p: float, slot_diff: int, check_timeout: bool) -> Optional[str]:
        if not self.enforce_buy_slippage_guard:
            return None
        timeout = self.live_pending_timeout_slots if self.live_pending_timeout_slots is not None else self.cfg.exit.pending_buy_timeout_slots
        max_p = pos.signal_price_sol_per_m * (1.0 + pos.max_buy_slippage_pct)
        neg_cap = float(getattr(self.exec_cfg, "max_negative_buy_slippage_pct", 0.0)) if self.exec_cfg is not None else 0.0
        if neg_cap > 0 and base_p < pos.signal_price_sol_per_m * (1.0 - neg_cap):
            return f"BUY_CANCELLED_MOMENTUM_BROKEN ({((base_p / pos.signal_price_sol_per_m) - 1.0) * 100.0:.2f}%)"
        if check_timeout and slot_diff > timeout:
            return f"BUY_CANCELLED_TIMEOUT_{timeout}_SLOTS"
        return f"BUY_CANCELLED_SLIPPAGE_EXCEEDED ({fill_p:.5f} > {max_p:.5f})" if fill_p > max_p else None

    def on_tick(self, state: TokenLiveState, tick_res: TickUpdateResult, slot: int, block_time: int) -> Optional[PositionRecord]:
        mint = state.mint
        if mint in self._missed_signals:
            self._update_missed_signal_tick(state, block_time or int(time.time()))
        if mint in self._post_exit_signals:
            self._update_post_exit_tick(state, block_time or int(time.time()))
        tracker, pos_active = self._pending_buys.get(mint), self.active_positions.get(mint)
        if tracker is None and pos_active is None:
            return None
        if state.last_price_sol_per_m > 0: self._last_prices[mint] = state.last_price_sol_per_m
        if state.curve_pct > 0: self._last_curve_pct[mint] = float(state.curve_pct)
        if state.last_v_sol_lamports > 0: self._last_v_sol_ui[mint] = state.last_v_sol_lamports / 1e9
        if state.fee_bps_total > 0: self._last_fee_bps[mint] = state.fee_bps_total
        if tracker is not None and self.cfg.exit.insider_emergency_exit_on_first_sell and (tick_res.insider_sell_just_fired or tick_res.zero_buy_dump_just_fired):
            self._pending_emergency_notes[mint] = "0ms insider sell / zero-buy dump during pending buy"
        if tracker is not None and tick_res.is_valid_inner_swap and state.last_price_sol_per_m > 0:
            pos = tracker.pos
            tracker.swaps_seen_after_signal += 1
            slot_diff = slot - pos.signal_slot
            if (slot_diff >= 1 or tracker.swaps_seen_after_signal >= 3) and tracker.holder_check_done:
                if not tracker.holder_check_ok:
                    self.pre_buy_holder_blocks += 1
                    return self._abort_pending(mint, pos, tracker.holder_check_reason or "PRE_BUY_HOLDER_BLOCKED", slot_diff, state.last_price_sol_per_m)
                v_sol = (state.last_v_sol_lamports / 1e9) if state.last_v_sol_lamports > 0 else 38.0
                fill_p = state.last_price_sol_per_m * ((1.0 + pos.order_sol / max(30.0, v_sol)) if self.initial_balance_sol is not None else 1.0)
                slip_pct = ((fill_p / pos.signal_price_sol_per_m) - 1.0) * 100.0 if pos.signal_price_sol_per_m > 0 else 0.0
                if cancel_rsn := self._check_slippage_guards(pos, state.last_price_sol_per_m, fill_p, slot_diff, check_timeout=True):
                    return self._abort_pending(mint, pos, cancel_rsn, slot_diff, fill_p, slip_pct)
                self._activate_fill(mint, pos, state, slot, block_time, fill_p, slip_pct)
                return None
        if pos_active is None:
            return None
        if pos_active.pending_exit is not None:
            can_in = (not state.is_outer_pool) and tick_res.is_valid_inner_swap and state.last_price_sol_per_m > 0
            can_out = state.is_outer_pool and tick_res.is_outer_pool_swap and state.outer_last_price_sol_per_m > 0
            if can_in or can_out:
                self.exit_machine.confirm_exit_fill(pos_active, exit_slot=slot, exit_ts=block_time, exit_price_sol_per_m=state.outer_last_price_sol_per_m if can_out else state.last_price_sol_per_m)
                if pos_active.state == PositionLifecycleState.CLOSED:
                    del self.active_positions[mint]
                    self._on_closed(pos_active, state.is_graduated)
                    return pos_active
            else:
                self.exit_machine.escalate_if_stuck(pos_active, slot)
            return None
        self._eval_exit_tick(pos_active, state, tick_res, slot, block_time, self.exec_cfg)
        return None

    def force_settle_dormant_pool(self, state: TokenLiveState) -> Optional[PositionRecord]:
        mint = state.mint
        if mint in self._pending_buys:
            self._abort_pending(mint, self._pending_buys[mint].pos, "POOL_DORMANT_UNFILLED", track_missed=False)
        existing = self.active_positions.get(mint)
        if existing is None or (self.initial_balance_sol is not None and existing.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG):
            return None
        pos = self.active_positions.pop(mint)
        if state.curve_pct > 0:
            self._last_curve_pct[mint] = float(state.curve_pct)
        last_p = state.outer_last_price_sol_per_m if (state.is_outer_pool and state.outer_last_price_sol_per_m > 0) else state.last_price_sol_per_m
        if pos.pending_exit is None:
            pos.state = PositionLifecycleState.EXIT_ALL_TIMESTOP
            if not pos.exit_note:
                pos.exit_note = "Pool dormant archive exit"
        return self._settle_active_now(mint, pos, state.last_event_slot, state.last_event_ts, last_p, state.is_graduated)

    def _settle_active_now(self, mint: str, pos: PositionRecord, slot_ref: int, now: int, ref_p: float, is_grad: bool) -> PositionRecord:
        self.exit_machine.confirm_exit_fill(pos, exit_slot=slot_ref, exit_ts=now, exit_price_sol_per_m=max(1e-9, ref_p))
        self.active_positions.pop(mint, None)
        self._on_closed(pos, is_grad)
        return pos

    async def maintenance_once(self, engine_pools: Dict[str, TokenLiveState], amm_price_fn: Optional[Callable[[str], Any]] = None, amm_poll_interval_sec: float = 0.0, cohort_poll_fn: Optional[Callable[[str, str, Dict[str, float]], Any]] = None) -> List[PositionRecord]:
        now, now_mono, updated = int(time.time()), time.monotonic(), []
        self._sweep_missed_signals(engine_pools, None, now)
        if self.initial_balance_sol is not None and self._pending_buys:
            for mint, tracker in list(self._pending_buys.items()):
                if (now_mono - tracker.created_mono) < self.active_fill_after_sec or not tracker.holder_check_done:
                    continue
                pos = tracker.pos
                if not tracker.holder_check_ok:
                    self.pre_buy_holder_blocks += 1
                    updated.append(self._abort_pending(mint, pos, tracker.holder_check_reason or "PRE_BUY_HOLDER_BLOCKED", slot_lag=2))
                    continue
                if (st := engine_pools.get(mint)) is None or st.is_outer_pool:
                    updated.append(self._abort_pending(mint, pos, "BUY_CANCELLED_POOL_GRADUATED_OR_MISSING", track_missed=False))
                    continue
                base_p = st.last_price_sol_per_m if st.last_price_sol_per_m > 0 else pos.signal_price_sol_per_m
                fill_p = base_p * (1.0 + pos.order_sol / max(30.0, (st.last_v_sol_lamports / 1e9) if st.last_v_sol_lamports > 0 else 38.0))
                slip_pct = ((fill_p / pos.signal_price_sol_per_m) - 1.0) * 100.0 if pos.signal_price_sol_per_m > 0 else 0.0
                if cancel_rsn := self._check_slippage_guards(pos, base_p, fill_p, max(2, st.last_event_slot - pos.signal_slot), check_timeout=False):
                    updated.append(self._abort_pending(mint, pos, cancel_rsn, max(2, st.last_event_slot - pos.signal_slot), fill_p, slip_pct))
                    continue
                self._activate_fill(mint, pos, st, max(pos.signal_slot + 2, st.last_event_slot), now, fill_p, slip_pct, {"fill_source": "ACTIVE_CURVE_QUOTE"})
                updated.append(pos)
        poll_amm = amm_price_fn is not None and (amm_poll_interval_sec <= 0.0 or (now_mono - self._last_amm_poll_mono) >= (amm_poll_interval_sec - 0.05))
        if poll_amm:
            self._last_amm_poll_mono = now_mono
        cohort_on = bool(self.exec_cfg is not None and getattr(self.exec_cfg, "cohort_exit_enabled", False))
        for mint, pos in list(self.active_positions.items()):
            st = engine_pools.get(mint)
            pos.token_program = pos.token_program or (st.token_program if st is not None else "")
            need_rpc = pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG or st is None or st.is_outer_pool or st.is_graduated
            if poll_amm and need_rpc and cohort_on and cohort_poll_fn is not None and pos.anchor_cohort_init:
                try:
                    if (p_off := await cohort_poll_fn(mint, pos.token_program, pos.anchor_cohort_init)) is not None:
                        pos.anchor_offload_ratio = max(pos.anchor_offload_ratio, float(p_off))
                except Exception: pass
            if pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG and poll_amm and amm_price_fn is not None:
                try: price = await amm_price_fn(mint)
                except Exception: price = 0.0
                if price > 0:
                    self._last_prices[mint] = price
                    if st is not None:
                        st.is_outer_pool, st.outer_last_price_sol_per_m = True, price
                        st.outer_open_price_sol_per_m = st.outer_open_price_sol_per_m or pos.outer_open_price or price
                    if pos.pending_exit is None:
                        self._eval_outer_moonbag_price(pos, price, now)
                    if pos.pending_exit is not None:
                        updated.append(self._settle_active_now(mint, pos, 0, now, price, True))
            elif pos.state == PositionLifecycleState.HOLDING_INNER:
                ref_p = (st.last_price_sol_per_m if st is not None and st.last_price_sol_per_m > 0 else self._last_prices.get(mint)) or pos.fill_price_sol_per_m
                req_off = (float(getattr(self.exec_cfg, "cohort_outer_offload_exit_ratio", 0.25)) if pos.inner_tp1_done else float(getattr(self.exec_cfg, "cohort_offload_exit_ratio", 0.20))) if cohort_on else 1.0
                slot_ref, grad_ref = (st.last_event_slot, st.is_graduated) if st is not None else (0, False)
                if cohort_on and need_rpc and pos.anchor_cohort_init and pos.anchor_offload_ratio >= req_off:
                    if pos.pending_exit is None:
                        self.exit_machine._issue_exit(pos, PositionLifecycleState.EXIT_ALL_EMERGENCY, pos.remaining_fraction, slot_ref, now, max(1e-9, ref_p), True, f"Shadow polled cohort offload={pos.anchor_offload_ratio:.0%} >= {req_off:.0%}")
                    updated.append(self._settle_active_now(mint, pos, slot_ref, now, ref_p, grad_ref))
                    continue
                stag = max(pos.max_hold_sec, 110) if (cohort_on and pos.fill_price_sol_per_m > 0 and ref_p >= pos.fill_price_sol_per_m * 1.05) else pos.max_hold_sec
                if pos.fill_ts > 0 and (now - pos.fill_ts) > stag + 15:
                    if pos.pending_exit is None:
                        self.exit_machine._issue_exit(pos, PositionLifecycleState.EXIT_ALL_TIMESTOP, pos.remaining_fraction, slot_ref, now, ref_p, False, "Shadow maintenance stale-pool time-stop")
                    updated.append(self._settle_active_now(mint, pos, slot_ref, now, ref_p, grad_ref))
        return updated

    async def close_position(self, mint: str, reason: str = "API_SINGLE_CLOSE") -> bool:
        if (pos := self.active_positions.pop(mint, None)) is None:
            return False
        now = int(time.time())
        ref_p = max(1e-9, self._last_prices.get(mint) or pos.outer_peak_price or pos.fill_price_sol_per_m or pos.signal_price_sol_per_m)
        if pos.pending_exit is None:
            self.exit_machine._issue_exit(pos, PositionLifecycleState.EXIT_ALL_EMERGENCY, pos.remaining_fraction, 0, now, ref_p, True, reason)
        self._settle_active_now(mint, pos, 0, now, ref_p, pos.outer_open_price > 0)
        return True

    async def flatten_all(self, reason: str = "API_FLATTEN") -> int:
        return sum([await self.close_position(m, reason) for m in list(self.active_positions.keys())])

    def summary(self) -> Dict[str, Any]:
        extra: Dict[str, Any] = {"pending_buys": len(self._pending_buys), "open_exposure_sol": self.open_exposure_sol(), "pre_buy_holder_blocks": self.pre_buy_holder_blocks, "adverse_selection": self.adverse_selection_summary(), "post_exit_60s": self.post_exit_summary()}
        if self.initial_balance_sol is not None:
            extra["initial_balance_sol"], extra["wallet_balance_sol"] = self.initial_balance_sol, self.wallet_balance_sol
        if self.risk is not None:
            extra["risk"] = self.risk.snapshot()
        return {"closed_trades": len(self.closed_positions), "active_positions": len(self.active_positions), "cancelled_buys": len(self.cancelled_buys), **self._compute_pnl_metrics(self._cum_realized_net_sol if self.initial_balance_sol is not None else None, 4), **extra}
