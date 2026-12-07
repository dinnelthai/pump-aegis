"""Live / canary / dryrun Auto-Bot trader (drop-in replacement for ShadowPaperTrader inside PumpAegisEngine).

Lifecycle per position:
  signal -> RiskManager.check_entry -> PENDING_BUY -> buy_exact_quote_in_v3 (chain-enforced max price)
  -> confirmed fill (exact tokens + all-in lamports) -> HOLDING_INNER -> ExitStateMachine on every tick
  -> sell_v3 (escalating fee/slippage retries) | 94% split -> PumpSwap moonbag (polled) -> sell_v2 AMM -> CLOSED
Realized PnL is computed from actual wallet lamport deltas (fees, tips, rent included), persisted to SQLite.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict, deque
import logging
import time
from types import SimpleNamespace
from typing import Any, Awaitable, Callable, Deque, Dict, List, Optional, Set

import numpy as np

from pump_aegis.chain.constants import WSOL_MINT
from pump_aegis.config import StrategyConfig
from pump_aegis.execution.curve_math import (
    min_sol_out_for_price,
    min_tokens_out_for_max_price,
    quote_tokens_out_for_sol_in,
)
from pump_aegis.execution.order_executor import OrderResult, PumpOrderExecutor
from pump_aegis.live_config import LiveConfig
from pump_aegis.models import PositionLifecycleState, PositionRecord, SignalCard
from pump_aegis.risk.risk_manager import RiskManager
from pump_aegis.state.persistence import TradeStore
from pump_aegis.state.token_live_state import TickUpdateResult, TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine

log = logging.getLogger("pump_aegis.live")

AlertFn = Callable[[str], Awaitable[Any]]
PositionListener = Callable[[PositionRecord], None]


class LiveTrader:
    _MAX_CLOSED_MEM = 5_000
    _MAX_STATE_CACHE = 4_096

    def __init__(
        self,
        cfg: StrategyConfig,
        exit_machine: ExitStateMachine,
        executor: PumpOrderExecutor,
        risk: RiskManager,
        store: TradeStore,
        live_cfg: LiveConfig,
        mode: str,
        alert_fn: Optional[AlertFn] = None,
    ) -> None:
        self.cfg = cfg
        self.exit_machine = exit_machine
        self.executor = executor
        self.risk = risk
        self.store = store
        self.live_cfg = live_cfg
        self.mode = mode
        self.alert_fn = alert_fn
        self.position_listener: Optional[PositionListener] = None
        self.audit: Optional[Any] = None

        self._pending_buys: Dict[str, PositionRecord] = {}
        # Latches 0ms insider first-sell / zero-buy dump events arriving while buy confirmation is in-flight!
        self._pending_emergency_notes: Dict[str, str] = {}
        self.active_positions: Dict[str, PositionRecord] = {}
        self.closed_positions: List[PositionRecord] = []
        self.cancelled_buys: List[PositionRecord] = []
        self._closed_grad_flags: Dict[str, bool] = {}
        self._sell_inflight: Set[str] = set()
        self._ghost_flattening: Set[str] = set()
        self._states: "OrderedDict[str, TokenLiveState]" = OrderedDict()
        self._amm_prices: Dict[str, float] = {}
        self._graduated: Set[str] = set()
        self._tasks: Set[asyncio.Task] = set()
        self.order_log: Deque[Dict[str, Any]] = deque(maxlen=200)
        self.rejected_signals: int = 0
        self.ghost_stats: Dict[str, int] = {"detected": 0, "flattened": 0, "failed": 0}
        # Adverse-selection tracker: monitor cancelled/rejected signals for 60s post-signal price action.
        self._missed_signals: "OrderedDict[str, Dict[str, Any]]" = OrderedDict()
        self._missed_outcomes: Deque[Dict[str, Any]] = deque(maxlen=500)
        self._stop = False

    def _remember_state(self, state: TokenLiveState) -> None:
        self._states[state.mint] = state
        self._states.move_to_end(state.mint)
        while len(self._states) > self._MAX_STATE_CACHE:
            evicted_mint, _ = self._states.popitem(last=False)
            if evicted_mint not in self.active_positions:
                self._amm_prices.pop(evicted_mint, None)

    # ------------------------------------------------------------------ infra helpers
    def _spawn(self, coro: Awaitable[Any], name: str) -> asyncio.Task:
        task = asyncio.get_running_loop().create_task(coro, name=name)
        self._tasks.add(task)

        def _done(t: asyncio.Task) -> None:
            self._tasks.discard(t)
            if not t.cancelled() and t.exception() is not None:
                log.exception("task %s crashed", name, exc_info=t.exception())

        task.add_done_callback(_done)
        return task

    async def drain(self, timeout: float = 30.0) -> None:
        """Wait for all in-flight order tasks (tests / graceful shutdown)."""
        end = time.monotonic() + timeout
        while self._tasks and time.monotonic() < end:
            await asyncio.wait(list(self._tasks), timeout=max(0.01, end - time.monotonic()))

    def _alert(self, text: str, kind: str = "fill") -> None:
        a = self.live_cfg.alerts
        if self.alert_fn is None or not a.telegram_enabled:
            return
        if (kind == "fill" and not a.notify_fills) or (kind == "error" and not a.notify_errors) or (kind == "risk" and not a.notify_risk):
            return
        try:
            self._spawn(self.alert_fn(f"[{self.mode.upper()}] {text}"), "alert")
        except RuntimeError:
            pass

    def _notify(self, pos: PositionRecord) -> None:
        self.store.upsert_position(pos)
        if self.position_listener is not None:
            try:
                self.position_listener(pos)
            except Exception:  # noqa: BLE001
                log.exception("position listener failed")

    def _log_order(self, pos: PositionRecord, res: OrderResult, attempt: int = 1) -> None:
        rec = {
            "ts": int(time.time()),
            "mint": pos.mint,
            "side": res.side,
            "venue": res.venue,
            "status": res.status,
            "sig": res.sig,
            "lamports_delta": res.lamports_delta,
            "token_delta_raw": res.token_delta_raw,
            "price_sol_per_m": round(res.price_sol_per_m, 8),
            "latency_ms": round(res.latency_ms, 1),
            "senders": res.senders_accepted,
            "error": res.error[:300],
            "attempt": attempt,
        }
        self.order_log.appendleft(rec)
        if res.sig:
            self.store.record_fill(
                res.sig, pos.mint, res.side, res.venue, res.status, self.mode,
                res.lamports_delta, res.token_delta_raw, res.price_sol_per_m, res.slot, attempt, res.error[:500],
            )

    def _fee_bps(self, mint: str) -> int:
        st = self._states.get(mint)
        if st is not None and st.fee_bps_total > 0:
            return st.fee_bps_total
        return self.live_cfg.execution.default_total_fee_bps

    def open_exposure_sol(self) -> float:
        exp = sum(p.cost_lamports / 1e9 for p in self.active_positions.values())
        return exp + sum(p.order_sol for p in self._pending_buys.values())

    # ------------------------------------------------------------------ engine interface
    def on_bot_signal(self, card: SignalCard, state: Optional[TokenLiveState] = None) -> Optional[PositionRecord]:
        mint = card.mint
        if self._stop or mint in self._pending_buys or mint in self.active_positions:
            return None
        ecfg = self.live_cfg.execution
        st_quote = self._states.get(mint)
        if state is not None:
            self._remember_state(state)
            st_quote = state
            if ecfg.reject_cashback_coins and state.is_cashback:
                self.rejected_signals += 1
                self.store.record_risk_event("ENTRY_REJECTED", "CASHBACK_COIN_V3_UNSUPPORTED", mint)
                return None
            if ecfg.reject_mayhem_coins and state.is_mayhem:
                self.rejected_signals += 1
                self.store.record_risk_event("ENTRY_REJECTED", "MAYHEM_COIN", mint)
                return None
            if ecfg.max_allowed_fee_bps > 0 and state.fee_bps_total > ecfg.max_allowed_fee_bps:
                self.rejected_signals += 1
                self.store.record_risk_event("ENTRY_REJECTED", f"HIGH_FEE_BPS:{state.fee_bps_total}", mint)
                return None
        if ecfg.allowed_branches and card.branch not in ecfg.allowed_branches:
            self.rejected_signals += 1
            reason = f"BRANCH_DISABLED:{card.branch}"
            self._track_missed_signal(mint, card.token_symbol, card.structure, card.branch, card.signal_price_sol_per_m, reason)
            if self.audit is not None:
                self.audit.record_decision("ENTRY_REJECTED", mint=mint, symbol=card.token_symbol, structure=card.structure, branch=card.branch, reason=reason)
            return None
        if card.structure in ("S1", "S2") and (
            card.curve_pct < ecfg.live_s1_s2_curve_min_pct or card.curve_pct > ecfg.live_s1_s2_curve_max_pct
        ):
            self.rejected_signals += 1
            reason = f"CURVE_REGIME_OUTSIDE_BAND:{card.curve_pct:.1f}%"
            self._track_missed_signal(
                mint=mint,
                symbol=card.token_symbol,
                structure=card.structure,
                branch=card.branch,
                signal_price=card.signal_price_sol_per_m,
                reason=reason,
            )
            if self.audit is not None:
                self.audit.record_decision(
                    "ENTRY_REJECTED",
                    mint=mint,
                    symbol=card.token_symbol,
                    structure=card.structure,
                    branch=card.branch,
                    reason=reason,
                    curve_pct=round(card.curve_pct, 2),
                )
            return None
        decision = self.risk.check_entry(
            card,
            open_positions=len(self.active_positions) + len(self._pending_buys),
            open_exposure_sol=self.open_exposure_sol(),
            wallet_balance_sol=self.executor.balance_sol,
        )
        if not decision.ok:
            self.rejected_signals += 1
            self._track_missed_signal(
                mint=mint,
                symbol=card.token_symbol,
                structure=card.structure,
                branch=card.branch,
                signal_price=card.signal_price_sol_per_m,
                reason=f"REJECTED:{decision.reason}",
            )
            if self.audit is not None:
                self.audit.record_decision(
                    "ENTRY_REJECTED",
                    mint=mint,
                    symbol=card.token_symbol,
                    structure=card.structure,
                    branch=card.branch,
                    reason=decision.reason,
                    wallet_balance_sol=self.executor.balance_sol,
                    open_exposure_sol=self.open_exposure_sol(),
                )
            if decision.reason.startswith(("DAILY_LOSS", "KILL_SWITCH", "LOSS_STREAK")):
                self._alert(f"entry blocked {mint[:8]}… {decision.reason}", "risk")
            return None
        pos = self.exit_machine.create_pending_position(card, order_sol=decision.order_sol)
        if ecfg.max_entry_chase_pct > 0:
            pos.max_buy_slippage_pct = min(pos.max_buy_slippage_pct, ecfg.max_entry_chase_pct)
        pos.mode = self.mode
        pos.token_program = state.token_program if state is not None else ""
        self._pending_buys[mint] = pos
        self._pending_emergency_notes.pop(mint, None)
        self.risk.record_entry()
        self.store.upsert_position(pos)
        if self.audit is not None:
            self.audit.record_decision(
                "PENDING_BUY_CREATED",
                mint=mint,
                symbol=card.token_symbol,
                structure=card.structure,
                branch=card.branch,
                order_sol=decision.order_sol,
                signal_slot=card.slot,
                signal_price=card.signal_price_sol_per_m,
                max_buy_slippage_pct=pos.max_buy_slippage_pct,
            )
        self._spawn(self._run_buy(pos), f"buy:{mint[:8]}")
        return pos

    def on_self_trade_event(self, ev: Any) -> bool:
        """0ms stream fast-confirm: wake in-flight executor wait immediately when our own tx lands on stream."""
        sig = str(getattr(ev, "signature", "") or "")
        if not sig or not hasattr(self.executor, "notify_stream_fill"):
            return False
        raw_tok = int(getattr(ev, "raw_token_units", 0) or 0)
        raw_lam = int(getattr(ev, "raw_lamports", 0) or 0)
        tok_ui = float(getattr(ev, "token_amount_ui", 0.0) or 0.0)
        sol_amt = float(getattr(ev, "sol_amount", 0.0) or 0.0)
        price = (sol_amt / (tok_ui / 1_000_000.0)) if (tok_ui > 0 and sol_amt > 0) else 0.0
        is_buy = str(getattr(getattr(ev, "kind", None), "value", "")) == "BUY"
        return self.executor.notify_stream_fill(
            sig,
            slot=int(getattr(ev, "slot", 0) or 0),
            block_time=int(getattr(ev, "block_time", 0) or 0),
            lamports_delta=-raw_lam if is_buy else raw_lam,
            token_delta_raw=raw_tok if is_buy else -raw_tok,
            price_sol_per_m=price,
        )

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

    def on_tick(self, state: TokenLiveState, tick_res: TickUpdateResult, slot: int, block_time: int) -> Optional[PositionRecord]:
        mint = state.mint
        if mint in self._missed_signals:
            self._update_missed_signal_tick(state, block_time or int(time.time()))
        pos = self.active_positions.get(mint)
        if pos is None and mint not in self._pending_buys:
            return None
        self._remember_state(state)
        if state.is_graduated or state.is_outer_pool:
            self._graduated.add(mint)
        if mint in self._pending_buys:
            # Latch one-shot Priority-1 insider/zero-buy dump flags while buy order is confirming on-chain!
            if self.cfg.exit.insider_emergency_exit_on_first_sell and (
                tick_res.insider_sell_just_fired or tick_res.zero_buy_dump_just_fired
            ):
                self._pending_emergency_notes[mint] = "0ms insider first-sell / zero-buy dump fired during pending buy"
        if pos is None or mint in self._sell_inflight:
            return None
        if pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG:
            return None  # managed by the PumpSwap price poller
        prev_state = pos.state
        ecfg = self.live_cfg.execution
        if ecfg.cohort_exit_enabled:
            inst = self.exit_machine.evaluate_cohort_tick(
                pos,
                state,
                tick_res,
                slot,
                block_time,
                offload_exit_ratio=ecfg.cohort_offload_exit_ratio,
                outer_offload_exit_ratio=ecfg.cohort_outer_offload_exit_ratio,
                derisk_gain_pct=ecfg.cohort_derisk_gain_pct,
                derisk_sell_fraction=ecfg.cohort_derisk_sell_fraction,
                catastrophe_sl_pct=ecfg.cohort_catastrophe_sl_pct,
            )
        else:
            inst = self.exit_machine.evaluate_tick(pos, state, tick_res, slot, block_time)
        if inst is not None and pos.pending_exit is not None:
            self._spawn(self._run_sell(pos), f"sell:{mint[:8]}")
        elif pos.state != prev_state:
            self.store.upsert_position(pos)
            self._notify(pos)
        return None

    def force_settle_dormant_pool(self, state: TokenLiveState) -> Optional[PositionRecord]:
        """Pool archived (silent >= 15 min): never 'settle on paper' - actually exit the inner position."""
        pos = self.active_positions.get(state.mint)
        if pos is None or state.mint in self._sell_inflight:
            return None
        if pos.state == PositionLifecycleState.HOLDING_INNER and pos.pending_exit is None:
            self.exit_machine._issue_exit(
                pos=pos,
                reason=PositionLifecycleState.EXIT_ALL_TIMESTOP,
                sell_fraction=pos.remaining_fraction,
                slot=state.last_event_slot,
                ts=state.last_event_ts,
                price=state.last_price_sol_per_m,
                urgent=False,
                note="Pool dormant archive exit",
            )
        if pos.pending_exit is not None:
            self._spawn(self._run_sell(pos), f"sell:{state.mint[:8]}")
        return None

    def update_graduation_flag(self, mint: str, is_graduated: bool) -> None:
        if is_graduated:
            self._graduated.add(mint)
            if mint in self._closed_grad_flags:
                self._closed_grad_flags[mint] = True

    # ------------------------------------------------------------------ buy path
    async def _run_buy(self, pos: PositionRecord) -> None:
        mint = pos.mint
        ecfg = self.live_cfg.execution
        try:
            token_program = pos.token_program
            if not token_program:
                meta = await self.executor.resolve_mint_meta(mint)
                token_program = meta.token_program
                if meta.complete:
                    return self._cancel_buy(pos, "BUY_CANCELLED_CURVE_COMPLETE")
                if ecfg.reject_cashback_coins and meta.is_cashback:
                    return self._cancel_buy(pos, "BUY_CANCELLED_CASHBACK_COIN")
                if ecfg.reject_mayhem_coins and meta.is_mayhem:
                    return self._cancel_buy(pos, "BUY_CANCELLED_MAYHEM_COIN")
            pos.token_program = token_program
            fee_bps = self._fee_bps(mint)
            if ecfg.max_allowed_fee_bps > 0 and fee_bps > ecfg.max_allowed_fee_bps:
                return self._cancel_buy(pos, f"BUY_CANCELLED_HIGH_FEE_BPS:{fee_bps}")
            st_quote = self._states.get(mint)
            if (
                ecfg.max_negative_buy_slippage_pct > 0
                and st_quote is not None
                and st_quote.last_price_sol_per_m > 0
                and pos.signal_price_sol_per_m > 0
            ):
                min_ok_price = pos.signal_price_sol_per_m * (1.0 - ecfg.max_negative_buy_slippage_pct)
                if st_quote.last_price_sol_per_m < min_ok_price:
                    drop_pct = ((st_quote.last_price_sol_per_m / pos.signal_price_sol_per_m) - 1.0) * 100.0
                    return self._cancel_buy(pos, f"BUY_CANCELLED_MOMENTUM_BROKEN ({drop_pct:.2f}%)")
            if (
                ecfg.pre_buy_holder_check
                and not self.executor.simulate_only
                and hasattr(self.executor, "check_pre_buy_holder_safety")
            ):
                ok_hold, hold_reason, hold_stats = await self.executor.check_pre_buy_holder_safety(
                    mint,
                    token_program,
                    observed_buyer_ui=st_quote.wallet_cum_bought_tokens if st_quote is not None else None,
                    has_genesis=bool(st_quote.has_genesis_mint) if st_quote is not None else False,
                    max_top10_pct=ecfg.pre_buy_max_top10_pct,
                    stealth_min_pct=ecfg.pre_buy_stealth_min_pct,
                    timeout_sec=ecfg.pre_buy_holder_check_timeout_sec,
                )
                if not ok_hold:
                    self.store.record_risk_event("PRE_BUY_HOLDER_BLOCKED", f"{hold_reason} {hold_stats}", mint)
                    return self._cancel_buy(pos, hold_reason)
            spend = int(round(pos.order_sol * 1e9))
            if st_quote is not None and st_quote.last_v_sol_lamports > 0 and st_quote.last_v_tok_raw > 0:
                # Quote against actual post-trade virtual reserves so large impulse buys do not cause false slippage rejects.
                expected_tok = quote_tokens_out_for_sol_in(
                    spend, st_quote.last_v_sol_lamports, st_quote.last_v_tok_raw, fee_bps
                )
                min_tokens = max(1, int(expected_tok * max(0.0, 1.0 - pos.max_buy_slippage_pct)))
            else:
                max_price = pos.signal_price_sol_per_m * (1.0 + pos.max_buy_slippage_pct)
                min_tokens = min_tokens_out_for_max_price(spend, max_price, fee_bps)
            res = await self.executor.buy(mint, spend, min_tokens, token_program)
            self._log_order(pos, res)
            pos.buy_sig = res.sig
            if not res.ok:
                if res.status == "EXPIRED" and not self.executor.simulate_only and self.live_cfg.execution.ghost_post_expire_check_sec > 0:
                    self._spawn(self._verify_expired_buy_not_landed(mint, token_program), f"ghost-chk:{mint[:8]}")
                return self._cancel_buy(pos, f"BUY_{res.status}: {res.error[:160]}", error=True)

            tokens = res.token_delta_raw
            if tokens <= 0 and res.status == "CONFIRMED":
                tokens = await self.executor.token_balance_raw(mint, token_program)
            if tokens <= 0 and res.status == "SIMULATED":
                st = self._states.get(mint)
                if st is not None and st.last_v_sol_lamports > 0:
                    tokens = quote_tokens_out_for_sol_in(spend, st.last_v_sol_lamports, st.last_v_tok_raw, fee_bps)
                else:
                    tokens = min_tokens
            if tokens <= 0:
                return self._cancel_buy(pos, "BUY_CONFIRMED_BUT_ZERO_TOKENS", error=True)
            cost = -res.lamports_delta if res.lamports_delta < 0 else spend
            price = res.price_sol_per_m if res.price_sol_per_m > 0 else (cost / 1e9) / (tokens / 1e6) * 1e6
            pos.held_token_raw = int(tokens)
            pos.cost_lamports = int(cost)
            fill_slot = res.slot or pos.signal_slot
            fill_ts = res.block_time or int(time.time())
            self.exit_machine.confirm_buy_fill(
                pos,
                fill_slot=fill_slot,
                fill_ts=fill_ts,
                fill_price_sol_per_m=price,
            )
            st_snap = self._states.get(mint)
            if st_snap is not None:
                pos.anchor_cohort_init = st_snap.snapshot_anchor_cohort(min_whale_sol=ecfg.cohort_min_whale_sol)
            self.active_positions[mint] = pos
            if self.audit is not None:
                slip_pct = ((price / pos.signal_price_sol_per_m) - 1.0) * 100.0 if pos.signal_price_sol_per_m > 0 else 0.0
                self.audit.record_decision(
                    "BUY_FILLED",
                    mint=mint,
                    symbol=pos.token_symbol,
                    structure=pos.structure,
                    branch=pos.branch,
                    order_sol=round(cost / 1e9, 6),
                    fill_slot=fill_slot,
                    slot_lag=max(0, fill_slot - pos.signal_slot),
                    signal_price=pos.signal_price_sol_per_m,
                    fill_price=price,
                    entry_slippage_pct=round(slip_pct, 2),
                    latency_ms=round(res.latency_ms, 1),
                    sig=res.sig,
                )
            self._notify(pos)
            self._alert(
                f"BUY {pos.structure} {mint[:8]}… {cost / 1e9:.4f} SOL @ {price:.5f} SOL/M "
                f"({res.latency_ms:.0f} ms) sig={res.sig[:12]}…"
            )

            # Immediately evaluate latched emergency dumps or adverse curve moves that occurred while buy confirmed!
            latched_note = self._pending_emergency_notes.pop(mint, None)
            st_cur = self._states.get(mint)
            if latched_note is not None:
                cur_p = st_cur.last_price_sol_per_m if (st_cur is not None and st_cur.last_price_sol_per_m > 0) else price
                self.exit_machine._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                    sell_fraction=pos.remaining_fraction,
                    slot=st_cur.last_event_slot if st_cur is not None else fill_slot,
                    ts=st_cur.last_event_ts if st_cur is not None else fill_ts,
                    price=cur_p,
                    urgent=True,
                    note=latched_note,
                )
                self._spawn(self._run_sell(pos), f"sell:{mint[:8]}")
            elif st_cur is not None and st_cur.last_price_sol_per_m > 0 and st_cur.last_event_slot > fill_slot:
                synth_tick = TickUpdateResult(
                    is_valid_inner_swap=not st_cur.is_outer_pool,
                    is_outer_pool_swap=st_cur.is_outer_pool,
                )
                inst = self.exit_machine.evaluate_tick(pos, st_cur, synth_tick, st_cur.last_event_slot, st_cur.last_event_ts)
                if inst is not None and pos.pending_exit is not None:
                    self._spawn(self._run_sell(pos), f"sell:{mint[:8]}")
        except Exception as exc:  # noqa: BLE001
            log.exception("buy task failed for %s", mint)
            self._cancel_buy(pos, f"BUY_EXCEPTION: {type(exc).__name__}: {exc}", error=True)
        finally:
            self._pending_buys.pop(mint, None)
            self._pending_emergency_notes.pop(mint, None)

    def _cancel_buy(self, pos: PositionRecord, reason: str, error: bool = False) -> None:
        pos.state = PositionLifecycleState.IDLE
        pos.exit_reason = reason
        pos.last_error = reason if error else ""
        self.cancelled_buys.append(pos)
        if len(self.cancelled_buys) > self._MAX_CLOSED_MEM:
            del self.cancelled_buys[: len(self.cancelled_buys) - self._MAX_CLOSED_MEM]
        self._pending_buys.pop(pos.mint, None)
        self._pending_emergency_notes.pop(pos.mint, None)
        self._track_missed_signal(
            mint=pos.mint,
            symbol=pos.token_symbol,
            structure=pos.structure,
            branch=pos.branch,
            signal_price=pos.signal_price_sol_per_m,
            reason=reason,
        )
        if self.audit is not None:
            self.audit.record_decision(
                "BUY_CANCELLED",
                mint=pos.mint,
                symbol=pos.token_symbol,
                structure=pos.structure,
                branch=pos.branch,
                signal_price=pos.signal_price_sol_per_m,
                reason=reason,
            )
        self._notify(pos)
        if error:
            self._alert(f"buy failed {pos.mint[:8]}… {reason}", "error")

    # ------------------------------------------------------------------ sell path
    def _ref_price(self, pos: PositionRecord, venue: str) -> float:
        if venue == "AMM":
            return self._amm_prices.get(pos.mint, 0.0) or (pos.pending_exit.trigger_price_sol_per_m if pos.pending_exit else 0.0)
        st = self._states.get(pos.mint)
        if st is not None and st.last_price_sol_per_m > 0:
            return st.last_price_sol_per_m
        return pos.pending_exit.trigger_price_sol_per_m if pos.pending_exit else 0.0

    async def _run_sell(self, pos: PositionRecord) -> None:
        mint = pos.mint
        if mint in self._sell_inflight:
            return
        self._sell_inflight.add(mint)
        ecfg = self.live_cfg.execution
        try:
            for attempt in range(1, ecfg.max_sell_attempts + 1):
                inst = pos.pending_exit
                if inst is None or pos.held_token_raw <= 0:
                    break
                venue = "AMM" if (pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG or mint in self._graduated) else "CURVE"
                rem = max(pos.remaining_fraction, 1e-9)
                selling_all = inst.sell_fraction >= rem - 1e-6
                tokens = pos.held_token_raw if selling_all else int(pos.held_token_raw * min(1.0, inst.sell_fraction / rem))
                if tokens <= 0:
                    break
                if venue == "AMM" and mint not in self._amm_prices:
                    try:
                        p_amm = await self.executor.amm_price(mint)
                        if p_amm > 0:
                            self._amm_prices[mint] = p_amm
                    except Exception:  # noqa: BLE001
                        pass
                ref = self._ref_price(pos, venue)
                min_out = min_sol_out_for_price(tokens, ref, inst.max_slippage_pct, self._fee_bps(mint))

                if self.executor.simulate_only:
                    est = int(tokens / 1e12 * ref * 1e9 * (10_000 - self._fee_bps(mint)) / 10_000)
                    res = OrderResult(True, "SIMULATED", "SELL", venue, sig=f"DRYRUN_SELL_{mint[:8]}_{attempt}", lamports_delta=est, token_delta_raw=-tokens, price_sol_per_m=ref)
                elif venue == "AMM":
                    res = await self.executor.sell_amm(
                        mint, tokens, min_out, pos.token_program, inst.priority_fee_lamports, inst.urgent_zero_ms,
                        close_base_ata=selling_all and attempt <= 3,
                    )
                else:
                    res = await self.executor.sell_curve(
                        mint, tokens, min_out, pos.token_program, inst.priority_fee_lamports, inst.urgent_zero_ms,
                        close_ata=selling_all and attempt <= 3,
                    )
                self._log_order(pos, res, attempt)
                if res.ok:
                    self._apply_sell_fill(pos, res, tokens, ref)
                    break

                pos.last_error = f"SELL_{res.status}: {res.error[:200]}"
                await self._diagnose_sell_failure(pos, res)
                if pos.held_token_raw <= 0:
                    break
                # During the 1-3 slot bonding-curve -> PumpSwap migration window, wait briefly without blowing slippage to 100%!
                if venue == "AMM" and res.error == "pumpswap pool not found" and attempt <= 2:
                    await asyncio.sleep(0.5)
                    continue
                self.exit_machine.escalate_now(pos)
                await asyncio.sleep(0.15)
            else:
                self._alert(f"SELL STUCK {mint[:8]}… after {ecfg.max_sell_attempts} attempts: {pos.last_error}", "error")
        except Exception as exc:  # noqa: BLE001
            log.exception("sell task failed for %s", mint)
            pos.last_error = f"SELL_EXCEPTION: {type(exc).__name__}: {exc}"
        finally:
            self._sell_inflight.discard(mint)
            if mint in self.active_positions:
                self.store.upsert_position(pos)

    async def _diagnose_sell_failure(self, pos: PositionRecord, res: OrderResult) -> None:
        mint = pos.mint
        try:
            if res.venue == "CURVE":
                meta = await self.executor.resolve_mint_meta(mint, refresh=True)
                if meta.complete:
                    self._graduated.add(mint)
            bal = await self.executor.token_balance_raw(mint, pos.token_program)
            if bal != pos.held_token_raw:
                pos.held_token_raw = bal
            if bal <= 0:
                # Tokens are gone (earlier sell landed late or manual intervention): close at known proceeds.
                self._finalize_close(pos, int(time.time()), reason_suffix="ZERO_BALANCE_RECONCILED")
        except Exception:  # noqa: BLE001
            log.warning("sell diagnosis failed for %s", mint)

    def _apply_sell_fill(self, pos: PositionRecord, res: OrderResult, tokens_requested: int, ref_price: float) -> None:
        sold = -res.token_delta_raw if res.token_delta_raw < 0 else tokens_requested
        exit_price = res.price_sol_per_m if res.price_sol_per_m > 0 else ref_price
        if res.lamports_delta > 0:
            proceeds = res.lamports_delta
        else:
            # Guard against `tx_body_unavailable` when pre-trade balance was unknown: estimate net SOL proceeds
            # instead of booking 0 lamports (-100% fake loss that would trip RiskManager daily/streak breakers).
            fee_mult = max(0.0, (10_000 - self._fee_bps(pos.mint)) / 10_000.0)
            proceeds = max(0, int(round((sold / 1e12) * max(0.0, exit_price) * fee_mult * 1e9)))
            if res.error == "tx_body_unavailable":
                pos.last_error = "SELL_CONFIRMED_TX_BODY_UNAVAILABLE_ESTIMATED"
        pos.proceeds_lamports += int(proceeds)
        pos.held_token_raw = max(0, pos.held_token_raw - int(sold))
        if res.sig:
            pos.exit_sigs.append(res.sig)
        ts = res.block_time or int(time.time())
        self.exit_machine.confirm_exit_fill(pos, exit_slot=res.slot, exit_ts=ts, exit_price_sol_per_m=max(1e-12, exit_price))
        if pos.state == PositionLifecycleState.CLOSED:
            self._finalize_close(pos, ts)
        else:
            self._notify(pos)
            self._alert(f"PARTIAL SELL {pos.mint[:8]}… locked, remaining={pos.remaining_fraction:.0%} ({pos.held_token_raw} raw)")

    def _finalize_close(self, pos: PositionRecord, ts: int, reason_suffix: str = "") -> None:
        if pos.mint not in self.active_positions:
            return
        net = pos.proceeds_lamports - pos.cost_lamports
        pos.state = PositionLifecycleState.CLOSED
        pos.pending_exit = None
        pos.remaining_fraction = 0.0
        if reason_suffix:
            pos.exit_reason = f"{pos.exit_reason}|{reason_suffix}" if pos.exit_reason else reason_suffix
        pos.realized_net_sol = round(net / 1e9, 9)
        pos.realized_pnl_pct = round((net / pos.cost_lamports) * 100.0, 3) if pos.cost_lamports > 0 else 0.0
        del self.active_positions[pos.mint]
        self.closed_positions.append(pos)
        self._closed_grad_flags[pos.mint] = pos.mint in self._graduated
        if len(self.closed_positions) > self._MAX_CLOSED_MEM:
            dropped = self.closed_positions[: len(self.closed_positions) - self._MAX_CLOSED_MEM]
            del self.closed_positions[: len(self.closed_positions) - self._MAX_CLOSED_MEM]
            for dp in dropped:
                if dp.mint not in self.active_positions:
                    self._closed_grad_flags.pop(dp.mint, None)
        # Daily PnL buckets use the same wall clock as RiskManager (not chain block time).
        self.store.record_closed_trade(pos, int(time.time()))
        self.risk.record_trade_result(pos.realized_net_sol)
        if self.audit is not None:
            hold_sec = max(0, int(ts - pos.fill_ts)) if (ts and pos.fill_ts) else 0
            self.audit.record_decision(
                "POSITION_CLOSED",
                mint=pos.mint,
                symbol=pos.token_symbol,
                structure=pos.structure,
                branch=pos.branch,
                order_sol=round(pos.cost_lamports / 1e9, 6),
                fill_price=pos.fill_price_sol_per_m,
                peak_price=pos.peak_price_sol_per_m,
                outer_peak_price=pos.outer_peak_price,
                exit_price=pos.exit_price_sol_per_m,
                exit_reason=pos.exit_reason,
                hold_sec=hold_sec,
                realized_pnl_pct=pos.realized_pnl_pct,
                realized_net_sol=pos.realized_net_sol,
                is_graduated=pos.mint in self._graduated,
            )
        self._notify(pos)
        self._alert(
            f"CLOSE {pos.structure} {pos.mint[:8]}… {pos.exit_reason} net {pos.realized_net_sol:+.4f} SOL "
            f"({pos.realized_pnl_pct:+.1f}%) | day {self.risk.daily_net_sol:+.4f} SOL"
        )

    # ------------------------------------------------------------------ ghost position reconciler
    async def _verify_expired_buy_not_landed(self, mint: str, token_program: str) -> None:
        """After a 2s buy EXPIRED, re-check wallet balance once after a short delay to catch late-landed ghost buys."""
        delay = max(0.0, float(self.live_cfg.execution.ghost_post_expire_check_sec))
        if delay > 0:
            await asyncio.sleep(delay)
        if self._stop or mint in self.active_positions or mint in self._pending_buys or mint in self._sell_inflight or mint in self._ghost_flattening:
            return
        try:
            bal = await self.executor.token_balance_raw(mint, token_program)
        except Exception:  # noqa: BLE001
            return
        if bal > 0:
            await self._handle_ghost_token(mint, token_program, bal, source="EXPIRED_BUY_RECHECK")

    async def reconcile_ghost_positions(self) -> int:
        """Scan wallet SPL/Token-2022 balances for unmanaged (orphan/ghost) tokens and auto-flatten them."""
        if self.executor.simulate_only or not hasattr(self.executor, "list_wallet_token_balances"):
            return 0
        try:
            balances = await self.executor.list_wallet_token_balances()
        except Exception:  # noqa: BLE001
            return 0
        _IGNORED_MINTS = {
            str(WSOL_MINT),
            "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",  # USDC
            "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",  # USDT
        }
        detected = 0
        for mint, token_program, raw_bal in balances:
            if (
                raw_bal <= 0
                or mint in _IGNORED_MINTS
                or mint in self.active_positions
                or mint in self._pending_buys
                or mint in self._sell_inflight
                or mint in self._ghost_flattening
            ):
                continue
            detected += 1
            await self._handle_ghost_token(mint, token_program, raw_bal, source="WALLET_SCAN")
        return detected

    async def _handle_ghost_token(self, mint: str, token_program: str, raw_bal: int, source: str) -> None:
        if mint in self._ghost_flattening:
            return
        self._ghost_flattening.add(mint)
        try:
            self.ghost_stats["detected"] += 1
            detail = f"source={source} raw_bal={raw_bal}"
            self.store.record_risk_event("GHOST_POSITION_DETECTED", detail, mint)
            if self.audit is not None:
                self.audit.record_decision("GHOST_POSITION_DETECTED", mint=mint, raw_bal=raw_bal, source=source)
            self._alert(f"GHOST POSITION DETECTED {mint[:8]}… ({detail})", "risk")
            if not self.live_cfg.execution.ghost_auto_flatten:
                return
            is_grad = mint in self._graduated
            try:
                meta = await self.executor.resolve_mint_meta(mint, refresh=True)
                if meta.token_program:
                    token_program = meta.token_program
                if meta.complete:
                    is_grad = True
                    self._graduated.add(mint)
            except Exception:  # noqa: BLE001
                pass
            prio = int(self.cfg.exit.priority_fee_escalation_lamports[-1])
            if is_grad:
                res = await self.executor.sell_amm(
                    mint, raw_bal, 1, token_program, prio, urgent=True, close_base_ata=True
                )
            else:
                res = await self.executor.sell_curve(
                    mint, raw_bal, 1, token_program, prio, urgent=True, close_ata=True
                )
            if res.ok:
                self.ghost_stats["flattened"] += 1
                self.store.record_risk_event("GHOST_POSITION_FLATTENED", f"sig={res.sig[:16]} lam={res.lamports_delta}", mint)
                if self.audit is not None:
                    self.audit.record_decision(
                        "GHOST_POSITION_FLATTENED",
                        mint=mint,
                        venue=res.venue,
                        sig=res.sig,
                        lamports_delta=res.lamports_delta,
                        source=source,
                    )
                self._alert(f"GHOST FLATTENED {mint[:8]}… +{res.lamports_delta / 1e9:.4f} SOL ({res.venue})", "fill")
            else:
                self.ghost_stats["failed"] += 1
                self.store.record_risk_event("GHOST_FLATTEN_FAILED", res.error[:200], mint)
                self._alert(f"GHOST FLATTEN FAILED {mint[:8]}… {res.error[:120]}", "error")
        finally:
            self._ghost_flattening.discard(mint)

    # ------------------------------------------------------------------ background maintenance
    async def maintenance_loop(self, engine_pools: Optional[Dict[str, TokenLiveState]] = None) -> None:
        ecfg = self.live_cfg.execution
        last_bal = 0.0
        last_ghost = 0.0
        while not self._stop:
            try:
                await self.maintenance_once(engine_pools)
                now_m = time.monotonic()
                if now_m - last_bal >= ecfg.wallet_balance_refresh_sec:
                    last_bal = now_m
                    await self.executor.refresh_balance()
                if ecfg.ghost_reconcile_interval_sec > 0 and (now_m - last_ghost) >= ecfg.ghost_reconcile_interval_sec:
                    last_ghost = now_m
                    await self.reconcile_ghost_positions()
            except Exception:  # noqa: BLE001
                log.exception("maintenance tick failed")
            await asyncio.sleep(ecfg.moonbag_poll_sec)

    async def maintenance_once(self, engine_pools: Optional[Dict[str, TokenLiveState]] = None) -> None:
        now = int(time.time())
        for m_miss, rec in list(self._missed_signals.items()):
            st_m = (engine_pools or {}).get(m_miss) or self._states.get(m_miss)
            if st_m is not None:
                self._update_missed_signal_tick(st_m, now)
            elif now - rec["created_ts"] >= 60:
                self._finalize_missed_signal(m_miss)
        for mint, pos in list(self.active_positions.items()):
            if mint in self._sell_inflight:
                continue
            ecfg = self.live_cfg.execution
            st_live = (engine_pools or {}).get(mint) or self._states.get(mint)
            need_cohort_rpc = (
                pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG
                or st_live is None
                or st_live.is_outer_pool
                or st_live.is_graduated
            )
            if (
                ecfg.cohort_exit_enabled
                and need_cohort_rpc
                and pos.anchor_cohort_init
                and hasattr(self.executor, "poll_cohort_offload_ratio")
            ):
                polled_off = await self.executor.poll_cohort_offload_ratio(mint, pos.token_program, pos.anchor_cohort_init)
                if polled_off is not None:
                    pos.anchor_offload_ratio = max(pos.anchor_offload_ratio, polled_off)
            if pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG:
                price = await self.executor.amm_price(mint)
                if price <= 0:
                    continue
                self._amm_prices[mint] = price
                if pos.pending_exit is None:
                    prev_open, prev_peak = pos.outer_open_price, pos.outer_peak_price
                    fake = SimpleNamespace(
                        outer_last_price_sol_per_m=price,
                        outer_open_price_sol_per_m=pos.outer_open_price or price,
                    )
                    self.exit_machine.evaluate_tick(pos, fake, TickUpdateResult(is_outer_pool_swap=True), 0, now)  # type: ignore[arg-type]
                    if pos.pending_exit is None and (
                        pos.outer_open_price != prev_open or pos.outer_peak_price != prev_peak
                    ):
                        # Persist moonbag open anchor & 20x+ trailing peak high-water mark across restarts!
                        self.store.upsert_position(pos)
            elif pos.pending_exit is None and pos.state == PositionLifecycleState.HOLDING_INNER:
                req_off = ecfg.cohort_outer_offload_exit_ratio if pos.inner_tp1_done else ecfg.cohort_offload_exit_ratio
                if ecfg.cohort_exit_enabled and pos.anchor_cohort_init and pos.anchor_offload_ratio >= req_off:
                    st_c = self._states.get(mint)
                    self.exit_machine._issue_exit(
                        pos=pos,
                        reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                        sell_fraction=pos.remaining_fraction,
                        slot=0,
                        ts=now,
                        price=(st_c.last_price_sol_per_m if st_c is not None and st_c.last_price_sol_per_m > 0 else pos.fill_price_sol_per_m),
                        urgent=True,
                        note=f"Polled cohort ATA offload={pos.anchor_offload_ratio:.0%} >= {req_off:.0%}",
                    )
                in_engine = engine_pools is None or mint in engine_pools
                hold_elapsed = (now - pos.fill_ts) if pos.fill_ts > 0 else 0
                stale = pos.fill_ts > 0 and hold_elapsed > pos.max_hold_sec + 60
                if stale or ((not in_engine) and hold_elapsed >= pos.max_hold_sec):
                    st = self._states.get(mint)
                    self.exit_machine._issue_exit(
                        pos=pos,
                        reason=PositionLifecycleState.EXIT_ALL_TIMESTOP,
                        sell_fraction=pos.remaining_fraction,
                        slot=0,
                        ts=now,
                        price=st.last_price_sol_per_m if st is not None else pos.fill_price_sol_per_m,
                        urgent=False,
                        note="Maintenance stale-position exit",
                    )
            if pos.pending_exit is not None and mint not in self._sell_inflight:
                self._spawn(self._run_sell(pos), f"sell:{mint[:8]}")

    async def recover_open_positions(self) -> int:
        """Restore unclosed positions from SQLite and reconcile token balances on-chain."""
        restored = 0
        for pos in self.store.load_open_positions(mode=self.mode):
            meta = None
            if not pos.token_program:
                try:
                    meta = await self.executor.resolve_mint_meta(pos.mint, refresh=True)
                    pos.token_program = meta.token_program
                except Exception:  # noqa: BLE001
                    pass
            try:
                bal = await self.executor.token_balance_raw(pos.mint, pos.token_program)
            except Exception:  # noqa: BLE001
                bal = pos.held_token_raw
            if pos.state == PositionLifecycleState.PENDING_BUY:
                if bal <= 0:
                    pos.state = PositionLifecycleState.IDLE
                    pos.exit_reason = "RECOVERED_UNFILLED_BUY"
                    self.store.upsert_position(pos)
                    continue
                self.exit_machine.confirm_buy_fill(pos, pos.signal_slot, int(time.time()), pos.signal_price_sol_per_m)
                pos.cost_lamports = pos.cost_lamports or int(pos.order_sol * 1e9)
            pos.held_token_raw = bal
            pos.pending_exit = None
            if bal <= 0:
                self.active_positions[pos.mint] = pos
                self._finalize_close(pos, int(time.time()), "RECOVERED_ZERO_BALANCE")
                continue
            try:
                if meta is None:
                    meta = await self.executor.resolve_mint_meta(pos.mint, refresh=True)
                if meta.complete:
                    self._graduated.add(pos.mint)
            except Exception:  # noqa: BLE001
                pass
            self.active_positions[pos.mint] = pos
            restored += 1
        return restored

    async def close_position(self, mint: str, reason: str = "MANUAL_CLOSE") -> bool:
        """Close a single active position immediately with urgent 0ms priority."""
        pos = self.active_positions.get(mint)
        if pos is None:
            return False
        if mint in self._sell_inflight:
            return True
        if pos.pending_exit is None:
            self.exit_machine._issue_exit(
                pos=pos,
                reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                sell_fraction=pos.remaining_fraction,
                slot=0,
                ts=int(time.time()),
                price=self._ref_price(pos, "CURVE") or pos.fill_price_sol_per_m,
                urgent=True,
                note=reason,
            )
        task = self._spawn(self._run_sell(pos), f"close:{mint[:8]}")
        await asyncio.gather(task, return_exceptions=True)
        return True

    async def flatten_all(self, reason: str = "MANUAL_FLATTEN") -> int:
        n = 0
        for pos in list(self.active_positions.values()):
            if pos.mint in self._sell_inflight:
                continue
            if pos.pending_exit is None:
                self.exit_machine._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                    sell_fraction=pos.remaining_fraction,
                    slot=0,
                    ts=int(time.time()),
                    price=self._ref_price(pos, "CURVE") or pos.fill_price_sol_per_m,
                    urgent=True,
                    note=reason,
                )
            self._spawn(self._run_sell(pos), f"flatten:{pos.mint[:8]}")
            n += 1
        await self.drain()
        return n

    def stop(self) -> None:
        self._stop = True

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

    # ------------------------------------------------------------------ reporting
    def summary(self) -> Dict[str, Any]:
        n = len(self.closed_positions)
        base: Dict[str, Any] = {
            "mode": self.mode,
            "wallet": self.executor.wallet_str,
            "wallet_balance_sol": self.executor.balance_sol,
            "closed_trades": n,
            "active_positions": len(self.active_positions),
            "pending_buys": len(self._pending_buys),
            "sells_in_flight": len(self._sell_inflight),
            "cancelled_buys": len(self.cancelled_buys),
            "rejected_signals": self.rejected_signals,
            "open_exposure_sol": round(self.open_exposure_sol(), 6),
            "ghost_reconciler": dict(self.ghost_stats),
            "adverse_selection": self.adverse_selection_summary(),
            "risk": self.risk.snapshot(),
        }
        if n == 0:
            base.update({"win_rate_pct": 0.0, "grad_rate_pct": 0.0, "mean_ev_pct": 0.0, "median_ev_pct": 0.0, "profit_factor": 0.0, "total_net_sol": 0.0})
            return base
        arr = np.array([p.realized_pnl_pct for p in self.closed_positions], dtype=np.float64)
        wins, losses = arr[arr > 0], arr[arr <= 0]
        pf = float(wins.sum() / max(1e-6, abs(losses.sum()))) if len(wins) > 0 else 0.0
        grads = [1 if self._closed_grad_flags.get(p.mint, False) else 0 for p in self.closed_positions]
        base.update(
            {
                "win_rate_pct": round(float((arr > 0).mean() * 100.0), 2),
                "grad_rate_pct": round(float(np.mean(grads) * 100.0), 2),
                "mean_ev_pct": round(float(arr.mean()), 3),
                "median_ev_pct": round(float(np.median(arr)), 3),
                "profit_factor": round(min(99.9, pf), 3),
                "total_net_sol": round(sum(p.realized_net_sol for p in self.closed_positions), 6),
            }
        )
        return base
