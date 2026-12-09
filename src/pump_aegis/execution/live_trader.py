"""Live / canary / dryrun Auto-Bot trader with 0ms stream fast-confirm, cohort exits & ghost reconciler."""
from __future__ import annotations
import asyncio
from collections import OrderedDict, deque
import logging
import time
from typing import Any, Awaitable, Callable, Deque, Dict, Optional
from pump_aegis.chain.constants import WSOL_MINT
from pump_aegis.config import StrategyConfig
from pump_aegis.execution._trader_common import TraderMixin
from pump_aegis.execution.curve_math import min_sol_out_for_price, min_tokens_out_for_max_price, quote_tokens_out_for_sol_in
from pump_aegis.execution.order_executor import OrderResult, PumpOrderExecutor
from pump_aegis.live_config import LiveConfig
from pump_aegis.models import EventKind, PositionLifecycleState, PositionRecord, SignalCard
from pump_aegis.risk.risk_manager import RiskManager
from pump_aegis.state.persistence import TradeStore
from pump_aegis.state.token_live_state import TickUpdateResult, TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine
log = logging.getLogger("pump_aegis.live")
AlertFn = Callable[[str], Awaitable[Any]]
PositionListener = Callable[[PositionRecord], None]
_IGNORED_GHOST_MINTS = frozenset({str(WSOL_MINT), "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"})
_BRANCH_EV_BPS: Dict[str, int] = {"S2_VELOCITY_SURGE": 410, "S2_B_VWAP_CONSOLIDATION": 384, "S1_B_CLEAN_WASHOUT": 269, "S2": 384, "S1": 269, "S3": 190}

class LiveTrader(TraderMixin):
    _MAX_CLOSED_MEM, _MAX_STATE_CACHE = 5_000, 4_096
    def __init__(self, cfg: StrategyConfig, exit_machine: ExitStateMachine, executor: PumpOrderExecutor, risk: RiskManager, store: TradeStore, live_cfg: LiveConfig, mode: str, alert_fn: Optional[AlertFn] = None) -> None:
        self._init_trader_common()
        self.cfg, self.exit_machine, self.executor = cfg, exit_machine, executor
        self.risk, self.store, self.live_cfg, self.mode, self.alert_fn = risk, store, live_cfg, mode, alert_fn
        self.position_listener: Optional[PositionListener] = None
        self.audit: Optional[Any] = None
        self._pending_buys: Dict[str, PositionRecord] = {}
        self.active_positions: Dict[str, PositionRecord] = {}
        self.closed_positions, self.cancelled_buys = [], []
        self._sell_inflight, self._ghost_flattening, self._graduated, self._tasks = set(), set(), set(), set()
        self._states: "OrderedDict[str, TokenLiveState]" = OrderedDict()
        self._amm_prices: Dict[str, float] = {}
        self.order_log: Deque[Dict[str, Any]] = deque(maxlen=200)
        self.rejected_signals, self.l2_rpc_bypasses, self._stop = 0, 0, False
        self.ghost_stats: Dict[str, int] = {"detected": 0, "flattened": 0, "failed": 0}
    def _remember_state(self, state: TokenLiveState) -> None:
        self._states[state.mint] = state
        self._states.move_to_end(state.mint)
        while len(self._states) > self._MAX_STATE_CACHE:
            evicted, _ = self._states.popitem(last=False)
            if evicted not in self.active_positions:
                self._amm_prices.pop(evicted, None)
    def _spawn(self, coro: Awaitable[Any], name: str) -> asyncio.Task:
        task = asyncio.get_running_loop().create_task(coro, name=name)
        self._tasks.add(task)
        task.add_done_callback(lambda t: (self._tasks.discard(t), log.exception("task %s crashed", name, exc_info=t.exception()) if (not t.cancelled() and t.exception() is not None) else None))
        return task
    async def drain(self, timeout: float = 30.0) -> None:
        end = time.monotonic() + timeout
        while self._tasks and time.monotonic() < end:
            await asyncio.wait(list(self._tasks), timeout=max(0.01, end - time.monotonic()))
    def _alert(self, text: str, kind: str = "fill") -> None:
        a = self.live_cfg.alerts
        if self.alert_fn is None or not a.telegram_enabled or (kind == "fill" and not a.notify_fills) or (kind == "error" and not a.notify_errors) or (kind == "risk" and not a.notify_risk):
            return
        try: self._spawn(self.alert_fn(f"[{self.mode.upper()}] {text}"), "alert")
        except RuntimeError: pass
    def _notify(self, pos: PositionRecord) -> None:
        self.store.upsert_position(pos)
        if self.position_listener is not None:
            try: self.position_listener(pos)
            except Exception: log.exception("position listener failed")
    def _log_order(self, pos: PositionRecord, res: OrderResult, attempt: int = 1) -> None:
        self.order_log.appendleft({"ts": int(time.time()), "mint": pos.mint, "side": res.side, "venue": res.venue, "status": res.status, "sig": res.sig, "lamports_delta": res.lamports_delta, "token_delta_raw": res.token_delta_raw, "price_sol_per_m": round(res.price_sol_per_m, 8), "latency_ms": round(res.latency_ms, 1), "senders": res.senders_accepted, "error": res.error[:300], "attempt": attempt})
        if res.sig:
            self.store.record_fill(res.sig, pos.mint, res.side, res.venue, res.status, self.mode, res.lamports_delta, res.token_delta_raw, res.price_sol_per_m, res.slot, attempt, res.error[:500])
    def _fee_bps(self, mint: str) -> int:
        return st.fee_bps_total if ((st := self._states.get(mint)) is not None and st.fee_bps_total > 0) else self.live_cfg.execution.default_total_fee_bps
    def open_exposure_sol(self) -> float:
        return sum((p.cost_lamports / 1e9) * max(0.0, p.remaining_fraction) for p in self.active_positions.values()) + sum(p.order_sol for p in self._pending_buys.values())
    def on_bot_signal(self, card: SignalCard, state: Optional[TokenLiveState] = None) -> Optional[PositionRecord]:
        mint = card.mint
        if self._stop or mint in self._pending_buys or mint in self.active_positions:
            return None
        if state is not None:
            self._remember_state(state)
        pos, rsn, is_proto = self._validate_and_size_signal(card, state, self.live_cfg.execution, self.risk, len(self.active_positions) + len(self._pending_buys), self.open_exposure_sol(), self.executor.balance_sol, self.live_cfg.risk.order_sol)
        if pos is None:
            self.rejected_signals += 1
            if is_proto: self.store.record_risk_event("ENTRY_REJECTED", rsn, mint)
            elif rsn.startswith(("DAILY_LOSS", "KILL_SWITCH", "LOSS_STREAK")): self._alert(f"entry blocked {mint[:8]}… {rsn}", "risk")
            return None
        pos.mode = self.mode
        self._pending_buys[mint] = pos
        self._pending_emergency_notes.pop(mint, None)
        self.store.upsert_position(pos)
        if self.audit is not None:
            self.audit.record_decision("PENDING_BUY_CREATED", mint=mint, symbol=card.token_symbol, structure=card.structure, branch=card.branch, order_sol=pos.order_sol, signal_slot=card.slot, signal_price=card.signal_price_sol_per_m, max_buy_slippage_pct=pos.max_buy_slippage_pct)
        self._spawn(self._run_buy(pos), f"buy:{mint[:8]}")
        return pos
    def on_self_trade_event(self, ev: Any) -> bool:
        sig = str(getattr(ev, "tx_sig", "") or getattr(ev, "signature", "") or "")
        if not sig or not hasattr(self.executor, "notify_stream_fill"):
            return False
        raw_tok, raw_lam = int(getattr(ev, "raw_token_units", 0) or 0), int(getattr(ev, "raw_lamports", 0) or 0)
        tok_ui, sol_amt = float(getattr(ev, "token_amount_ui", 0.0) or 0.0), float(getattr(ev, "sol_amount", 0.0) or 0.0)
        price = (sol_amt / (tok_ui * 1e-6)) if (tok_ui > 0 and sol_amt > 0) else 0.0
        kind = getattr(ev, "kind", None)
        is_buy = (kind == EventKind.BUY) or (kind == 1) or (str(getattr(kind, "name", "")) == "BUY") or (str(getattr(kind, "value", "")) == "BUY")
        fee_bps = int(getattr(ev, "fee_bps_total", 0) or 0) or self._fee_bps(str(getattr(ev, "mint", "") or ""))
        fee_lam = (raw_lam * fee_bps) // 10_000 if (raw_lam > 0 and fee_bps > 0) else 0
        return self.executor.notify_stream_fill(sig, slot=int(getattr(ev, "slot", 0) or 0), block_time=int(getattr(ev, "block_time", 0) or 0), lamports_delta=-(raw_lam + fee_lam) if is_buy else max(0, raw_lam - fee_lam), token_delta_raw=raw_tok if is_buy else -raw_tok, price_sol_per_m=price)
    def on_tick(self, state: TokenLiveState, tick_res: TickUpdateResult, slot: int, block_time: int) -> Optional[PositionRecord]:
        mint = state.mint
        if mint in self._missed_signals:
            self._update_missed_signal_tick(state, block_time or int(time.time()))
        if mint in self._post_exit_signals:
            self._update_post_exit_tick(state, block_time or int(time.time()))
        pos = self.active_positions.get(mint)
        if pos is None and mint not in self._pending_buys:
            return None
        self._remember_state(state)
        ecfg = self.live_cfg.execution
        if state.is_graduated or state.is_outer_pool:
            self._graduated.add(mint)
        if (state.curve_pct >= float(getattr(ecfg, "amm_prewarm_curve_pct", 95.0)) or state.is_graduated or tick_res.migration_just_triggered) and hasattr(self.executor, "trigger_amm_prewarm"):
            self.executor.trigger_amm_prewarm(mint, (pos.token_program if pos is not None else "") or state.token_program)
        if mint in self._pending_buys and self.cfg.exit.insider_emergency_exit_on_first_sell and (tick_res.insider_sell_just_fired or tick_res.zero_buy_dump_just_fired):
            self._pending_emergency_notes[mint] = "0ms insider first-sell / zero-buy dump fired during pending buy"
        if pos is None or mint in self._sell_inflight or pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG:
            return None
        prev_state = pos.state
        if self._eval_exit_tick(pos, state, tick_res, slot, block_time, ecfg) is not None and pos.pending_exit is not None:
            self._spawn(self._run_sell(pos), f"sell:{mint[:8]}")
        elif pos.state != prev_state:
            self._notify(pos)
        return None
    def force_settle_dormant_pool(self, state: TokenLiveState) -> Optional[PositionRecord]:
        pos = self.active_positions.get(state.mint)
        if pos is None or state.mint in self._sell_inflight:
            return None
        if pos.state == PositionLifecycleState.HOLDING_INNER and pos.pending_exit is None:
            self.exit_machine._issue_exit(pos, PositionLifecycleState.EXIT_ALL_TIMESTOP, pos.remaining_fraction, state.last_event_slot, state.last_event_ts, state.last_price_sol_per_m, False, "Pool dormant archive exit")
        if pos.pending_exit is not None:
            self._spawn(self._run_sell(pos), f"sell:{state.mint[:8]}")
        return None
    async def _run_buy(self, pos: PositionRecord) -> None:
        mint, ecfg = pos.mint, self.live_cfg.execution
        try:
            if not (tp := pos.token_program):
                meta = await self.executor.resolve_mint_meta(mint)
                tp = meta.token_program
                if meta.complete: return self._cancel_buy(pos, "BUY_CANCELLED_CURVE_COMPLETE")
                if ecfg.reject_cashback_coins and meta.is_cashback: return self._cancel_buy(pos, "BUY_CANCELLED_CASHBACK_COIN")
                if ecfg.reject_mayhem_coins and meta.is_mayhem: return self._cancel_buy(pos, "BUY_CANCELLED_MAYHEM_COIN")
            pos.token_program, fee_bps = tp, self._fee_bps(mint)
            if ecfg.max_allowed_fee_bps > 0 and fee_bps > ecfg.max_allowed_fee_bps:
                return self._cancel_buy(pos, f"BUY_CANCELLED_HIGH_FEE_BPS:{fee_bps}")
            st_q = self._states.get(mint)
            if ecfg.max_negative_buy_slippage_pct > 0 and st_q is not None and st_q.last_price_sol_per_m > 0 and pos.signal_price_sol_per_m > 0 and st_q.last_price_sol_per_m < pos.signal_price_sol_per_m * (1.0 - ecfg.max_negative_buy_slippage_pct):
                return self._cancel_buy(pos, f"BUY_CANCELLED_MOMENTUM_BROKEN ({((st_q.last_price_sol_per_m / pos.signal_price_sol_per_m) - 1.0) * 100.0:.2f}%)")
            async_post_hchk = False
            if ecfg.pre_buy_holder_check and not self.executor.simulate_only and hasattr(self.executor, "check_pre_buy_holder_safety"):
                closed_l2 = bool(getattr(ecfg, "pre_buy_closed_ledger_bypass", True) and st_q is not None and st_q.is_ledger_closed(float(getattr(ecfg, "pre_buy_ledger_tol_pct", 0.5))))
                if getattr(ecfg, "pre_buy_holder_check_async_post_fill", False) and not closed_l2:
                    async_post_hchk = True
                else:
                    h_coro = self.executor.check_pre_buy_holder_safety(mint, tp, observed_buyer_ui=st_q.wallet_cum_bought_tokens if st_q is not None else None, has_genesis=bool(st_q.has_genesis_mint) if st_q is not None else False, max_top10_pct=ecfg.pre_buy_max_top10_pct, stealth_min_pct=ecfg.pre_buy_stealth_min_pct, timeout_sec=ecfg.pre_buy_holder_check_timeout_sec, net_holdings_ui=st_q.wallet_net_tokens if st_q is not None else None, ledger_closed=closed_l2)
                    if not closed_l2 and hasattr(self.executor, "blockhash"):
                        (ok_h, rsn_h, h_stats), _ = await asyncio.gather(h_coro, self.executor.blockhash.get(), return_exceptions=False)
                    else:
                        ok_h, rsn_h, h_stats = await h_coro
                    if h_stats.get("bypass_rpc"): self.l2_rpc_bypasses += 1
                    if not ok_h:
                        self.store.record_risk_event("PRE_BUY_HOLDER_BLOCKED", f"{rsn_h} {h_stats}", mint)
                        return self._cancel_buy(pos, rsn_h)
            spend = int(round(pos.order_sol * 1e9))
            min_tokens = max(1, int(quote_tokens_out_for_sol_in(spend, st_q.last_v_sol_lamports, st_q.last_v_tok_raw, fee_bps) * max(0.0, 1.0 - pos.max_buy_slippage_pct))) if (st_q is not None and st_q.last_v_sol_lamports > 0 and st_q.last_v_tok_raw > 0) else min_tokens_out_for_max_price(spend, pos.signal_price_sol_per_m * (1.0 + pos.max_buy_slippage_pct), fee_bps)
            ev_bps = _BRANCH_EV_BPS.get(pos.branch) or _BRANCH_EV_BPS.get(pos.structure, 250)
            res = await (self.executor.buy(mint, spend, min_tokens, tp, signal_ev_bps=ev_bps) if getattr(self.executor, "supports_dynamic_tip", False) else self.executor.buy(mint, spend, min_tokens, tp))
            self._log_order(pos, res)
            pos.buy_sig = res.sig
            if not res.ok:
                if res.status == "EXPIRED" and not self.executor.simulate_only and ecfg.ghost_post_expire_check_sec > 0:
                    self._spawn(self._verify_expired_buy_not_landed(mint, tp), f"ghost-chk:{mint[:8]}")
                return self._cancel_buy(pos, f"BUY_{res.status}: {res.error[:160]}", error=True)
            tokens = res.token_delta_raw
            if tokens <= 0 and res.status == "CONFIRMED":
                tokens = await self.executor.token_balance_raw(mint, tp)
            if tokens <= 0 and res.status == "SIMULATED":
                st = self._states.get(mint)
                tokens = quote_tokens_out_for_sol_in(spend, st.last_v_sol_lamports, st.last_v_tok_raw, fee_bps) if (st is not None and st.last_v_sol_lamports > 0) else min_tokens
            if tokens <= 0:
                return self._cancel_buy(pos, "BUY_CONFIRMED_BUT_ZERO_TOKENS", error=True)
            cost = -res.lamports_delta if res.lamports_delta < 0 else spend
            price = res.price_sol_per_m if res.price_sol_per_m > 0 else (cost / 1e9) / (tokens / 1e6) * 1e6
            pos.held_token_raw, pos.cost_lamports = int(tokens), int(cost)
            buy_sig_fee = 0 if self.executor.simulate_only else 5_000
            pos.fee_tip_sol = round(pos.fee_tip_sol + (int(getattr(res, "priority_fee_lamports", 0)) + int(getattr(res, "tip_lamports", 0)) + buy_sig_fee) / 1e9, 9)
            fill_slot, fill_ts = res.slot or pos.signal_slot, res.block_time or int(time.time())
            st_snap = self._states.get(mint)
            self.exit_machine.confirm_buy_fill(pos, fill_slot=fill_slot, fill_ts=fill_ts, fill_price_sol_per_m=price, entry_s01_sold_tokens=getattr(st_snap, "s01_sold_tokens", 0.0) if st_snap is not None else 0.0)
            if st_snap is not None:
                pos.anchor_cohort_init = st_snap.snapshot_anchor_cohort(min_whale_sol=ecfg.cohort_min_whale_sol, min_supply_pct=float(getattr(ecfg, "cohort_min_whale_supply_pct", 0.0)))
                if st_snap.curve_pct >= float(getattr(ecfg, "amm_prewarm_curve_pct", 95.0)) and hasattr(self.executor, "trigger_amm_prewarm"):
                    self.executor.trigger_amm_prewarm(mint, tp)
            if self._scope_guard is not None:
                self._scope_guard.protect_mint(mint)
            self.active_positions[mint] = pos
            if async_post_hchk:
                self._spawn(self._post_fill_holder_check(mint, tp, dict(st_snap.wallet_cum_bought_tokens) if st_snap is not None else None, bool(st_snap.has_genesis_mint) if st_snap is not None else False, dict(st_snap.wallet_net_tokens) if st_snap is not None else None), f"post-hchk:{mint[:8]}")
            if self.audit is not None:
                slip_pct = ((price / pos.signal_price_sol_per_m) - 1.0) * 100.0 if pos.signal_price_sol_per_m > 0 else 0.0
                self.audit.record_decision("BUY_FILLED", mint=mint, symbol=pos.token_symbol, structure=pos.structure, branch=pos.branch, order_sol=round(cost / 1e9, 6), fill_slot=fill_slot, slot_lag=max(0, fill_slot - pos.signal_slot), signal_price=pos.signal_price_sol_per_m, fill_price=price, entry_slippage_pct=round(slip_pct, 2), latency_ms=round(res.latency_ms, 1), sig=res.sig)
            self._notify(pos)
            self._alert(f"BUY {pos.structure} {mint[:8]}… {cost / 1e9:.4f} SOL @ {price:.5f} SOL/M ({res.latency_ms:.0f} ms) sig={res.sig[:12]}…")
            latched, st_cur = self._pending_emergency_notes.pop(mint, None), self._states.get(mint)
            if latched is not None:
                cur_p = st_cur.last_price_sol_per_m if (st_cur is not None and st_cur.last_price_sol_per_m > 0) else price
                self.exit_machine._issue_exit(pos, PositionLifecycleState.EXIT_ALL_EMERGENCY, pos.remaining_fraction, st_cur.last_event_slot if st_cur is not None else fill_slot, st_cur.last_event_ts if st_cur is not None else fill_ts, cur_p, True, latched)
                self._spawn(self._run_sell(pos), f"sell:{mint[:8]}")
            elif st_cur is not None and st_cur.last_price_sol_per_m > 0 and st_cur.last_event_slot > fill_slot:
                synth = TickUpdateResult(is_valid_inner_swap=not st_cur.is_outer_pool, is_outer_pool_swap=st_cur.is_outer_pool)
                if self._eval_exit_tick(pos, st_cur, synth, st_cur.last_event_slot, st_cur.last_event_ts, ecfg) is not None and pos.pending_exit is not None:
                    self._spawn(self._run_sell(pos), f"sell:{mint[:8]}")
        except Exception as exc:
            log.exception("buy task failed for %s", mint)
            self._cancel_buy(pos, f"BUY_EXCEPTION: {type(exc).__name__}: {exc}", error=True)
        finally:
            self._pending_buys.pop(mint, None)
            self._pending_emergency_notes.pop(mint, None)
    async def _post_fill_holder_check(self, mint: str, token_program: str, observed_buyer_ui: Optional[Dict[str, float]], has_genesis: bool, net_holdings_ui: Optional[Dict[str, float]]) -> None:
        ecfg = self.live_cfg.execution
        try:
            ok_h, rsn_h, h_stats = await self.executor.check_pre_buy_holder_safety(mint, token_program, observed_buyer_ui=observed_buyer_ui, has_genesis=has_genesis, max_top10_pct=ecfg.pre_buy_max_top10_pct, stealth_min_pct=ecfg.pre_buy_stealth_min_pct, timeout_sec=ecfg.pre_buy_holder_check_timeout_sec, net_holdings_ui=net_holdings_ui, ledger_closed=False)
        except Exception as exc:
            log.warning("post-fill holder check failed for %s: %s", mint[:8], exc)
            return
        if ok_h:
            return
        self.store.record_risk_event("POST_FILL_HOLDER_VIOLATION", f"{rsn_h} {h_stats}", mint)
        if self.audit is not None:
            self.audit.record_decision("POST_FILL_HOLDER_VIOLATION", mint=mint, reason=rsn_h, stats=h_stats)
        if (pos := self.active_positions.get(mint)) is not None and pos.pending_exit is None and mint not in self._sell_inflight:
            st_cur = self._states.get(mint)
            cur_p = st_cur.last_price_sol_per_m if (st_cur is not None and st_cur.last_price_sol_per_m > 0) else pos.fill_price_sol_per_m
            self.exit_machine._issue_exit(pos, PositionLifecycleState.EXIT_ALL_EMERGENCY, pos.remaining_fraction, st_cur.last_event_slot if st_cur is not None else pos.fill_slot, st_cur.last_event_ts if st_cur is not None else int(time.time()), cur_p, True, f"Post-fill holder violation: {rsn_h}")
            self._spawn(self._run_sell(pos), f"sell:{mint[:8]}")
    def _cancel_buy(self, pos: PositionRecord, reason: str, error: bool = False) -> None:
        pos.state, pos.exit_reason, pos.last_error = PositionLifecycleState.IDLE, reason, (reason if error else "")
        if not pos.buy_sig and hasattr(self.risk, "rollback_entry"):
            self.risk.rollback_entry()
        self._record_cancelled_ring(pos, self._MAX_CLOSED_MEM)
        self._pending_buys.pop(pos.mint, None)
        self._pending_emergency_notes.pop(pos.mint, None)
        self._track_missed_signal(pos.mint, pos.token_symbol, pos.structure, pos.branch, pos.signal_price_sol_per_m, reason)
        if self.audit is not None:
            self.audit.record_decision("BUY_CANCELLED", mint=pos.mint, symbol=pos.token_symbol, structure=pos.structure, branch=pos.branch, signal_price=pos.signal_price_sol_per_m, reason=reason)
        self._notify(pos)
        if error:
            self._alert(f"buy failed {pos.mint[:8]}… {reason}", "error")
    def _ref_price(self, pos: PositionRecord, venue: str) -> float:
        fb = pos.pending_exit.trigger_price_sol_per_m if pos.pending_exit else 0.0
        return (self._amm_prices.get(pos.mint, 0.0) or fb) if venue == "AMM" else (st.last_price_sol_per_m if ((st := self._states.get(pos.mint)) is not None and st.last_price_sol_per_m > 0) else fb)
    async def _run_sell(self, pos: PositionRecord) -> None:
        mint = pos.mint
        if mint in self._sell_inflight:
            return
        self._sell_inflight.add(mint)
        ecfg = self.live_cfg.execution
        try:
            for attempt in range(1, ecfg.max_sell_attempts + 1):
                if (inst := pos.pending_exit) is None or pos.held_token_raw <= 0:
                    break
                venue = "AMM" if (pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG or mint in self._graduated) else "CURVE"
                rem = max(pos.remaining_fraction, 1e-9)
                selling_all = inst.sell_fraction >= rem - 1e-6
                if (tokens := (pos.held_token_raw if selling_all else int(pos.held_token_raw * min(1.0, inst.sell_fraction / rem)))) <= 0:
                    break
                if venue == "AMM" and mint not in self._amm_prices:
                    try:
                        if (p_amm := await self.executor.amm_price(mint)) > 0: self._amm_prices[mint] = p_amm
                    except Exception: pass
                ref = self._ref_price(pos, venue)
                min_out = min_sol_out_for_price(tokens, ref, inst.max_slippage_pct, self._fee_bps(mint))
                if self.executor.simulate_only:
                    res = OrderResult(True, "SIMULATED", "SELL", venue, sig=f"DRYRUN_SELL_{mint[:8]}_{attempt}", lamports_delta=int(tokens / 1e12 * ref * 1e9 * (10_000 - self._fee_bps(mint)) / 10_000), token_delta_raw=-tokens, price_sol_per_m=ref)
                elif venue == "AMM":
                    res = await self.executor.sell_amm(mint, tokens, min_out, pos.token_program, inst.priority_fee_lamports, inst.urgent_zero_ms, close_base_ata=selling_all and attempt <= 3)
                else:
                    res = await self.executor.sell_curve(mint, tokens, min_out, pos.token_program, inst.priority_fee_lamports, inst.urgent_zero_ms, close_ata=selling_all and attempt <= 3)
                self._log_order(pos, res, attempt)
                if res.ok:
                    self._apply_sell_fill(pos, res, tokens, ref)
                    break
                pos.last_error = f"SELL_{res.status}: {res.error[:200]}"
                await self._diagnose_sell_failure(pos, res)
                if pos.held_token_raw <= 0:
                    break
                if venue == "AMM" and res.error == "pumpswap pool not found" and attempt <= 2:
                    await asyncio.sleep(0.5)
                    continue
                self.exit_machine.escalate_now(pos)
                await asyncio.sleep(0.15)
            else:
                self._alert(f"SELL STUCK {mint[:8]}… after {ecfg.max_sell_attempts} attempts: {pos.last_error}", "error")
        except Exception as exc:
            log.exception("sell task failed for %s", mint)
            pos.last_error = f"SELL_EXCEPTION: {type(exc).__name__}: {exc}"
        finally:
            self._sell_inflight.discard(mint)
            if mint in self.active_positions:
                self.store.upsert_position(pos)
    async def _diagnose_sell_failure(self, pos: PositionRecord, res: OrderResult) -> None:
        try:
            if res.venue == "CURVE" and (await self.executor.resolve_mint_meta(pos.mint, refresh=True)).complete:
                self._graduated.add(pos.mint)
            pos.held_token_raw = bal = await self.executor.token_balance_raw(pos.mint, pos.token_program)
            if bal <= 0:
                self._finalize_close(pos, int(time.time()), reason_suffix="ZERO_BALANCE_RECONCILED")
        except Exception:
            log.warning("sell diagnosis failed for %s", pos.mint)
    def _apply_sell_fill(self, pos: PositionRecord, res: OrderResult, tokens_requested: int, ref_price: float) -> None:
        sold = -res.token_delta_raw if res.token_delta_raw < 0 else tokens_requested
        exit_price = res.price_sol_per_m if res.price_sol_per_m > 0 else ref_price
        if res.lamports_delta > 0:
            proceeds = res.lamports_delta
        else:
            proceeds = max(0, int(round((sold / 1e12) * max(0.0, exit_price) * max(0.0, (10_000 - self._fee_bps(pos.mint)) / 10_000.0) * 1e9)))
            if res.error == "tx_body_unavailable":
                pos.last_error = "SELL_CONFIRMED_TX_BODY_UNAVAILABLE_ESTIMATED"
        pos.proceeds_lamports += int(proceeds)
        pos.held_token_raw = max(0, pos.held_token_raw - int(sold))
        sell_sig_fee = 0 if self.executor.simulate_only else 5_000
        pos.fee_tip_sol = round(pos.fee_tip_sol + (int(getattr(res, "priority_fee_lamports", 0)) + int(getattr(res, "tip_lamports", 0)) + sell_sig_fee) / 1e9, 9)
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
        pos.state, pos.pending_exit, pos.remaining_fraction = PositionLifecycleState.CLOSED, None, 0.0
        if reason_suffix:
            pos.exit_reason = f"{pos.exit_reason}|{reason_suffix}" if pos.exit_reason else reason_suffix
            if not pos.exit_note:
                pos.exit_note = reason_suffix
        if (st := self._states.get(pos.mint)) is not None and st.curve_pct > 0:
            pos.exit_curve_pct = round(float(st.curve_pct), 2)
        pos.realized_net_sol = round(net / 1e9, 9)
        pos.realized_pnl_pct = round((net / pos.cost_lamports) * 100.0, 3) if pos.cost_lamports > 0 else 0.0
        del self.active_positions[pos.mint]
        if self._scope_guard is not None:
            self._scope_guard.protected_mints.discard(pos.mint)
        is_grad = pos.mint in self._graduated
        self._record_closed_ring(pos, is_grad, self._MAX_CLOSED_MEM)
        self.store.record_closed_trade(pos, int(time.time()))
        self.risk.record_trade_result(pos.realized_net_sol)
        self._track_post_exit(pos, exit_ts=ts)
        if self.audit is not None:
            slot_lag = max(0, int(pos.fill_slot - pos.signal_slot)) if (pos.fill_slot > 0 and pos.signal_slot > 0) else 0
            self.audit.record_decision("POSITION_CLOSED", mint=pos.mint, symbol=pos.token_symbol, structure=pos.structure, branch=pos.branch, order_sol=round(pos.cost_lamports / 1e9, 6), fill_price=pos.fill_price_sol_per_m, peak_price=pos.peak_price_sol_per_m, outer_peak_price=pos.outer_peak_price, exit_price=pos.exit_price_sol_per_m, exit_reason=pos.exit_reason, exit_note=pos.exit_note, entry_curve_pct=round(pos.entry_curve_pct, 2), exit_curve_pct=(round(pos.exit_curve_pct, 2) if pos.exit_curve_pct > 0 else None), entry_purity=round(pos.entry_purity, 2), slot_lag=slot_lag, hold_sec=max(0, int(ts - pos.fill_ts)) if (ts and pos.fill_ts) else 0, realized_pnl_pct=pos.realized_pnl_pct, realized_net_sol=pos.realized_net_sol, is_graduated=is_grad, **self._position_excursion_fields(pos))
        self._notify(pos)
        self._alert(f"CLOSE {pos.structure} {pos.mint[:8]}… {pos.exit_reason} net {pos.realized_net_sol:+.4f} SOL ({pos.realized_pnl_pct:+.1f}%) | day {self.risk.daily_net_sol:+.4f} SOL")
    async def _verify_expired_buy_not_landed(self, mint: str, token_program: str) -> None:
        if (delay := max(0.0, float(self.live_cfg.execution.ghost_post_expire_check_sec))) > 0:
            await asyncio.sleep(delay)
        if self._stop or mint in self.active_positions or mint in self._pending_buys or mint in self._sell_inflight or mint in self._ghost_flattening:
            return
        try:
            if (bal := await self.executor.token_balance_raw(mint, token_program)) > 0:
                await self._handle_ghost_token(mint, token_program, bal, source="EXPIRED_BUY_RECHECK")
        except Exception:
            return
    async def reconcile_ghost_positions(self) -> int:
        if self.executor.simulate_only or not hasattr(self.executor, "list_wallet_token_balances"):
            return 0
        try: balances = await self.executor.list_wallet_token_balances()
        except Exception: return 0
        detected = 0
        for mint, tp, raw_bal in balances:
            if raw_bal > 0 and mint not in _IGNORED_GHOST_MINTS and mint not in self.active_positions and mint not in self._pending_buys and mint not in self._sell_inflight and mint not in self._ghost_flattening:
                detected += 1
                await self._handle_ghost_token(mint, tp, raw_bal, source="WALLET_SCAN")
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
                token_program = meta.token_program or token_program
                if meta.complete:
                    is_grad = True
                    self._graduated.add(mint)
            except Exception:
                pass
            prio = int(self.cfg.exit.priority_fee_escalation_lamports[-1])
            res = await (self.executor.sell_amm(mint, raw_bal, 1, token_program, prio, urgent=True, close_base_ata=True) if is_grad else self.executor.sell_curve(mint, raw_bal, 1, token_program, prio, urgent=True, close_ata=True))
            if res.ok:
                self.ghost_stats["flattened"] += 1
                self.store.record_risk_event("GHOST_POSITION_FLATTENED", f"sig={res.sig[:16]} lam={res.lamports_delta}", mint)
                if self.audit is not None:
                    self.audit.record_decision("GHOST_POSITION_FLATTENED", mint=mint, venue=res.venue, sig=res.sig, lamports_delta=res.lamports_delta, source=source)
                self._alert(f"GHOST FLATTENED {mint[:8]}… +{res.lamports_delta / 1e9:.4f} SOL ({res.venue})", "fill")
            else:
                self.ghost_stats["failed"] += 1
                self.store.record_risk_event("GHOST_FLATTEN_FAILED", res.error[:200], mint)
                self._alert(f"GHOST FLATTEN FAILED {mint[:8]}… {res.error[:120]}", "error")
        finally:
            self._ghost_flattening.discard(mint)
    def _is_trading_active(self, now_m: float) -> bool:
        if self.active_positions or self._pending_buys or self._sell_inflight or self._ghost_flattening:
            return True
        last_ord = float(getattr(self.executor, "last_order_mono", 0.0) or 0.0)
        win = max(0.0, float(getattr(self.live_cfg.execution, "ghost_active_window_sec", 120.0)))
        return last_ord > 0.0 and (now_m - last_ord) <= win
    async def _maintenance_housekeeping_once(self, now_m: float, last_bal: float, last_ghost: float) -> tuple[float, float]:
        ecfg = self.live_cfg.execution
        active = self._is_trading_active(now_m)
        bal_iv = ecfg.wallet_balance_refresh_sec if active else max(ecfg.wallet_balance_refresh_sec, float(getattr(ecfg, "idle_wallet_balance_refresh_sec", 60.0)))
        ghost_iv = ecfg.ghost_reconcile_interval_sec if active else max(ecfg.ghost_reconcile_interval_sec, float(getattr(ecfg, "idle_ghost_reconcile_interval_sec", 600.0)))
        if bal_iv > 0 and (last_bal == 0.0 or (now_m - last_bal) >= bal_iv):
            last_bal = now_m
            await self.executor.refresh_balance()
        if ecfg.ghost_reconcile_interval_sec > 0 and ghost_iv > 0 and (last_ghost == 0.0 or (now_m - last_ghost) >= ghost_iv):
            last_ghost = now_m
            await self.reconcile_ghost_positions()
        return last_bal, last_ghost
    async def maintenance_loop(self, engine_pools: Optional[Dict[str, TokenLiveState]] = None) -> None:
        ecfg = self.live_cfg.execution
        last_bal = last_ghost = 0.0
        while not self._stop:
            try:
                await self.maintenance_once(engine_pools)
                last_bal, last_ghost = await self._maintenance_housekeeping_once(time.monotonic(), last_bal, last_ghost)
            except Exception:
                log.exception("maintenance tick failed")
            await asyncio.sleep(ecfg.moonbag_poll_sec)
    async def maintenance_once(self, engine_pools: Optional[Dict[str, TokenLiveState]] = None) -> None:
        now, ecfg = int(time.time()), self.live_cfg.execution
        self._sweep_missed_signals(engine_pools, self._states, now)
        for mint, pos in list(self.active_positions.items()):
            if mint in self._sell_inflight:
                continue
            st_live = (engine_pools or {}).get(mint) or self._states.get(mint)
            need_rpc = pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG or st_live is None or st_live.is_outer_pool or st_live.is_graduated
            if ecfg.cohort_exit_enabled and need_rpc and pos.anchor_cohort_init and hasattr(self.executor, "poll_cohort_offload_ratio"):
                if (p_off := await self.executor.poll_cohort_offload_ratio(mint, pos.token_program, pos.anchor_cohort_init)) is not None:
                    pos.anchor_offload_ratio = max(pos.anchor_offload_ratio, p_off)
            if pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG:
                if (price := await self.executor.amm_price(mint)) <= 0:
                    continue
                self._amm_prices[mint] = price
                if pos.pending_exit is None:
                    prev_open, prev_peak = pos.outer_open_price, pos.outer_peak_price
                    self._eval_outer_moonbag_price(pos, price, now)
                    if pos.pending_exit is None and (pos.outer_open_price != prev_open or pos.outer_peak_price != prev_peak):
                        self.store.upsert_position(pos)
            elif pos.pending_exit is None and pos.state == PositionLifecycleState.HOLDING_INNER:
                req_off = ecfg.cohort_outer_offload_exit_ratio if pos.inner_tp1_done else ecfg.cohort_offload_exit_ratio
                ref_p = st_c.last_price_sol_per_m if ((st_c := self._states.get(mint)) is not None and st_c.last_price_sol_per_m > 0) else pos.fill_price_sol_per_m
                if ecfg.cohort_exit_enabled and pos.anchor_cohort_init and pos.anchor_offload_ratio >= req_off:
                    self.exit_machine._issue_exit(pos, PositionLifecycleState.EXIT_ALL_EMERGENCY, pos.remaining_fraction, 0, now, ref_p, True, f"Polled cohort ATA offload={pos.anchor_offload_ratio:.0%} >= {req_off:.0%}")
                else:
                    held = (now - pos.fill_ts) if pos.fill_ts > 0 else 0
                    if (pos.fill_ts > 0 and held > pos.max_hold_sec + 60) or ((engine_pools is not None and mint not in engine_pools) and held >= pos.max_hold_sec):
                        self.exit_machine._issue_exit(pos, PositionLifecycleState.EXIT_ALL_TIMESTOP, pos.remaining_fraction, 0, now, ref_p, False, "Maintenance stale-position exit")
            if pos.pending_exit is not None and mint not in self._sell_inflight:
                self._spawn(self._run_sell(pos), f"sell:{mint[:8]}")
    async def recover_open_positions(self) -> int:
        restored = 0
        for pos in self.store.load_open_positions(mode=self.mode):
            meta = None
            if not pos.token_program:
                try:
                    meta = await self.executor.resolve_mint_meta(pos.mint, refresh=True)
                    pos.token_program = meta.token_program
                except Exception: pass
            try: bal = await self.executor.token_balance_raw(pos.mint, pos.token_program)
            except Exception: bal = pos.held_token_raw
            if pos.state == PositionLifecycleState.PENDING_BUY:
                if bal <= 0:
                    pos.state, pos.exit_reason = PositionLifecycleState.IDLE, "RECOVERED_UNFILLED_BUY"
                    self.store.upsert_position(pos)
                    continue
                self.exit_machine.confirm_buy_fill(pos, pos.signal_slot, int(time.time()), pos.signal_price_sol_per_m)
                pos.cost_lamports = pos.cost_lamports or int(pos.order_sol * 1e9)
            pos.held_token_raw, pos.pending_exit = bal, None
            if bal <= 0:
                self.active_positions[pos.mint] = pos
                self._finalize_close(pos, int(time.time()), "RECOVERED_ZERO_BALANCE")
                continue
            try:
                if (meta := meta or await self.executor.resolve_mint_meta(pos.mint, refresh=True)).complete:
                    self._graduated.add(pos.mint)
            except Exception: pass
            if self._scope_guard is not None:
                self._scope_guard.protect_mint(pos.mint)
            self.active_positions[pos.mint] = pos
            restored += 1
        if restored > 0 and hasattr(self.executor, 'last_order_mono'):
            self.executor.last_order_mono = time.monotonic()
        return restored
    async def close_position(self, mint: str, reason: str = "MANUAL_CLOSE") -> bool:
        if (pos := self.active_positions.get(mint)) is None:
            return False
        if mint not in self._sell_inflight:
            if pos.pending_exit is None:
                self.exit_machine._issue_exit(pos, PositionLifecycleState.EXIT_ALL_EMERGENCY, pos.remaining_fraction, 0, int(time.time()), self._ref_price(pos, "CURVE") or pos.fill_price_sol_per_m, True, reason)
            await asyncio.gather(self._spawn(self._run_sell(pos), f"close:{mint[:8]}"), return_exceptions=True)
        return True
    async def flatten_all(self, reason: str = "MANUAL_FLATTEN") -> int:
        n = 0
        for pos in list(self.active_positions.values()):
            if pos.mint not in self._sell_inflight:
                if pos.pending_exit is None:
                    self.exit_machine._issue_exit(pos, PositionLifecycleState.EXIT_ALL_EMERGENCY, pos.remaining_fraction, 0, int(time.time()), self._ref_price(pos, "CURVE") or pos.fill_price_sol_per_m, True, reason)
                self._spawn(self._run_sell(pos), f"flatten:{pos.mint[:8]}")
                n += 1
        await self.drain()
        return n
    def stop(self) -> None: self._stop = True
    def summary(self) -> Dict[str, Any]:
        return {"mode": self.mode, "wallet": self.executor.wallet_str, "wallet_balance_sol": self.executor.balance_sol, "closed_trades": len(self.closed_positions), "active_positions": len(self.active_positions), "pending_buys": len(self._pending_buys), "sells_in_flight": len(self._sell_inflight), "cancelled_buys": len(self.cancelled_buys), "rejected_signals": self.rejected_signals, "l2_rpc_bypasses": self.l2_rpc_bypasses, "open_exposure_sol": round(self.open_exposure_sol(), 6), "ghost_reconciler": dict(self.ghost_stats), "adverse_selection": self.adverse_selection_summary(), "post_exit_60s": self.post_exit_summary(), "risk": self.risk.snapshot(), **self._compute_pnl_metrics(None, 6)}
