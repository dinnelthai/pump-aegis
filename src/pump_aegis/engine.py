"""Unified Pump-Aegis v3 Live & Deterministic Replay Orchestrator (C99 Vectorcall Kernel)."""

from __future__ import annotations

from collections import OrderedDict
import glob as _glob
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import orjson
import polars as pl

from pump_aegis._accel_loader import accel as _accel
from pump_aegis.config import HotReloadConfigManager, StrategyConfig
from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader
from pump_aegis.graph_worker.syndicate_updater import SyndicateGraphUpdater
from pump_aegis.ingest.pumpfun_decoder import PurePumpScopeGuard
from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker
from pump_aegis.models import ChainEvent, CompletedPoolSummary, LethalGateCode, SignalCard
from pump_aegis.signal_push.ws_notifier import SignalPushHub, format_telegram_signal_markdown
from pump_aegis.state.reputation_store import ReputationStore
from pump_aegis.state.token_live_state import TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine
from pump_aegis.strategy.lethal_gates import GateTelemetry, evaluate_lethal_gates
from pump_aegis.strategy.triggers_s1_s2_s3 import SpecialStructureEvaluator

_PARQUET_CACHE: Dict[Tuple[Tuple[str, int], ...], Tuple[Tuple[Any, ...], List[Tuple[str, int, str, bool, int, int]]]] = {}
_EMPTY_CARDS: List[SignalCard] = []


def _lru_touch(od: "OrderedDict[str, None]", key: str, cap: int) -> None:
    od[key] = None
    od.move_to_end(key)
    while len(od) > cap:
        od.popitem(last=False)


def _load_parquet_slices(path_or_glob: str | Path) -> Tuple[Tuple[Any, ...], List[Tuple[str, int, str, bool, int, int]]]:
    s = str(path_or_glob)
    files = sorted(_glob.glob(s)) if any(c in s for c in "*?[") else [s]
    if (ckey := tuple((str(Path(f).resolve()), Path(f).stat().st_mtime_ns) for f in files if Path(f).exists())) and ckey in _PARQUET_CACHE:
        return _PARQUET_CACHE[ckey]
    cd = pl.read_parquet(s).with_columns(pl.col("start_time").min().over("token_id").alias("_t0")).sort(["_t0", "token_id", "tx_idx"]).to_dict(as_series=False)
    col_tup = (cd["trade_type"], cd["block_id"], cd["block_time"], cd.get("seq_order") or cd.get("tx_idx"), cd["sol_amount"], cd["token_amount"], cd.get("trader_wallet"), cd.get("caller"), cd.get("receiver"), cd.get("ori_sender"), cd.get("gas_lamports"), cd.get("is_outer_pool"), cd.get("price_sol_per_m"), cd.get("live_vwap_sol_per_m"), cd.get("curve_pct"), cd.get("is_valid_swap"), cd["start_time"])
    tids, hgen, devs, grads = cd["token_id"], cd["has_genesis_mint"], cd["dev_wallet"], cd["is_graduated"]
    spans, n, i = [], len(tids), 0
    while i < n:
        cur, j = tids[i], i + 1
        while j < n and tids[j] == cur: j += 1
        spans.append((str(cur), int(bool(hgen[i])), str(devs[i] or ""), bool(grads[i]), i, j))
        i = j
    if ckey and len(_PARQUET_CACHE) < 16:
        _PARQUET_CACHE[ckey] = (col_tup, spans)
    return col_tup, spans


class PumpAegisEngine:
    _MAX_LOGGED_BLOCKED, _MAX_EMITTED_SIGNALS, _MAX_EVICTED_MINTS = 25_000, 2_000, 30_000

    def __init__(self, config_manager: Optional[HotReloadConfigManager] = None, seed_dir: str | Path | None = None, load_dev_history: bool = True, order_sol: float = 0.25, shadow_ledger_path: str | Path | None = None, enforce_buy_slippage_guard: bool = True, trader: Optional[Any] = None, require_observed_create: bool = False, block_entries_after_gap: bool = False, self_wallet: str = "", store: Optional[Any] = None, audit: Optional[Any] = None) -> None:
        self.config_manager = config_manager or HotReloadConfigManager()
        self.cfg: StrategyConfig = self.config_manager.current
        self.store, self.audit = store, audit
        self.circuit_breaker = StreamCircuitBreaker(max_lag_ms=self.cfg.runtime.heartbeat_circuit_breaker_ms)
        self.scope_guard = PurePumpScopeGuard(self.cfg)
        self.reputation = ReputationStore.from_seed_dir(self.cfg, seed_dir=seed_dir, load_dev_history=load_dev_history)
        if self.store is not None and hasattr(self.store, "load_reputation_snapshot"):
            self.reputation.restore_runtime_snapshot(self.store.load_reputation_snapshot())
        self.gate_telemetry = GateTelemetry()
        _ecfg = getattr(trader, "exec_cfg", None) or getattr(getattr(trader, "live_cfg", None), "execution", None)
        self.evaluator = SpecialStructureEvaluator(
            self.cfg,
            circuit_breaker=self.circuit_breaker,
            telemetry=self.gate_telemetry,
            live_s1_s2_curve_min_pct=float(getattr(_ecfg, "live_s1_s2_curve_min_pct", 0.0)) if _ecfg is not None else 0.0,
            live_s1_s2_curve_max_pct=float(getattr(_ecfg, "live_s1_s2_curve_max_pct", 100.0)) if _ecfg is not None else 100.0,
        )
        self.exit_machine = getattr(trader, "exit_machine", None) or ExitStateMachine(self.cfg)
        self.trader = trader if trader is not None else ShadowPaperTrader(self.cfg, self.exit_machine, order_sol=order_sol, ledger_path=shadow_ledger_path, enforce_buy_slippage_guard=enforce_buy_slippage_guard)
        if hasattr(self.trader, "bind_scope_guard"): self.trader.bind_scope_guard(self.scope_guard)
        self.shadow_trader, self.trading_mode = self.trader, getattr(self.trader, "mode", "shadow")
        self.require_observed_create, self.block_entries_after_gap, self.self_wallet = require_observed_create, block_entries_after_gap, self_wallet
        self.live_guard_blocks: Dict[str, int] = {"NO_OBSERVED_CREATE": 0, "DATA_GAP": 0}
        self.signal_hub, self.graph_updater = SignalPushHub(), SyndicateGraphUpdater(self.cfg, self.reputation, store=self.store)
        self.active_pools, self.emitted_signals, self._pending_ws_gate_blocks = {}, [], []
        self._logged_blocked_mints, self._evicted_mints = OrderedDict(), OrderedDict()
        self.process_event_sync = self._runner = _accel.EngineRunner(self._build_ctx())

    def _build_ctx(self) -> tuple:
        gt, sg, tr, b = self.gate_telemetry, self.scope_guard, self.trader, self.gate_telemetry.blocked_by_gate
        tsets = (gt.evaluated_mints, b[LethalGateCode.L1_FACTORY_DEV], b[LethalGateCode.L1B_BURNER_BRIDGE], b[LethalGateCode.L2_STEALTH_SPL], b[LethalGateCode.L3_RUGGER_CABAL], b[LethalGateCode.L4_MID_BLEED], b[LethalGateCode.L5_FAKE_WASH], gt.unmasked_fresh_burner_devs, gt.mm_whitelist_mints)
        return (self.cfg, (sg._rejected_set, sg._verified_set, sg._minted_supply_by_mint, sg), self.active_pools, TokenLiveState, self.reputation, self.self_wallet, tr, getattr(tr, "active_positions", {}), getattr(tr, "_pending_buys", {}), getattr(tr, "_missed_signals", {}), tsets, self.circuit_breaker, bool(self.require_observed_create), self._evicted_mints, self._on_slow_event, _EMPTY_CARDS, getattr(tr, "_post_exit_signals", {}))

    @property
    def processed_events(self) -> int: return int(self._runner.processed_events)
    @processed_events.setter
    def processed_events(self, val: int) -> None: self._runner.processed_events = int(val)

    def _on_slow_event(self, obj: Any, code: int, arg1: Any = None, arg2: Any = None) -> Any:
        if code == 0:
            self.signal_hub.record_position_sync(obj)
            return None
        state: TokenLiveState = obj
        if code > 0:
            slot = int(arg1)
            verdict = evaluate_lethal_gates(state, self.cfg, min(self.cfg.s1.min_buyer_dispersion, self.cfg.s2.min_buyer_dispersion, self.cfg.s3.min_buyer_dispersion), None)
            if not verdict.passed and verdict.blocked_by != LethalGateCode.NONE:
                _lru_touch(self._logged_blocked_mints, state.mint, self._MAX_LOGGED_BLOCKED)
                gp = self.signal_hub.record_gate_block_sync(state.mint, verdict.blocked_by.value, verdict.detail, state.curve_pct, slot, state.token_symbol, state.token_name)
                if self.audit is not None:
                    self.audit.record_gate_block(mint=state.mint, symbol=state.token_symbol, gate=verdict.blocked_by.value, detail=verdict.detail, curve_pct=round(state.curve_pct, 2), slot=slot, dev_wallet=state.dev_wallet)
                self._pending_ws_gate_blocks.append(gp)
                if len(self._pending_ws_gate_blocks) > 64: del self._pending_ws_gate_blocks[:-64]
            return None

        accepted: List[SignalCard] = []
        for card in self.evaluator.evaluate_on_buy_swap(state, arg1, now_mono_ms=arg2):
            if guard_reason := ("NO_OBSERVED_CREATE" if (self.require_observed_create and not state.has_genesis_mint) else ("DATA_GAP" if (self.block_entries_after_gap and state.data_gap) else "")):
                self.live_guard_blocks[guard_reason] += 1
                if "BOT" in card.target_channels: self.evaluator.release_copycat_symbol(card.token_symbol, card.mint)
                if self.audit is not None: self.audit.record_decision("SIGNAL_GUARD_BLOCKED", mint=card.mint, symbol=card.token_symbol, structure=card.structure, branch=card.branch, curve_pct=card.curve_pct, reason=guard_reason)
                continue
            accepted.append(card)
            self.emitted_signals.append(card)
            if len(self.emitted_signals) > self._MAX_EMITTED_SIGNALS: del self.emitted_signals[: len(self.emitted_signals) - self._MAX_EMITTED_SIGNALS]
            self.signal_hub.record_signal_sync(card)
            if self.audit is not None:
                self.audit.record_decision("SIGNAL_EMITTED", mint=card.mint, symbol=card.token_symbol, name=card.token_name, structure=card.structure, branch=card.branch, slot=card.slot, curve_pct=card.curve_pct, price=card.signal_price_sol_per_m, vwap=card.live_vwap_sol_per_m, u10s_buyers=card.u10s_buyers, net10s_sol=card.net10s_sol, s01_unexited_pct=card.s01_unexited_pct, purity=card.live_purity_score, channels=list(card.target_channels))
            if "BOT" in card.target_channels and not self.evaluator.has_bot_entered(state.mint) and state.entry_count < self.cfg.runtime.max_entries_per_mint:
                if (pos := self.shadow_trader.on_bot_signal(card, state)) is not None:
                    self.evaluator.mark_bot_entered(state)
                    self.signal_hub.record_position_sync(pos)
                else:
                    self.evaluator.release_copycat_symbol(card.token_symbol, card.mint)
        return accepted

    def reload_config_if_changed(self) -> bool:
        if not self.config_manager.maybe_reload(): return False
        self.cfg = self.config_manager.current
        self.circuit_breaker.max_lag_ms = self.cfg.runtime.heartbeat_circuit_breaker_ms
        for comp in (self.scope_guard, self.reputation, self.evaluator, self.exit_machine, self.shadow_trader, self.graph_updater): comp.cfg = self.cfg
        for st in self.active_pools.values(): st._cfg = self.cfg
        self._runner.ctx = self._build_ctx()
        return True

    def ingest_late_fee_events(self, events: Iterable[ChainEvent]) -> None:
        for ev in events:
            if (st := self.active_pools.get(ev.mint)) is not None:
                st.record_late_tx_fee(ev.slot, ev.kind, ev.trader_wallet or ev.ori_sender or ev.caller, ev.gas_lamports)

    async def process_event_async(self, ev: ChainEvent, program_id: Optional[str] = None) -> List[SignalCard]:
        self._pending_ws_gate_blocks.clear()
        prev_closed, cards = len(self.shadow_trader.closed_positions), self._runner(ev, program_id)
        for gp in list(self._pending_ws_gate_blocks): await self.signal_hub.broadcast(gp)
        self._pending_ws_gate_blocks.clear()
        for card in cards:
            await self.signal_hub.broadcast({"type": "SIGNAL", "data": card.to_dict()})
            if "HUMAN" in card.target_channels and self.signal_hub.tg_enabled:
                self.signal_hub.enqueue_telegram(format_telegram_signal_markdown(card))
        if len(self.shadow_trader.closed_positions) > prev_closed:
            await self.signal_hub.broadcast({"type": "POSITION_UPDATE", "data": self.shadow_trader.closed_positions[-1].to_dict()})
        return cards

    def mark_data_gap(self, tol_pct: float = 0.5) -> int:
        tainted = 0
        for st in self.active_pools.values():
            if not st.is_ledger_closed(tol_pct):
                st.data_gap = True
                tainted += 1
        return tainted

    def _record_traders_fast(self, traders: Iterable[str], mint: str, ts: int) -> None:
        rep = self.reputation
        _accel.record_wallet_batch(rep._rolling_wallet_tokens, rep._rolling_events, traders, mint, int(ts), rep.rolling_window_sec, rep.max_rolling_events)

    def _maybe_log_near_miss_pool(self, st: TokenLiveState) -> None:
        if self.audit is None or (st.peak_curve_pct < 60.0 and not st.is_graduated):
            return
        trig = set(st.triggered_structures)
        if st.entry_triggered or ({"S1", "S2", "S3"} & trig) or self.evaluator.has_bot_entered(st.mint) or st.mint in getattr(self.trader, "_closed_grad_flags", {}) or st.mint in getattr(self.trader, "active_positions", {}):
            return
        if (self.require_observed_create and not st.has_genesis_mint) or (self.block_entries_after_gap and st.data_gap):
            return
        min_disp = min(self.cfg.s1.min_buyer_dispersion, self.cfg.s2.min_buyer_dispersion, self.cfg.s3.min_buyer_dispersion)
        verdict = evaluate_lethal_gates(st, self.cfg, min_disp, None)
        if not verdict.passed and verdict.blocked_by not in (LethalGateCode.NONE, LethalGateCode.L5_FAKE_WASH):
            return
        hints: List[str] = []
        if not verdict.passed and verdict.blocked_by == LethalGateCode.L5_FAKE_WASH:
            hints.append("L5_DISPERSION_LOW")
        org_cnt = len(st.organic_buyers_seen)
        if org_cnt < self.cfg.s2.min_organic_buyers:
            hints.append(f"LOW_ORGANIC_BUYERS:{org_cnt}<{self.cfg.s2.min_organic_buyers}")
        s01_unex = round(float(st.s01_unexited_pct), 2)
        if s01_unex > self.cfg.s2.max_s01_unexited_pct:
            hints.append(f"HIGH_S01_UNEXITED:{s01_unex}%>{self.cfg.s2.max_s01_unexited_pct}%")
        if st.valid_swap_count < min(self.cfg.s1.min_valid_swaps, self.cfg.s2.min_valid_swaps):
            hints.append(f"LOW_VALID_SWAPS:{st.valid_swap_count}")
        disp = round(float(st.buyer_dispersion), 3)
        if disp < self.cfg.s2.min_buyer_dispersion and "L5_DISPERSION_LOW" not in hints:
            hints.append(f"LOW_S2_DISPERSION:{disp}<{self.cfg.s2.min_buyer_dispersion}")
        if not hints:
            hints.append("BURST_10S_OR_VWAP_ALIGNMENT_MISSED")
        self.audit.record_decision(
            "NEAR_MISS_POOL",
            mint=st.mint,
            symbol=st.token_symbol,
            name=st.token_name,
            has_genesis_mint=bool(st.has_genesis_mint),
            is_graduated=bool(st.is_graduated),
            peak_curve_pct=round(float(st.peak_curve_pct), 2),
            final_curve_pct=round(float(st.curve_pct), 2),
            valid_swaps=int(st.valid_swap_count),
            organic_buyers=org_cnt,
            buyer_dispersion=disp,
            s01_supply_pct=round(float(st.s01_supply_pct), 2),
            s01_offload_ratio=round(float(st.s01_offload_ratio), 3),
            s01_unexited_pct=s01_unex,
            purity=round(float(st.live_purity_score), 2),
            triggered_watch=sorted(trig),
            missing_hints=hints,
        )

    def _evict_dormant_summaries(self, now_ts: int) -> List[CompletedPoolSummary]:
        ttl, summaries = self.cfg.runtime.pool_dormant_archive_sec, []
        for mint in [m for m, st in self.active_pools.items() if st.last_event_ts > 0 and (now_ts - st.last_event_ts) >= ttl]:
            st = self.active_pools.pop(mint)
            if (closed := self.shadow_trader.force_settle_dormant_pool(st)) is not None: self.signal_hub.record_position_sync(closed)
            self._maybe_log_near_miss_pool(st)
            if mint not in self.shadow_trader.active_positions: _lru_touch(self._evicted_mints, mint, self._MAX_EVICTED_MINTS)
            summaries.append(st.to_completed_summary())
        return summaries

    def persist_reputation_snapshot(self, force: bool = False) -> bool: return self.graph_updater.persist_reputation_if_configured(force=force)

    def hydrate_from_audit_logs(self, log_dir: str | Path) -> Dict[str, int]:
        ldir, sym_map, r_sig, r_gate = Path(log_dir), {}, 0, 0
        if (dec_p := ldir / "decisions.jsonl").exists():
            try:
                sig_rows = []
                for raw in dec_p.read_bytes().splitlines()[-1200:]:
                    if not raw.strip(): continue
                    try: r = orjson.loads(raw)
                    except Exception: continue
                    mint, sym, name = str(r.get("mint") or ""), str(r.get("symbol") or ""), str(r.get("name") or "")
                    if mint and sym:
                        ps, pn = sym_map.get(mint, ("", ""))
                        sym_map[mint] = (sym or ps, name or pn)
                    if r.get("event") == "SIGNAL_EMITTED" and mint:
                        sig_rows.append({"signal_id": f"HIST_{r.get('slot', 0)}_{r.get('structure', '')}", "mint": mint, "token_symbol": sym, "token_name": name, "structure": str(r.get("structure") or ""), "branch": str(r.get("branch") or ""), "slot": int(r.get("slot") or 0), "block_time": int(r.get("ts") or 0), "curve_pct": float(r.get("curve_pct") or 0.0), "signal_price_sol_per_m": float(r.get("price") or 0.0), "live_vwap_sol_per_m": float(r.get("vwap") or 0.0), "u10s_buyers": int(r.get("u10s_buyers") or 0), "net10s_sol": float(r.get("net10s_sol") or 0.0), "s01_unexited_pct": float(r.get("s01_unexited_pct") or 0.0), "live_purity_score": float(r.get("purity") or 0.0), "target_channels": list(r.get("channels") or [])})
                for item in sig_rows[-self.signal_hub.signals_history.maxlen:]:  # type: ignore[index]
                    self.signal_hub.signals_history.appendleft(item); r_sig += 1
            except Exception: pass
        for pos in getattr(self.trader, "closed_positions", []):
            if not pos.token_symbol and pos.mint in sym_map: pos.token_symbol, pos.token_name = sym_map[pos.mint]
        if (gate_p := ldir / "gate_blocks.jsonl").exists():
            try:
                recent_g = []
                for raw in gate_p.read_bytes().splitlines()[-5000:]:
                    if not raw.strip(): continue
                    try:
                        g = orjson.loads(raw)
                        mint, gs = str(g.get("mint") or ""), str(g.get("gate") or "")
                        code = LethalGateCode(gs) if (mint and gs) else None
                    except Exception: continue
                    if code is None: continue
                    self.gate_telemetry.evaluated_mints.add(mint)
                    if code != LethalGateCode.NONE:
                        self.gate_telemetry.blocked_by_gate[code].add(mint)
                        if code == LethalGateCode.L1B_BURNER_BRIDGE and "prior=0" in str(g.get("detail") or ""):
                            self.gate_telemetry.unmasked_fresh_burner_devs.add(mint)
                    _lru_touch(self._logged_blocked_mints, mint, self._MAX_LOGGED_BLOCKED)
                    recent_g.append({"mint": mint, "gate": gs, "detail": str(g.get("detail") or ""), "curve_pct": float(g.get("curve_pct") or 0.0), "slot": int(g.get("slot") or 0), "token_symbol": str(g.get("symbol") or sym_map.get(mint, ("", ""))[0]), "token_name": sym_map.get(mint, ("", ""))[1]})
                    r_gate += 1
                for item in recent_g[-self.signal_hub.gate_blocks_history.maxlen:]:  # type: ignore[index]
                    self.signal_hub.gate_blocks_history.appendleft(item)
            except Exception: pass
        return {"restored_signals": r_sig, "restored_gates": r_gate}

    def _consume_summaries(self, summaries: Iterable[CompletedPoolSummary], run_graph_updates: bool) -> None:
        for s in summaries:
            if run_graph_updates: self.graph_updater.ingest_completed_pool(s)
            else: self._record_traders_fast(s.all_traders, s.mint, s.end_ts)

    def sweep_dormant_pools(self, now_ts: int, run_graph_updates: bool = True) -> int:
        self._consume_summaries(summaries := self._evict_dormant_summaries(now_ts), run_graph_updates)
        self.graph_updater.persist_reputation_if_configured()
        return len(summaries)

    async def sweep_dormant_pools_async(self, now_ts: int, run_graph_updates: bool = True) -> int:
        if summaries := self._evict_dormant_summaries(now_ts):
            if run_graph_updates: await self.graph_updater.ingest_completed_pools_async(summaries)
            else: self._consume_summaries(summaries, False)
        self.graph_updater.persist_reputation_if_configured()
        return len(summaries)

    def finalize_all_pools(self, run_graph_updates: bool = False) -> None:
        for mint in list(self.active_pools.keys()):
            st = self.active_pools.pop(mint)
            if st.is_graduated: self.shadow_trader.update_graduation_flag(mint, True)
            if (closed := self.shadow_trader.force_settle_dormant_pool(st)) is not None: self.signal_hub.record_position_sync(closed)
            self._maybe_log_near_miss_pool(st)
            self._consume_summaries((st.to_completed_summary(),), run_graph_updates)

    def replay_events(self, events: Iterable[ChainEvent], run_graph_updates: bool = False) -> Dict[str, Any]:
        for idx, ev in enumerate(events):
            if idx % 200 == 0: self.circuit_breaker.record_heartbeat()
            self._runner(ev, None, self.circuit_breaker._last_heartbeat_ms)
        self.finalize_all_pools(run_graph_updates=run_graph_updates)
        return self.telemetry_snapshot()

    def replay_parquet(self, parquet_glob_or_path: str | Path, run_graph_updates: bool = False) -> Dict[str, Any]:
        col_tup, spans = _load_parquet_slices(parquet_glob_or_path)
        for tid, has_gen, dev_w, is_grad, lo, hi in spans:
            self.circuit_breaker.record_heartbeat()
            _accel.fast_replay_token(self._runner, tid, has_gen, dev_w, col_tup, lo, hi, self.circuit_breaker._last_heartbeat_ms)
            if (st := self.active_pools.pop(tid, None)) is not None:
                st.is_graduated = st.is_graduated or is_grad
                self.shadow_trader.update_graduation_flag(tid, st.is_graduated)
                self.shadow_trader.force_settle_dormant_pool(st)
                if self.audit is not None: self._maybe_log_near_miss_pool(st)
                if run_graph_updates: self.graph_updater.ingest_completed_pool(st.to_completed_summary())
                else: self._record_traders_fast(st._all_traders, st.mint, st.last_event_ts)
        return self.telemetry_snapshot()

    def signals_by_structure(self) -> Dict[str, List[str]]:
        out: Dict[str, List[str]] = {"S1": [], "S2": [], "S3": [], "GRAD_WATCH": []}
        for c in self.emitted_signals: out.setdefault(c.structure, []).append(c.mint)
        return out

    def telemetry_snapshot(self, include_signal_mints: bool = True) -> Dict[str, Any]:
        sigs, cb = self.signals_by_structure(), self.circuit_breaker
        snap: Dict[str, Any] = {"schema_version": self.cfg.schema_version, "processed_events": self.processed_events, "active_pools_in_ram": len(self.active_pools), "stream_health": {"connected": cb.connected, "heartbeat_lag_ms": cb.current_lag_ms(), "entries_halted": not cb.can_open_new_positions(), "fallback_rpc_exit_active": cb.should_use_fallback_rpc_for_exits()}, "reputation": self.reputation.stats(), "lethal_gates": self.gate_telemetry.snapshot(), "signal_counts": {k: len(v) for k, v in sigs.items()}, "trading_mode": self.trading_mode, "live_guard_blocks": dict(self.live_guard_blocks), "shadow_trading": self.shadow_trader.summary(), "graph_worker": {"archived_pools": self.graph_updater.archived_pools_count, "master5_updates_applied": self.graph_updater.master5_updates_applied, "master1_updates_applied": self.graph_updater.master1_updates_applied}}
        if include_signal_mints: snap["signals_by_structure"] = sigs
        return snap
