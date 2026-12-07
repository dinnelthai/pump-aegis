"""Unified Pump-Aegis v2.1 Live & Deterministic Replay Orchestrator (L1 -> L6)."""

from __future__ import annotations

from collections import OrderedDict
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

import orjson
import polars as pl

from pump_aegis.config import HotReloadConfigManager, StrategyConfig
from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader
from pump_aegis.graph_worker.syndicate_updater import SyndicateGraphUpdater
from pump_aegis.ingest.pumpfun_decoder import PurePumpScopeGuard, parquet_row_to_chain_event
from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker
from pump_aegis.models import ChainEvent, CompletedPoolSummary, EventKind, LethalGateCode, SignalCard
from pump_aegis.signal_push.ws_notifier import SignalPushHub, format_telegram_signal_markdown
from pump_aegis.state.reputation_store import ReputationStore
from pump_aegis.state.token_live_state import TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine
from pump_aegis.strategy.lethal_gates import GateTelemetry, evaluate_lethal_gates
from pump_aegis.strategy.triggers_s1_s2_s3 import SpecialStructureEvaluator


class PumpAegisEngine:
    """Single-pass streaming microstructure engine driving Auto-Bot, Human Push & Graph Evolution."""

    _MAX_LOGGED_BLOCKED = 25_000
    _MAX_EMITTED_SIGNALS = 2_000
    _MAX_EVICTED_MINTS = 30_000

    def __init__(
        self,
        config_manager: Optional[HotReloadConfigManager] = None,
        seed_dir: str | Path | None = None,
        load_dev_history: bool = True,
        order_sol: float = 0.25,
        shadow_ledger_path: str | Path | None = None,
        enforce_buy_slippage_guard: bool = True,
        trader: Optional[Any] = None,
        require_observed_create: bool = False,
        block_entries_after_gap: bool = False,
        self_wallet: str = "",
        store: Optional[Any] = None,
        audit: Optional[Any] = None,
    ) -> None:
        self.config_manager = config_manager or HotReloadConfigManager()
        self.cfg: StrategyConfig = self.config_manager.current
        self.store = store
        self.audit = audit

        self.circuit_breaker = StreamCircuitBreaker(
            max_lag_ms=self.cfg.runtime.heartbeat_circuit_breaker_ms
        )
        self.scope_guard = PurePumpScopeGuard(self.cfg)
        self.reputation = ReputationStore.from_seed_dir(
            self.cfg, seed_dir=seed_dir, load_dev_history=load_dev_history
        )
        if self.store is not None and hasattr(self.store, "load_reputation_snapshot"):
            self.reputation.restore_runtime_snapshot(self.store.load_reputation_snapshot())
        self.gate_telemetry = GateTelemetry()
        self.evaluator = SpecialStructureEvaluator(
            self.cfg, circuit_breaker=self.circuit_breaker, telemetry=self.gate_telemetry
        )
        self.exit_machine = ExitStateMachine(self.cfg)
        # Trader = ShadowPaperTrader (replay / shadow) or LiveTrader (dryrun / canary / live).
        # `shadow_trader` kept as a backward-compatible alias used by server & tests.
        self.trader = trader if trader is not None else ShadowPaperTrader(
            self.cfg,
            self.exit_machine,
            order_sol=order_sol,
            ledger_path=shadow_ledger_path,
            enforce_buy_slippage_guard=enforce_buy_slippage_guard,
        )
        if trader is not None and hasattr(trader, "exit_machine"):
            self.exit_machine = trader.exit_machine
        self.shadow_trader = self.trader
        self.trading_mode: str = getattr(self.trader, "mode", "shadow")
        self.require_observed_create = require_observed_create
        self.block_entries_after_gap = block_entries_after_gap
        self.self_wallet: str = self_wallet
        self.live_guard_blocks: Dict[str, int] = {"NO_OBSERVED_CREATE": 0, "DATA_GAP": 0}
        self.signal_hub = SignalPushHub()
        self.graph_updater = SyndicateGraphUpdater(self.cfg, self.reputation, store=self.store)

        # Active in-memory token states (~4-8 KB per mint)
        self.active_pools: Dict[str, TokenLiveState] = {}
        self.emitted_signals: List[SignalCard] = []
        self.processed_events: int = 0
        self._logged_blocked_mints: "OrderedDict[str, None]" = OrderedDict()
        self._evicted_mints: "OrderedDict[str, None]" = OrderedDict()
        self._pending_ws_gate_blocks: List[Dict[str, Any]] = []

    def reload_config_if_changed(self) -> bool:
        if self.config_manager.maybe_reload():
            self.cfg = self.config_manager.current
            self.circuit_breaker.max_lag_ms = self.cfg.runtime.heartbeat_circuit_breaker_ms
            self.scope_guard.cfg = self.cfg
            self.reputation.cfg = self.cfg
            self.evaluator.cfg = self.cfg
            self.exit_machine.cfg = self.cfg
            self.shadow_trader.cfg = self.cfg
            self.graph_updater.cfg = self.cfg
            for st in self.active_pools.values():
                st._cfg = self.cfg
            return True
        return False

    def ingest_late_fee_events(self, events: Iterable[ChainEvent]) -> None:
        """Backfill non-default tx fee into active `TokenLiveState` when `ws_logs` beat `yellowstone`/`helius_tx`."""
        for ev in events:
            st = self.active_pools.get(ev.mint)
            if st is not None:
                wallet = ev.trader_wallet or ev.ori_sender or ev.caller
                st.record_late_tx_fee(ev.slot, ev.kind, wallet, ev.gas_lamports)

    def process_event_sync(
        self,
        ev: ChainEvent,
        program_id: Optional[str] = None,
        now_mono_ms: Optional[float] = None,
    ) -> List[SignalCard]:
        """Process one ChainEvent in O(1) across ScopeGuard -> TokenLiveState -> ExitMonitor -> Gates/Triggers."""
        if not self.scope_guard.allow_event(ev, program_id=program_id):
            return []

        self.processed_events += 1
        if (
            self.self_wallet
            and ev.trader_wallet == self.self_wallet
            and ev.kind in (EventKind.BUY, EventKind.SELL)
            and hasattr(self.trader, "on_self_trade_event")
        ):
            self.trader.on_self_trade_event(ev)
        state = self.active_pools.get(ev.mint)
        if state is None:
            state = TokenLiveState(ev.mint, self.cfg, self.reputation, self_wallet=self.self_wallet)
            self.active_pools[ev.mint] = state

        tick_res = state.apply_event(ev)
        if tick_res.migration_just_triggered:
            self.shadow_trader.update_graduation_flag(state.mint, True)

        # 1. Always run ExitMonitor FIRST (0ms insider front-run & SL stay active even if circuit breaker trips!)
        closed_or_updated = self.shadow_trader.on_tick(state, tick_res, ev.slot, ev.block_time)
        if closed_or_updated is not None:
            self.signal_hub.record_position_sync(closed_or_updated)

        # 2. Evaluate entry gates & S1/S2/S3 structures on valid inner-pool BUY swaps
        if not tick_res.is_valid_inner_swap or ev.kind != EventKind.BUY or state.is_outer_pool:
            return []
        if self.require_observed_create and not state.has_genesis_mint and state.mint in self._evicted_mints:
            return []

        # Record first lethal gate block per candidate pool (>=18% curve) for UI transparency
        if state.curve_pct >= 18.0 and state.valid_swap_count >= 5 and state.mint not in self._logged_blocked_mints:
            verdict = evaluate_lethal_gates(state, self.cfg, 0.42, self.gate_telemetry)
            if not verdict.passed and verdict.blocked_by != LethalGateCode.NONE:
                self._logged_blocked_mints[state.mint] = None
                self._logged_blocked_mints.move_to_end(state.mint)
                while len(self._logged_blocked_mints) > self._MAX_LOGGED_BLOCKED:
                    self._logged_blocked_mints.popitem(last=False)
                gate_payload = self.signal_hub.record_gate_block_sync(
                    mint=state.mint,
                    gate_code=verdict.blocked_by.value,
                    detail=verdict.detail,
                    curve_pct=state.curve_pct,
                    slot=ev.slot,
                    token_symbol=state.token_symbol,
                    token_name=state.token_name,
                )
                if self.audit is not None:
                    self.audit.record_gate_block(
                        mint=state.mint,
                        symbol=state.token_symbol,
                        gate=verdict.blocked_by.value,
                        detail=verdict.detail,
                        curve_pct=round(state.curve_pct, 2),
                        slot=ev.slot,
                        dev_wallet=state.dev_wallet,
                    )
                self._pending_ws_gate_blocks.append(gate_payload)
                if len(self._pending_ws_gate_blocks) > 64:
                    del self._pending_ws_gate_blocks[:-64]

        cards = self.evaluator.evaluate_on_buy_swap(state, ev, now_mono_ms=now_mono_ms)
        accepted_cards: List[SignalCard] = []
        for card in cards:
            # Guard both BOT auto-entries AND HUMAN pushes against incomplete mid-stream / post-gap ledgers.
            if self.require_observed_create and not state.has_genesis_mint:
                self.live_guard_blocks["NO_OBSERVED_CREATE"] += 1
                if self.audit is not None:
                    self.audit.record_decision(
                        "SIGNAL_GUARD_BLOCKED",
                        mint=card.mint,
                        symbol=card.token_symbol,
                        structure=card.structure,
                        branch=card.branch,
                        curve_pct=card.curve_pct,
                        reason="NO_OBSERVED_CREATE",
                    )
                continue
            if self.block_entries_after_gap and state.data_gap:
                self.live_guard_blocks["DATA_GAP"] += 1
                if self.audit is not None:
                    self.audit.record_decision(
                        "SIGNAL_GUARD_BLOCKED",
                        mint=card.mint,
                        symbol=card.token_symbol,
                        structure=card.structure,
                        branch=card.branch,
                        curve_pct=card.curve_pct,
                        reason="DATA_GAP",
                    )
                continue

            accepted_cards.append(card)
            self.emitted_signals.append(card)
            if len(self.emitted_signals) > self._MAX_EMITTED_SIGNALS:
                del self.emitted_signals[: len(self.emitted_signals) - self._MAX_EMITTED_SIGNALS]
            self.signal_hub.record_signal_sync(card)
            if self.audit is not None:
                self.audit.record_decision(
                    "SIGNAL_EMITTED",
                    mint=card.mint,
                    symbol=card.token_symbol,
                    name=card.token_name,
                    structure=card.structure,
                    branch=card.branch,
                    slot=card.slot,
                    curve_pct=card.curve_pct,
                    price=card.signal_price_sol_per_m,
                    vwap=card.live_vwap_sol_per_m,
                    u10s_buyers=card.u10s_buyers,
                    net10s_sol=card.net10s_sol,
                    s01_unexited_pct=card.s01_unexited_pct,
                    purity=card.live_purity_score,
                    channels=list(card.target_channels),
                )

            # Claim lifetime single-entry quota ONLY after RiskManager / Trader accepts the order.
            if (
                "BOT" in card.target_channels
                and not self.evaluator.has_bot_entered(state.mint)
                and state.entry_count < self.cfg.runtime.max_entries_per_mint
            ):
                pos = self.shadow_trader.on_bot_signal(card, state)
                if pos is not None:
                    self.evaluator.mark_bot_entered(state)
                    self.signal_hub.record_position_sync(pos)

        return accepted_cards

    async def process_event_async(
        self,
        ev: ChainEvent,
        program_id: Optional[str] = None,
    ) -> List[SignalCard]:
        """Async wrapper pushing WebSocket & Telegram notifications on new signals, gate blocks, and position updates."""
        self._pending_ws_gate_blocks.clear()
        prev_closed = len(self.shadow_trader.closed_positions)
        cards = self.process_event_sync(ev, program_id=program_id)
        if self._pending_ws_gate_blocks:
            blocks = list(self._pending_ws_gate_blocks)
            self._pending_ws_gate_blocks.clear()
            for gp in blocks:
                await self.signal_hub.broadcast(gp)
        for card in cards:
            await self.signal_hub.broadcast({"type": "SIGNAL", "data": card.to_dict()})
            if "HUMAN" in card.target_channels and self.signal_hub.tg_enabled:
                self.signal_hub.enqueue_telegram(format_telegram_signal_markdown(card))
        if len(self.shadow_trader.closed_positions) > prev_closed:
            latest_pos = self.shadow_trader.closed_positions[-1]
            await self.signal_hub.broadcast({"type": "POSITION_UPDATE", "data": latest_pos.to_dict()})
        return cards

    def mark_data_gap(self) -> int:
        """Stream gap detected: every in-RAM pool has an incomplete ledger -> exclude from auto-entries."""
        for st in self.active_pools.values():
            st.data_gap = True
        return len(self.active_pools)

    def _evict_dormant_summaries(self, now_ts: int) -> List[CompletedPoolSummary]:
        ttl = self.cfg.runtime.pool_dormant_archive_sec
        to_evict = [
            mint
            for mint, st in self.active_pools.items()
            if st.last_event_ts > 0 and (now_ts - st.last_event_ts) >= ttl
        ]
        summaries: List[CompletedPoolSummary] = []
        for mint in to_evict:
            st = self.active_pools.pop(mint)
            closed_pos = self.shadow_trader.force_settle_dormant_pool(st)
            if closed_pos is not None:
                self.signal_hub.record_position_sync(closed_pos)
            if mint not in self.shadow_trader.active_positions:
                self._evicted_mints[mint] = None
                self._evicted_mints.move_to_end(mint)
                while len(self._evicted_mints) > self._MAX_EVICTED_MINTS:
                    self._evicted_mints.popitem(last=False)
            summaries.append(st.to_completed_summary())
        return summaries

    def persist_reputation_snapshot(self, force: bool = False) -> bool:
        """Persist incremental ReputationStore state (L1 devs, LIVE_SYN_* bridges, SERIAL_RUGGERs) to SQLite."""
        return self.graph_updater.persist_reputation_if_configured(force=force)

    def hydrate_from_audit_logs(self, log_dir: str | Path) -> Dict[str, int]:
        """Rehydrate UI signal feed, gate block counters/history, and missing trade symbols from JSONL logs on restart."""
        ldir = Path(log_dir)
        dec_path = ldir / "decisions.jsonl"
        gate_path = ldir / "gate_blocks.jsonl"
        sym_map: Dict[str, tuple[str, str]] = {}
        restored_signals = 0
        restored_gates = 0

        if dec_path.exists():
            try:
                lines = dec_path.read_bytes().splitlines()[-1200:]
                sig_rows: List[Dict[str, Any]] = []
                for raw in lines:
                    if not raw.strip():
                        continue
                    try:
                        r = orjson.loads(raw)
                    except Exception:  # noqa: BLE001
                        continue
                    mint = str(r.get("mint") or "")
                    sym = str(r.get("symbol") or "")
                    name = str(r.get("name") or "")
                    if mint and sym:
                        prev_sym, prev_name = sym_map.get(mint, ("", ""))
                        sym_map[mint] = (sym or prev_sym, name or prev_name)
                    if r.get("event") == "SIGNAL_EMITTED" and mint:
                        sig_rows.append(
                            {
                                "signal_id": f"HIST_{r.get('slot', 0)}_{r.get('structure', '')}",
                                "mint": mint,
                                "token_symbol": sym,
                                "token_name": name,
                                "structure": str(r.get("structure") or ""),
                                "branch": str(r.get("branch") or ""),
                                "slot": int(r.get("slot") or 0),
                                "block_time": int(r.get("ts") or 0),
                                "curve_pct": float(r.get("curve_pct") or 0.0),
                                "signal_price_sol_per_m": float(r.get("price") or 0.0),
                                "live_vwap_sol_per_m": float(r.get("vwap") or 0.0),
                                "u10s_buyers": int(r.get("u10s_buyers") or 0),
                                "net10s_sol": float(r.get("net10s_sol") or 0.0),
                                "s01_unexited_pct": float(r.get("s01_unexited_pct") or 0.0),
                                "live_purity_score": float(r.get("purity") or 0.0),
                                "target_channels": list(r.get("channels") or []),
                            }
                        )
                for item in sig_rows[-self.signal_hub.signals_history.maxlen :]:  # type: ignore[index]
                    self.signal_hub.signals_history.appendleft(item)
                    restored_signals += 1
            except Exception:  # noqa: BLE001
                pass

        for pos in getattr(self.trader, "closed_positions", []):
            if not pos.token_symbol and pos.mint in sym_map:
                pos.token_symbol, pos.token_name = sym_map[pos.mint]

        if gate_path.exists():
            try:
                glines = gate_path.read_bytes().splitlines()[-5000:]
                recent_g: List[Dict[str, Any]] = []
                for raw in glines:
                    if not raw.strip():
                        continue
                    try:
                        g = orjson.loads(raw)
                    except Exception:  # noqa: BLE001
                        continue
                    mint = str(g.get("mint") or "")
                    gate_str = str(g.get("gate") or "")
                    if not mint or not gate_str:
                        continue
                    try:
                        code = LethalGateCode(gate_str)
                    except ValueError:
                        continue
                    self.gate_telemetry.evaluated_mints.add(mint)
                    if code != LethalGateCode.NONE:
                        self.gate_telemetry.blocked_by_gate[code].add(mint)
                        if code == LethalGateCode.L1B_BURNER_BRIDGE and "prior=0" in str(g.get("detail") or ""):
                            self.gate_telemetry.unmasked_fresh_burner_devs.add(mint)
                    self._logged_blocked_mints[mint] = None
                    self._logged_blocked_mints.move_to_end(mint)
                    while len(self._logged_blocked_mints) > self._MAX_LOGGED_BLOCKED:
                        self._logged_blocked_mints.popitem(last=False)
                    recent_g.append(
                        {
                            "mint": mint,
                            "gate": gate_str,
                            "detail": str(g.get("detail") or ""),
                            "curve_pct": float(g.get("curve_pct") or 0.0),
                            "slot": int(g.get("slot") or 0),
                            "token_symbol": str(g.get("symbol") or sym_map.get(mint, ("", ""))[0]),
                            "token_name": sym_map.get(mint, ("", ""))[1],
                        }
                    )
                    restored_gates += 1
                for item in recent_g[-self.signal_hub.gate_blocks_history.maxlen :]:  # type: ignore[index]
                    self.signal_hub.gate_blocks_history.appendleft(item)
            except Exception:  # noqa: BLE001
                pass

        return {"restored_signals": restored_signals, "restored_gates": restored_gates}

    def sweep_dormant_pools(self, now_ts: int, run_graph_updates: bool = True) -> int:
        """Archive pools silent >= 15 minutes (`900s`), settle residual positions, and free RAM."""
        summaries = self._evict_dormant_summaries(now_ts)
        for summary in summaries:
            if run_graph_updates:
                self.graph_updater.ingest_completed_pool(summary)
            else:
                for w in summary.all_traders:
                    self.reputation.record_wallet_token_participation(w, summary.mint, summary.end_ts)
        self.graph_updater.persist_reputation_if_configured()
        return len(summaries)

    async def sweep_dormant_pools_async(self, now_ts: int, run_graph_updates: bool = True) -> int:
        """Non-blocking sweep for live daemons: offloads Louvain graph evolution to a worker thread."""
        summaries = self._evict_dormant_summaries(now_ts)
        if not summaries:
            self.graph_updater.persist_reputation_if_configured()
            return 0
        if run_graph_updates:
            await self.graph_updater.ingest_completed_pools_async(summaries)
        else:
            for summary in summaries:
                for w in summary.all_traders:
                    self.reputation.record_wallet_token_participation(w, summary.mint, summary.end_ts)
        self.graph_updater.persist_reputation_if_configured()
        return len(summaries)

    def finalize_all_pools(self, run_graph_updates: bool = False) -> None:
        """Flush all remaining in-memory pools at the end of an offline replay batch."""
        for mint in list(self.active_pools.keys()):
            st = self.active_pools.pop(mint)
            if st.is_graduated:
                self.shadow_trader.update_graduation_flag(mint, True)
            closed_pos = self.shadow_trader.force_settle_dormant_pool(st)
            if closed_pos is not None:
                self.signal_hub.record_position_sync(closed_pos)
            summary = st.to_completed_summary()
            if run_graph_updates:
                self.graph_updater.ingest_completed_pool(summary)
            else:
                for w in summary.all_traders:
                    self.reputation.record_wallet_token_participation(w, st.mint, st.last_event_ts)

    def replay_events(self, events: Iterable[ChainEvent], run_graph_updates: bool = False) -> Dict[str, Any]:
        for idx, ev in enumerate(events):
            if idx % 200 == 0:
                self.circuit_breaker.record_heartbeat()
            self.process_event_sync(ev)
        self.finalize_all_pools(run_graph_updates=run_graph_updates)
        return self.telemetry_snapshot()

    def replay_parquet(
        self,
        parquet_glob_or_path: str | Path,
        run_graph_updates: bool = False,
    ) -> Dict[str, Any]:
        """Deterministically replay a cleaned ZSTD Parquet dataset in strict chronological token order."""
        df = pl.read_parquet(str(parquet_glob_or_path))
        tok_order = (
            df.group_by("token_id")
            .agg(pl.col("start_time").min().alias("t0"))
            .sort(["t0", "token_id"])["token_id"]
            .to_list()
        )
        parts = {
            str(p["token_id"][0]): p.sort("tx_idx")
            for p in df.partition_by("token_id", maintain_order=True)
        }
        for tid in tok_order:
            self.circuit_breaker.record_heartbeat()
            part = parts[str(tid)]
            has_gen = bool(part["has_genesis_mint"][0])
            dev_w = str(part["dev_wallet"][0] or "")
            is_grad = bool(part["is_graduated"][0])

            # Pre-seed genesis metadata if raw trade_type==8 row wasn't preserved separately
            rows = part.to_dicts()
            if has_gen and not any(int(r["trade_type"]) == 8 for r in rows):
                r0 = rows[0]
                self.process_event_sync(
                    ChainEvent(
                        mint=str(tid),
                        kind=EventKind.MINT,
                        slot=int(r0["block_id"]),
                        block_time=int(r0["start_time"]),
                        token_amount_ui=1_000_000_000.0,
                        ori_sender=dev_w,
                        trader_wallet=dev_w,
                    )
                )

            for r in rows:
                self.process_event_sync(parquet_row_to_chain_event(r))

            st = self.active_pools.pop(str(tid), None)
            if st is not None:
                if is_grad:
                    st.is_graduated = True
                self.shadow_trader.update_graduation_flag(str(tid), st.is_graduated)
                self.shadow_trader.force_settle_dormant_pool(st)
                summary = st.to_completed_summary()
                if run_graph_updates:
                    self.graph_updater.ingest_completed_pool(summary)
                else:
                    for w in summary.all_traders:
                        self.reputation.record_wallet_token_participation(w, st.mint, st.last_event_ts)

        return self.telemetry_snapshot()

    def signals_by_structure(self) -> Dict[str, List[str]]:
        out: Dict[str, List[str]] = {"S1": [], "S2": [], "S3": [], "GRAD_WATCH": []}
        for c in self.emitted_signals:
            out.setdefault(c.structure, []).append(c.mint)
        return out

    def telemetry_snapshot(self, include_signal_mints: bool = True) -> Dict[str, Any]:
        sigs = self.signals_by_structure()
        snap: Dict[str, Any] = {
            "schema_version": self.cfg.schema_version,
            "processed_events": self.processed_events,
            "active_pools_in_ram": len(self.active_pools),
            "stream_health": {
                "connected": self.circuit_breaker.connected,
                "heartbeat_lag_ms": self.circuit_breaker.current_lag_ms(),
                "entries_halted": not self.circuit_breaker.can_open_new_positions(),
                "fallback_rpc_exit_active": self.circuit_breaker.should_use_fallback_rpc_for_exits(),
            },
            "reputation": self.reputation.stats(),
            "lethal_gates": self.gate_telemetry.snapshot(),
            "signal_counts": {k: len(v) for k, v in sigs.items()},
            "trading_mode": self.trading_mode,
            "live_guard_blocks": dict(self.live_guard_blocks),
            "shadow_trading": self.shadow_trader.summary(),
            "graph_worker": {
                "archived_pools": self.graph_updater.archived_pools_count,
                "master5_updates_applied": self.graph_updater.master5_updates_applied,
                "master1_updates_applied": self.graph_updater.master1_updates_applied,
            },
        }
        if include_signal_mints:
            snap["signals_by_structure"] = sigs
        return snap
