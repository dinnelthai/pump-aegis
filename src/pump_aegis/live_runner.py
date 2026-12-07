"""Self-trading bot runner: live multi-source stream -> engine (gates/S1-S3) -> trader (shadow/dryrun/canary/live)."""

from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path
import signal
import time
from typing import Any, Dict, List, Optional

from solders.keypair import Keypair

from pump_aegis.chain.keypair_loader import load_keypair
from pump_aegis.chain.rpc_client import BlockhashCache, MultiRpcClient, RpcEndpoint
from pump_aegis.config import HotReloadConfigManager
from pump_aegis.diagnostics import DiagnosticAuditLogger, attach_rotating_file_logger
from pump_aegis.engine import PumpAegisEngine
from pump_aegis.execution.live_trader import LiveTrader
from pump_aegis.execution.order_executor import PumpOrderExecutor, TxBroadcaster
from pump_aegis.execution.shadow_paper_trader import ShadowPaperTrader
from pump_aegis.ingest.live_sources import MultiSourceStream, build_sources_from_config
from pump_aegis.live_config import LiveConfig, redact_url
from pump_aegis.models import PositionRecord
from pump_aegis.risk.risk_manager import RiskManager
from pump_aegis.state.persistence import TradeStore
from pump_aegis.strategy.exit_state_machine import ExitStateMachine

log = logging.getLogger("pump_aegis.runner")


def build_rpc(live_cfg: LiveConfig) -> MultiRpcClient:
    eps = [RpcEndpoint(name=e.name, url=e.http_url, read=e.read, send=e.send) for e in live_cfg.active_rpc_endpoints]
    return MultiRpcClient(eps)


class LiveBotRunner:
    def __init__(self, live_cfg: LiveConfig, mode: Optional[str] = None, seed_dir: Optional[str] = None) -> None:
        self.live_cfg = live_cfg
        self.mode = (mode or live_cfg.run_mode).lower()
        live_cfg.run_mode = self.mode
        self.seed_dir = seed_dir
        data_root = Path(live_cfg.sqlite_path).resolve().parent
        attach_rotating_file_logger(data_root / "logs")
        self.audit = DiagnosticAuditLogger(data_root / "logs")
        self.store = TradeStore(live_cfg.sqlite_path)
        self.config_manager = HotReloadConfigManager()
        self.rpc: Optional[MultiRpcClient] = None
        self.blockhash: Optional[BlockhashCache] = None
        self.executor: Optional[PumpOrderExecutor] = None
        self.trader: Optional[Any] = None
        self.risk: Optional[RiskManager] = None
        self.engine: Optional[PumpAegisEngine] = None
        self.stream: Optional[MultiSourceStream] = None
        self._tasks: List[asyncio.Task] = []
        self._http_server: Optional[Any] = None
        self._http_task: Optional[asyncio.Task] = None
        self.started_ts: int = 0
        self._stopping = asyncio.Event()

    # ------------------------------------------------------------------ assembly
    def build(self, with_stream: bool = True) -> PumpAegisEngine:
        problems = self.live_cfg.validate()
        if not with_stream:
            problems = [p for p in problems if "stream source" not in p]
        if problems:
            raise SystemExit("live config invalid:\n  - " + "\n  - ".join(problems))
        scfg = self.live_cfg.stream
        cfg = self.config_manager.current
        data_root = Path(self.live_cfg.sqlite_path).resolve().parent
        shadow_ledger = data_root / "shadow_live_trades.jsonl"
        trader: Any = None
        if self.mode != "shadow":
            kp = load_keypair(self.live_cfg.keypair_path or None, self.live_cfg.private_key_env)
            self.rpc = build_rpc(self.live_cfg)
            broadcaster = TxBroadcaster(self.live_cfg.active_senders, rpc=self.rpc)
            self.blockhash = BlockhashCache(self.rpc)
            self.executor = PumpOrderExecutor(
                kp, self.rpc, broadcaster, self.blockhash, self.live_cfg.execution, self.live_cfg.sender,
                simulate_only=(self.mode == "dryrun"),
            )
            self.risk = RiskManager(self.live_cfg.risk, self.mode, self.store)
            trader = LiveTrader(
                cfg, ExitStateMachine(cfg), self.executor, self.risk, self.store, self.live_cfg, self.mode,
            )
            trader.audit = self.audit
            self.trader = trader
        else:
            self.risk = RiskManager(self.live_cfg.risk, "shadow", self.store)
            if self.live_cfg.active_rpc_endpoints:
                self.rpc = build_rpc(self.live_cfg)
                self.executor = PumpOrderExecutor(
                    Keypair(),
                    self.rpc,
                    TxBroadcaster([], rpc=self.rpc),
                    BlockhashCache(self.rpc),
                    self.live_cfg.execution,
                    self.live_cfg.sender,
                    simulate_only=True,
                )
            sim_init_sol = float(os.environ.get("SIM_INITIAL_SOL", "2.0"))
            live_timeout_slots = max(3, int(round(self.live_cfg.sender.buy_confirm_timeout_sec / 0.4)))
            trader = ShadowPaperTrader(
                cfg,
                ExitStateMachine(cfg),
                order_sol=self.live_cfg.risk.order_sol,
                ledger_path=shadow_ledger,
                initial_balance_sol=sim_init_sol,
                risk=self.risk,
                audit=self.audit,
                live_pending_timeout_slots=live_timeout_slots,
                exec_cfg=self.live_cfg.execution,
                sender_cfg=self.live_cfg.sender,
                holder_check_fn=(self.executor.check_pre_buy_holder_safety if self.executor is not None else None),
            )
            self.trader = trader
        self.engine = PumpAegisEngine(
            config_manager=self.config_manager,
            seed_dir=self.seed_dir,
            order_sol=self.live_cfg.risk.order_sol,
            shadow_ledger_path=shadow_ledger,
            trader=trader,
            require_observed_create=scfg.require_observed_create,
            block_entries_after_gap=scfg.block_entries_after_gap,
            self_wallet=self.executor.wallet_str if (self.mode != "shadow" and self.executor is not None) else "",
            store=self.store,
            audit=self.audit,
        )
        self.engine.trading_mode = self.mode
        self.engine.hydrate_from_audit_logs(data_root / "logs")
        for p_dict in reversed(self.store.list_positions(limit=2000)):
            m = str(p_dict.get("mint") or "")
            if m and (int(p_dict.get("fill_ts") or 0) > 0 or p_dict.get("state") not in ("IDLE", "", None)):
                self.engine.evaluator._bot_entered_mints[m] = None
                self.engine.evaluator._bot_entered_mints.move_to_end(m)
        while len(self.engine.evaluator._bot_entered_mints) > self.engine.evaluator.max_tracked_mints:
            self.engine.evaluator._bot_entered_mints.popitem(last=False)
        if trader is not None and self.mode != "shadow":
            trader.alert_fn = self.engine.signal_hub._send_telegram
            trader.position_listener = self._on_position_update
        if with_stream:
            sources = build_sources_from_config([vars(s) for s in self.live_cfg.active_stream_sources], scfg.commitment)
            self.stream = MultiSourceStream(
                sources,
                self.engine.circuit_breaker,
                dedup_capacity=min(max(10_000, int(scfg.dedup_capacity)), 60_000),
                stall_gap_sec=scfg.stall_gap_sec,
                on_gap=lambda _g: self._on_gap(),
                on_late_fee_events=self.engine.ingest_late_fee_events,
            )
        return self.engine

    def _on_gap(self) -> None:
        assert self.engine is not None
        n = self.engine.mark_data_gap()
        self.store.record_risk_event("STREAM_GAP", f"pools_tainted={n}")
        log.warning("stream gap detected: %d pools excluded from auto-entry", n)

    def _on_position_update(self, pos: PositionRecord) -> None:
        assert self.engine is not None
        self.engine.signal_hub.record_position_sync(pos)
        try:
            asyncio.get_running_loop().create_task(
                self.engine.signal_hub.broadcast({"type": "POSITION_UPDATE", "data": pos.to_dict()})
            )
        except RuntimeError:
            pass

    def describe(self) -> Dict[str, Any]:
        c = self.live_cfg
        return {
            "mode": self.mode,
            "config": c.source_path,
            "rpc_endpoints": [f"{e.name}: {redact_url(e.http_url)}" for e in c.active_rpc_endpoints],
            "stream_sources": [f"{s.name} [{s.kind}]: {redact_url(s.url)}" for s in c.active_stream_sources],
            "senders": [f"{s.name} [{s.kind}]: {redact_url(s.url)}" for s in c.active_senders],
            "risk": vars(c.risk),
        }

    # ------------------------------------------------------------------ loops
    async def _consume(self) -> None:
        assert self.stream is not None and self.engine is not None
        pid = self.engine.cfg.protocol.pumpfun_program_id
        async for ev in self.stream.events():
            await self.engine.process_event_async(ev, program_id=pid)

    async def _sweeper(self) -> None:
        assert self.engine is not None
        while not self._stopping.is_set():
            await asyncio.sleep(30.0)
            try:
                self.engine.reload_config_if_changed()
                await self.engine.sweep_dormant_pools_async(int(time.time()), run_graph_updates=True)
            except Exception:  # noqa: BLE001
                log.exception("sweeper failed")

    async def _shadow_maintenance(self) -> None:
        assert self.engine is not None
        poll_sec = max(1.0, float(self.live_cfg.execution.moonbag_poll_sec))
        tick_sec = min(1.0, poll_sec)
        while not self._stopping.is_set():
            await asyncio.sleep(tick_sec)
            try:
                st_trader = self.engine.trader
                if isinstance(st_trader, ShadowPaperTrader):
                    amm_fn = self.executor.amm_price if self.executor is not None else None
                    coh_fn = self.executor.poll_cohort_offload_ratio if self.executor is not None else None
                    updated_list = await st_trader.maintenance_once(
                        self.engine.active_pools,
                        amm_price_fn=amm_fn,
                        amm_poll_interval_sec=poll_sec,
                        cohort_poll_fn=coh_fn,
                    )
                    for pos in updated_list:
                        self.engine.signal_hub.record_position_sync(pos)
                        await self.engine.signal_hub.broadcast({"type": "POSITION_UPDATE", "data": pos.to_dict()})
            except Exception:  # noqa: BLE001
                log.exception("shadow maintenance failed")

    async def _status_logger(self) -> None:
        assert self.engine is not None
        while not self._stopping.is_set():
            await asyncio.sleep(60.0)
            snap = self.engine.telemetry_snapshot(include_signal_mints=False)
            st = self.stream.snapshot() if self.stream else {}
            self.audit.record_health({"mode": self.mode, "status": snap, "stream": st})
            self.store.checkpoint_wal()
            log.info(
                "mode=%s events=%s pools=%s signals=%s lag=%.0fms dup=%s trading=%s",
                self.mode, snap["processed_events"], snap["active_pools_in_ram"], snap["signal_counts"],
                snap["stream_health"]["heartbeat_lag_ms"], st.get("duplicate_txs"),
                {k: snap["shadow_trading"].get(k) for k in ("closed_trades", "active_positions", "total_net_sol")},
            )

    async def start(self, serve: bool = False, host: str = "127.0.0.1", port: int = 8787) -> None:
        if self.engine is None:
            self.build()
        assert self.engine is not None
        self.started_ts = int(time.time())
        if self.audit is not None:
            self.audit.record_decision("SESSION_START", mode=self.mode)
        loop = asyncio.get_running_loop()
        if self.trader is not None and self.mode != "shadow":
            assert self.executor is not None and self.blockhash is not None
            await self.executor.refresh_balance()
            await self.blockhash.refresh()
            restored = await self.trader.recover_open_positions()
            log.info("wallet %s balance=%s SOL, restored %d open positions", self.executor.wallet_str, self.executor.balance_sol, restored)
            self._tasks.append(loop.create_task(self.blockhash.run(), name="blockhash"))
            self._tasks.append(loop.create_task(self.trader.maintenance_loop(self.engine.active_pools), name="maintenance"))
        elif self.mode == "shadow":
            self._tasks.append(loop.create_task(self._shadow_maintenance(), name="shadow-maintenance"))
        self._tasks.append(loop.create_task(self._consume(), name="consume"))
        self._tasks.append(loop.create_task(self._sweeper(), name="sweeper"))
        self._tasks.append(loop.create_task(self._status_logger(), name="status"))
        if serve:
            import uvicorn

            from pump_aegis.server import create_signal_app

            app = create_signal_app(self.engine)
            app.state.runner = self
            server = uvicorn.Server(uvicorn.Config(app, host=host, port=port, log_level="warning"))
            self._http_server = server
            self._http_task = loop.create_task(server.serve(), name="http")
            self._tasks.append(self._http_task)

    async def shutdown(self, flatten: bool = False) -> None:
        self._stopping.set()
        if self._http_server is not None:
            self._http_server.should_exit = True
            if self._http_task is not None and not self._http_task.done():
                try:
                    await asyncio.wait_for(asyncio.shield(self._http_task), timeout=2.0)
                except (asyncio.TimeoutError, asyncio.CancelledError, Exception):  # noqa: BLE001
                    pass
        if self.trader is not None and self.mode != "shadow":
            self.trader.stop()  # no new entries
            if flatten:
                n = await self.trader.flatten_all("SHUTDOWN_FLATTEN")
                log.warning("flattened %d positions on shutdown", n)
            await self.trader.drain(timeout=45.0)
        if self.stream is not None:
            self.stream.stop()
        if self.blockhash is not None:
            self.blockhash.stop()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        if self.executor is not None:
            await self.executor.broadcaster.close()
        if self.engine is not None:
            self.engine.persist_reputation_snapshot(force=True)
            await self.engine.signal_hub.close()
        if self.rpc is not None:
            await self.rpc.close()
        self.store.close()

    async def run_forever(self, serve: bool = False, host: str = "127.0.0.1", port: int = 8787, flatten_on_exit: bool = False) -> None:
        await self.start(serve=serve, host=host, port=port)
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop.set)
            except NotImplementedError:  # pragma: no cover
                pass
        await stop.wait()
        log.warning("shutdown requested (flatten_on_exit=%s)", flatten_on_exit)
        await self.shutdown(flatten=flatten_on_exit)
