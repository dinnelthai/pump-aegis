"""Command-line entrypoint for Pump-Aegis v2.1 (`replay`, `serve`, `run`, `check`, `kill-switch`, `positions`, `flatten`)."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
import time

import uvicorn

from pump_aegis.engine import PumpAegisEngine
from pump_aegis.ingest.stream_supervisor import SolanaPumpWsStream
from pump_aegis.server import create_signal_app


def _cmd_replay(args: argparse.Namespace) -> int:
    t0 = time.perf_counter()
    engine = PumpAegisEngine(
        order_sol=args.order_sol,
        shadow_ledger_path=args.ledger,
        enforce_buy_slippage_guard=not args.no_slippage_cap,
    )
    snap = engine.replay_parquet(args.parquet, run_graph_updates=args.graph_evolve)
    snap["wall_sec"] = round(time.perf_counter() - t0, 3)
    print(json.dumps(snap, ensure_ascii=False, indent=2))
    return 0


def _cmd_serve(args: argparse.Namespace) -> int:
    from pump_aegis.state.persistence import TradeStore

    store = TradeStore(Path("runtime_data/pump_aegis.db")) if args.ws_url else None
    engine = PumpAegisEngine(
        order_sol=args.order_sol,
        shadow_ledger_path=Path("runtime_data/shadow_trades.jsonl"),
        store=store,
    )
    if args.preload_fixture:
        repo_root = Path(__file__).resolve().parents[2]
        fx = repo_root / "tests" / "fixtures" / "oos_sample_slice.parquet"
        if fx.exists():
            engine.replay_parquet(fx)

    app = create_signal_app(engine)

    if args.ws_url:
        @app.on_event("startup")
        async def _start_ws() -> None:
            ws_stream = SolanaPumpWsStream(args.ws_url, engine.cfg, engine.circuit_breaker)

            async def _consume() -> None:
                async for ev in ws_stream.stream_events():
                    await engine.process_event_async(ev, program_id=engine.cfg.protocol.pumpfun_program_id)

            async def _sweeper() -> None:
                while True:
                    await asyncio.sleep(30.0)
                    engine.reload_config_if_changed()
                    await engine.sweep_dormant_pools_async(int(time.time()), run_graph_updates=True)

            asyncio.create_task(_consume())
            asyncio.create_task(_sweeper())

        @app.on_event("shutdown")
        async def _stop_ws() -> None:
            engine.persist_reputation_snapshot(force=True)
            await engine.signal_hub.close()
            if store is not None:
                store.close()

    uvicorn.run(app, host=args.host, port=args.port, log_level="info")
    return 0


def _setup_logging(verbose: bool = False) -> None:
    import logging

    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s | %(message)s",
    )


def _cmd_run(args: argparse.Namespace) -> int:
    from pump_aegis.live_config import load_live_config
    from pump_aegis.live_runner import LiveBotRunner

    _setup_logging(args.verbose)
    live_cfg = load_live_config(args.config)
    runner = LiveBotRunner(live_cfg, mode=args.mode)
    runner.build()
    print(json.dumps(runner.describe(), ensure_ascii=False, indent=2))
    if runner.mode in ("canary", "live") and not args.yes:
        print(f"\n!!! {runner.mode.upper()} mode sends REAL orders with REAL SOL. Re-run with --yes to confirm.")
        return 2
    asyncio.run(runner.run_forever(serve=args.serve, host=args.host, port=args.port, flatten_on_exit=args.flatten_on_exit))
    return 0


def _cmd_check(args: argparse.Namespace) -> int:
    from pump_aegis.chain.keypair_loader import KeypairLoadError, load_keypair
    from pump_aegis.live_config import load_live_config, redact_url
    from pump_aegis.live_runner import build_rpc

    live_cfg = load_live_config(args.config)
    report: dict = {"config": live_cfg.source_path, "mode": live_cfg.run_mode, "problems": live_cfg.validate()}
    try:
        kp = load_keypair(live_cfg.keypair_path or None, live_cfg.private_key_env)
        report["wallet"] = str(kp.pubkey())
    except KeypairLoadError as exc:
        kp = None
        report["wallet"] = f"NOT LOADED ({exc})"

    async def _probe() -> None:
        if not live_cfg.active_rpc_endpoints:
            return
        rpc = build_rpc(live_cfg)
        probes = []
        for ep in rpc.endpoints:
            t0 = time.perf_counter()
            try:
                single = type(rpc)([ep])
                slot = await single.get_slot()
                await single.close()
                probes.append({"name": ep.name, "url": redact_url(ep.url), "slot": slot, "ms": round((time.perf_counter() - t0) * 1000, 1)})
            except Exception as exc:  # noqa: BLE001
                probes.append({"name": ep.name, "url": redact_url(ep.url), "error": f"{type(exc).__name__}: {str(exc)[:120]}"})
        report["rpc_probes"] = probes
        if kp is not None:
            try:
                report["wallet_balance_sol"] = (await rpc.get_balance_lamports(str(kp.pubkey()))) / 1e9
            except Exception as exc:  # noqa: BLE001
                report["wallet_balance_sol"] = f"error: {exc}"
        await rpc.close()

    asyncio.run(_probe())
    report["stream_sources"] = [f"{s.name} [{s.kind}] {redact_url(s.url)}" for s in live_cfg.active_stream_sources]
    report["senders"] = [f"{s.name} [{s.kind}] {redact_url(s.url)}" for s in live_cfg.active_senders]
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if not report["problems"] else 1


def _cmd_kill_switch(args: argparse.Namespace) -> int:
    from pump_aegis.live_config import load_live_config
    from pump_aegis.risk.risk_manager import RiskManager
    from pump_aegis.state.persistence import TradeStore

    live_cfg = load_live_config(args.config)
    store = TradeStore(live_cfg.sqlite_path)
    risk = RiskManager(live_cfg.risk, live_cfg.run_mode, store)
    if args.action == "on":
        risk.set_kill_switch(True, args.reason)
    elif args.action == "off":
        risk.set_kill_switch(False, args.reason)
    print(json.dumps({"kill_switch": risk.kill_switch_active(), "file": str(risk.kill_switch_path)}))
    store.close()
    return 0


def _cmd_positions(args: argparse.Namespace) -> int:
    from pump_aegis.live_config import load_live_config
    from pump_aegis.state.persistence import TradeStore, utc_date

    live_cfg = load_live_config(args.config)
    store = TradeStore(live_cfg.sqlite_path)
    modes = (args.mode,) if args.mode else ("dryrun", "canary", "live")
    out = {
        "open": [p.to_dict() for p in store.load_open_positions()],
        "recent_closed": store.recent_closed(args.limit, modes=modes),
        "today_net_sol": {m: store.daily_realized_net_sol(utc_date(), modes=(m,)) for m in modes},
        "recent_risk_events": store.recent_risk_events(20),
    }
    print(json.dumps(out, ensure_ascii=False, indent=2, default=str))
    store.close()
    return 0


def _cmd_diagnose(args: argparse.Namespace) -> int:
    from pump_aegis.diagnostics import build_diagnostic_report
    from pump_aegis.live_config import load_live_config

    live_cfg = load_live_config(args.config)
    log_dir = Path(live_cfg.sqlite_path).resolve().parent / "logs"
    rep = build_diagnostic_report(log_dir=log_dir, tail_decisions=args.tail)
    print(json.dumps(rep, ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_flatten(args: argparse.Namespace) -> int:
    from pump_aegis.live_config import load_live_config
    from pump_aegis.live_runner import LiveBotRunner

    _setup_logging(False)
    live_cfg = load_live_config(args.config)
    runner = LiveBotRunner(live_cfg, mode=args.mode)
    if runner.mode == "shadow":
        print("flatten requires a dryrun/canary/live mode")
        return 2
    runner.build(with_stream=False)

    async def _go() -> int:
        assert runner.trader is not None and runner.executor is not None and runner.blockhash is not None
        await runner.executor.refresh_balance()
        await runner.blockhash.refresh()
        await runner.trader.recover_open_positions()
        n = await runner.trader.flatten_all("CLI_FLATTEN")
        await runner.shutdown()
        return n

    print(json.dumps({"flattened": asyncio.run(_go())}))
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="pump-aegis",
        description="Pump-Aegis v2.1: Solana Pure Pump.fun Inner-Pool Auto-Bot & Signal Terminal",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_rep = sub.add_parser("replay", help="Run deterministic causal replay on ZSTD Parquet dataset")
    p_rep.add_argument("--parquet", required=True, help="Path or glob to ZSTD Parquet trades")
    p_rep.add_argument("--order-sol", type=float, default=0.25, help="Simulated SOL size per Auto-Bot trade")
    p_rep.add_argument("--ledger", default="runtime_data/replay_shadow_ledger.jsonl", help="Output JSONL trade ledger")
    p_rep.add_argument("--graph-evolve", action="store_true", help="Enable live incremental Master 1 & 5 graph updates")
    p_rep.add_argument("--no-slippage-cap", action="store_true", help="Disable 10%%/8%% maxSolCost buy slippage cancel")

    p_srv = sub.add_parser("serve", help="Start Real-Time Signal Terminal UI + WebSocket/REST Server")
    p_srv.add_argument("--host", default=os.environ.get("SIGNAL_SERVER_HOST", "127.0.0.1"))
    p_srv.add_argument("--port", type=int, default=int(os.environ.get("SIGNAL_SERVER_PORT", "8787")))
    p_srv.add_argument("--ws-url", default=os.environ.get("SOLANA_WS_URL", ""), help="Optional live Solana WSS URL")
    p_srv.add_argument("--order-sol", type=float, default=0.25)
    p_srv.add_argument("--preload-fixture", action="store_true", help="Preload OOS sample signals on startup")

    p_run = sub.add_parser("run", help="Run the self-trading bot on live Pump.fun data (shadow|dryrun|canary|live)")
    p_run.add_argument("--config", default=None, help="Live TOML config (default config/live.toml, else live.example.toml)")
    p_run.add_argument("--mode", choices=["shadow", "dryrun", "canary", "live"], default=None, help="Override [mode].run_mode")
    p_run.add_argument("--serve", action="store_true", help="Also serve the signal terminal UI / REST API")
    p_run.add_argument("--host", default=os.environ.get("SIGNAL_SERVER_HOST", "127.0.0.1"))
    p_run.add_argument("--port", type=int, default=int(os.environ.get("SIGNAL_SERVER_PORT", "8787")))
    p_run.add_argument("--flatten-on-exit", action="store_true", help="Market-sell all open positions on SIGINT/SIGTERM")
    p_run.add_argument("--yes", action="store_true", help="Confirm real-money canary/live trading")
    p_run.add_argument("-v", "--verbose", action="store_true")

    p_chk = sub.add_parser("check", help="Validate live config, load wallet pubkey, probe RPC latency & balance")
    p_chk.add_argument("--config", default=None)

    p_ks = sub.add_parser("kill-switch", help="Toggle / inspect the global entry kill switch")
    p_ks.add_argument("action", choices=["on", "off", "status"])
    p_ks.add_argument("--reason", default="cli")
    p_ks.add_argument("--config", default=None)

    p_pos = sub.add_parser("positions", help="Show open positions, recent closed trades and today's PnL from SQLite")
    p_pos.add_argument("--config", default=None)
    p_pos.add_argument("--mode", default=None)
    p_pos.add_argument("--limit", type=int, default=30)

    p_fl = sub.add_parser("flatten", help="Emergency: market-sell every open position recorded in SQLite")
    p_fl.add_argument("--config", default=None)
    p_fl.add_argument("--mode", choices=["dryrun", "canary", "live"], default=None)

    p_diag = sub.add_parser("diagnose", help="Summarize 24h funnel, cancel/exit reasons, slippage, and stream health")
    p_diag.add_argument("--config", default=None)
    p_diag.add_argument("--tail", type=int, default=5000)

    args = parser.parse_args()
    if args.cmd == "replay":
        raise SystemExit(_cmd_replay(args))
    if args.cmd == "serve":
        raise SystemExit(_cmd_serve(args))
    handlers = {
        "run": _cmd_run,
        "check": _cmd_check,
        "kill-switch": _cmd_kill_switch,
        "positions": _cmd_positions,
        "flatten": _cmd_flatten,
        "diagnose": _cmd_diagnose,
    }
    raise SystemExit(handlers[args.cmd](args))


if __name__ == "__main__":
    main()
