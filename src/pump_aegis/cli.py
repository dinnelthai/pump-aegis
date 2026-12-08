"""CLI entrypoint for Pump-Aegis (`replay`, `serve`, `run`, `check`, `kill-switch`, `positions`, `flatten`, `diagnose`)."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
from pathlib import Path
import time

import uvicorn

from pump_aegis.engine import PumpAegisEngine
from pump_aegis.ingest.stream_supervisor import SolanaPumpWsStream
from pump_aegis.server import create_signal_app


def _cmd_replay(args: argparse.Namespace) -> int:
    t0 = time.perf_counter()
    snap = PumpAegisEngine(order_sol=args.order_sol, shadow_ledger_path=args.ledger, enforce_buy_slippage_guard=not args.no_slippage_cap).replay_parquet(args.parquet, run_graph_updates=args.graph_evolve)
    snap["wall_sec"] = round(time.perf_counter() - t0, 3)
    print(json.dumps(snap, ensure_ascii=False, indent=2))
    return 0


def _cmd_serve(args: argparse.Namespace) -> int:
    from pump_aegis.state.persistence import TradeStore
    store = TradeStore(Path("runtime_data/pump_aegis.db")) if args.ws_url else None
    engine = PumpAegisEngine(order_sol=args.order_sol, shadow_ledger_path=Path("runtime_data/shadow_trades.jsonl"), store=store)
    if args.preload_fixture and (fx := Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "oos_sample_slice.parquet").exists():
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
            if store is not None: store.close()
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")
    return 0


def _cmd_run(args: argparse.Namespace) -> int:
    from pump_aegis.live_config import load_live_config
    from pump_aegis.live_runner import LiveBotRunner
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s %(name)s | %(message)s")
    runner = LiveBotRunner(load_live_config(args.config), mode=args.mode)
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
        kp, report["wallet"] = None, f"NOT LOADED ({exc})"

    async def _probe() -> None:
        if not live_cfg.active_rpc_endpoints: return
        rpc, probes = build_rpc(live_cfg), []
        for ep in rpc.endpoints:
            t0 = time.perf_counter()
            try:
                single = type(rpc)([ep])
                slot = await single.get_slot()
                await single.close()
                probes.append({"name": ep.name, "url": redact_url(ep.url), "slot": slot, "ms": round((time.perf_counter() - t0) * 1000, 1)})
            except Exception as exc:
                probes.append({"name": ep.name, "url": redact_url(ep.url), "error": f"{type(exc).__name__}: {str(exc)[:120]}"})
        report["rpc_probes"] = probes
        if kp is not None:
            try: report["wallet_balance_sol"] = (await rpc.get_balance_lamports(str(kp.pubkey()))) / 1e9
            except Exception as exc: report["wallet_balance_sol"] = f"error: {exc}"
        await rpc.close()

    asyncio.run(_probe())
    report["stream_sources"] = [f"{s.name} [{s.kind}] {redact_url(s.url)}" + (f" ({len(s.urls)} keys)" if len(getattr(s, "urls", ())) > 1 else "") for s in live_cfg.active_stream_sources]
    report["senders"] = [f"{s.name} [{s.kind}] {redact_url(s.url)}" for s in live_cfg.active_senders]
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if not report["problems"] else 1


def _cmd_kill_switch(args: argparse.Namespace) -> int:
    from pump_aegis.live_config import load_live_config
    from pump_aegis.risk.risk_manager import RiskManager
    from pump_aegis.state.persistence import TradeStore
    lcfg = load_live_config(args.config)
    store = TradeStore(lcfg.sqlite_path)
    risk = RiskManager(lcfg.risk, lcfg.run_mode, store)
    if args.action in ("on", "off"): risk.set_kill_switch(args.action == "on", args.reason)
    print(json.dumps({"kill_switch": risk.kill_switch_active(), "file": str(risk.kill_switch_path)}))
    store.close()
    return 0


def _cmd_positions(args: argparse.Namespace) -> int:
    from pump_aegis.live_config import load_live_config
    from pump_aegis.state.persistence import TradeStore, utc_date
    store = TradeStore(load_live_config(args.config).sqlite_path)
    modes = (args.mode,) if args.mode else ("dryrun", "canary", "live")
    print(json.dumps({"open": [p.to_dict() for p in store.load_open_positions()], "recent_closed": store.recent_closed(args.limit, modes=modes), "today_net_sol": {m: store.daily_realized_net_sol(utc_date(), modes=(m,)) for m in modes}, "recent_risk_events": store.recent_risk_events(20)}, ensure_ascii=False, indent=2, default=str))
    store.close()
    return 0


def _cmd_diagnose(args: argparse.Namespace) -> int:
    from pump_aegis.diagnostics import build_diagnostic_report
    from pump_aegis.live_config import load_live_config
    print(json.dumps(build_diagnostic_report(log_dir=Path(load_live_config(args.config).sqlite_path).resolve().parent / "logs", tail_decisions=args.tail), ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_flatten(args: argparse.Namespace) -> int:
    from pump_aegis.live_config import load_live_config
    from pump_aegis.live_runner import LiveBotRunner
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s | %(message)s")
    runner = LiveBotRunner(load_live_config(args.config), mode=args.mode)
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
    parser = argparse.ArgumentParser(prog="pump-aegis", description="Pump-Aegis: Solana Pure Pump.fun Inner-Pool Auto-Bot & Signal Terminal")
    sub = parser.add_subparsers(dest="cmd", required=True)
    d_host, d_port = os.environ.get("SIGNAL_SERVER_HOST", "127.0.0.1"), int(os.environ.get("SIGNAL_SERVER_PORT", "8787"))

    p = sub.add_parser("replay")
    p.add_argument("--parquet", required=True); p.add_argument("--order-sol", type=float, default=0.25)
    p.add_argument("--ledger", default="runtime_data/replay_shadow_ledger.jsonl")
    p.add_argument("--graph-evolve", action="store_true"); p.add_argument("--no-slippage-cap", action="store_true")

    p = sub.add_parser("serve")
    p.add_argument("--host", default=d_host); p.add_argument("--port", type=int, default=d_port)
    p.add_argument("--ws-url", default=os.environ.get("SOLANA_WS_URL", ""))
    p.add_argument("--order-sol", type=float, default=0.25); p.add_argument("--preload-fixture", action="store_true")

    p = sub.add_parser("run")
    p.add_argument("--config", default=None); p.add_argument("--mode", choices=["shadow", "dryrun", "canary", "live"], default=None)
    p.add_argument("--serve", action="store_true"); p.add_argument("--host", default=d_host); p.add_argument("--port", type=int, default=d_port)
    p.add_argument("--flatten-on-exit", action="store_true"); p.add_argument("--yes", action="store_true"); p.add_argument("-v", "--verbose", action="store_true")

    sub.add_parser("check").add_argument("--config", default=None)
    p = sub.add_parser("kill-switch"); p.add_argument("action", choices=["on", "off", "status"]); p.add_argument("--reason", default="cli"); p.add_argument("--config", default=None)
    p = sub.add_parser("positions"); p.add_argument("--config", default=None); p.add_argument("--mode", default=None); p.add_argument("--limit", type=int, default=30)
    p = sub.add_parser("flatten"); p.add_argument("--config", default=None); p.add_argument("--mode", choices=["dryrun", "canary", "live"], default=None)
    p = sub.add_parser("diagnose"); p.add_argument("--config", default=None); p.add_argument("--tail", type=int, default=5000)

    args = parser.parse_args()
    raise SystemExit({"replay": _cmd_replay, "serve": _cmd_serve, "run": _cmd_run, "check": _cmd_check, "kill-switch": _cmd_kill_switch, "positions": _cmd_positions, "flatten": _cmd_flatten, "diagnose": _cmd_diagnose}[args.cmd](args))


if __name__ == "__main__":
    main()
