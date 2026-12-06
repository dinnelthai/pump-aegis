"""Command-line entrypoint for Pump-Aegis v2.1 (`replay`, `serve`, `shadow`, `canary`)."""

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
    engine = PumpAegisEngine(
        order_sol=args.order_sol,
        shadow_ledger_path=Path("runtime_data/shadow_trades.jsonl"),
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
                    engine.sweep_dormant_pools(int(time.time()), run_graph_updates=True)

            asyncio.create_task(_consume())
            asyncio.create_task(_sweeper())

    uvicorn.run(app, host=args.host, port=args.port, log_level="info")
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

    args = parser.parse_args()
    if args.cmd == "replay":
        raise SystemExit(_cmd_replay(args))
    if args.cmd == "serve":
        raise SystemExit(_cmd_serve(args))


if __name__ == "__main__":
    main()
