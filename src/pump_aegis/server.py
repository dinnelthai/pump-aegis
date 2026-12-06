"""FastAPI + WebSocket Real-Time Signal Terminal Server & Live Replay Controller."""

from __future__ import annotations

import asyncio
import hmac
import os
from pathlib import Path
from typing import Any, Dict, Optional
from urllib.parse import urlparse

from fastapi import Depends, FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
import polars as pl

from pump_aegis.engine import PumpAegisEngine
from pump_aegis.ingest.pumpfun_decoder import parquet_row_to_chain_event
from pump_aegis.models import ChainEvent, EventKind


def create_signal_app(engine: Optional[PumpAegisEngine] = None, api_token: Optional[str] = None) -> FastAPI:
    app = FastAPI(
        title="Pump-Aegis v2.1 Signal Terminal & Auto-Bot API",
        version="2.1.0",
    )
    eng = engine or PumpAegisEngine()
    app.state.engine = eng
    app.state.replay_task = None
    configured_token = api_token if api_token is not None else os.environ.get("PUMP_AEGIS_API_TOKEN", "").strip()
    app.state.api_token = configured_token

    repo_root = Path(__file__).resolve().parents[2]
    web_html_path = repo_root / "web" / "index.html"

    async def require_control_auth(request: Request) -> None:
        """Guard mutating control endpoints against unauthorized callers and localhost cross-site CSRF."""
        origin = (request.headers.get("origin") or "").strip()
        host = (request.headers.get("host") or "").strip()
        if origin and host:
            parsed_netloc = urlparse(origin).netloc
            if parsed_netloc and parsed_netloc.lower() != host.lower():
                raise HTTPException(status_code=403, detail="cross-origin control request blocked")

        expected = app.state.api_token
        if not expected:
            return
        provided = (request.headers.get("x-aegis-token") or "").strip()
        if not provided:
            auth_hdr = (request.headers.get("authorization") or "").strip()
            if auth_hdr.lower().startswith("bearer "):
                provided = auth_hdr[7:].strip()
        if not provided or not hmac.compare_digest(provided, expected):
            raise HTTPException(status_code=401, detail="missing or invalid X-Aegis-Token / Bearer token")

    @app.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse:
        if web_html_path.exists():
            return HTMLResponse(web_html_path.read_text(encoding="utf-8"))
        return HTMLResponse("<h1>Pump-Aegis v2.1 API Online</h1>")

    @app.get("/api/status")
    async def get_status() -> JSONResponse:
        eng.reload_config_if_changed()
        return JSONResponse(eng.telemetry_snapshot())

    @app.get("/api/signals")
    async def get_signals(
        channel: Optional[str] = Query(default=None),
        structure: Optional[str] = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> JSONResponse:
        items = list(eng.signal_hub.signals_history)
        if channel:
            ch = channel.upper()
            items = [x for x in items if ch in x.get("target_channels", [])]
        if structure:
            st = structure.upper()
            items = [x for x in items if x.get("structure") == st]
        return JSONResponse({"signals": items[:limit]})

    @app.get("/api/gates")
    async def get_gate_blocks(limit: int = Query(default=50, ge=1, le=200)) -> JSONResponse:
        return JSONResponse(
            {
                "summary": eng.gate_telemetry.snapshot(),
                "recent_blocks": list(eng.signal_hub.gate_blocks_history)[:limit],
            }
        )

    @app.get("/api/positions")
    async def get_positions(limit: int = Query(default=50, ge=1, le=200)) -> JSONResponse:
        active = [p.to_dict() for p in eng.shadow_trader.active_positions.values()]
        closed = [p.to_dict() for p in reversed(eng.shadow_trader.closed_positions[-limit:])]
        return JSONResponse(
            {
                "summary": eng.shadow_trader.summary(),
                "active": active,
                "closed": closed,
            }
        )

    @app.get("/api/live")
    async def get_live() -> JSONResponse:
        trader = eng.trader
        runner = getattr(app.state, "runner", None)
        out: Dict[str, Any] = {"mode": eng.trading_mode, "summary": trader.summary()}
        if hasattr(trader, "order_log"):
            out["recent_orders"] = list(trader.order_log)[:50]
        if runner is not None and runner.stream is not None:
            out["stream"] = runner.stream.snapshot()
        if runner is not None:
            out["recent_risk_events"] = runner.store.recent_risk_events(30)
        return JSONResponse(out)

    @app.post("/api/kill-switch", dependencies=[Depends(require_control_auth)])
    async def kill_switch(on: bool = Query(default=True), reason: str = Query(default="api")) -> JSONResponse:
        risk = getattr(eng.trader, "risk", None)
        if risk is None:
            return JSONResponse({"error": "kill switch only available in dryrun/canary/live"}, status_code=400)
        risk.set_kill_switch(on, reason)
        return JSONResponse({"kill_switch": risk.kill_switch_active()})

    @app.post("/api/flatten", dependencies=[Depends(require_control_auth)])
    async def flatten() -> JSONResponse:
        if not hasattr(eng.trader, "flatten_all"):
            return JSONResponse({"error": "flatten only available in dryrun/canary/live"}, status_code=400)
        n = await eng.trader.flatten_all("API_FLATTEN")
        return JSONResponse({"flattened": n})

    @app.post("/api/reload-config", dependencies=[Depends(require_control_auth)])
    async def reload_config() -> JSONResponse:
        changed = eng.reload_config_if_changed()
        return JSONResponse(
            {
                "reloaded": changed,
                "schema_version": eng.cfg.schema_version,
                "bot_enabled_structures": list(eng.cfg.runtime.bot_enabled_structures),
                "human_enabled_structures": list(eng.cfg.runtime.human_enabled_structures),
            }
        )

    @app.post("/api/replay-demo", dependencies=[Depends(require_control_auth)])
    async def start_replay_demo(speed_ms: int = Query(default=2, ge=0, le=100)) -> JSONResponse:
        task = app.state.replay_task
        if task is not None and not task.done():
            return JSONResponse({"status": "already_running"})

        fixture_p = repo_root / "tests" / "fixtures" / "oos_sample_slice.parquet"
        if not fixture_p.exists():
            return JSONResponse({"status": "fixture_not_found"}, status_code=404)

        async def _runner() -> None:
            df = pl.read_parquet(fixture_p)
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
            step = 0
            for tid in tok_order:
                eng.circuit_breaker.record_heartbeat()
                part = parts[str(tid)]
                has_gen = bool(part["has_genesis_mint"][0])
                dev_w = str(part["dev_wallet"][0] or "")
                is_grad = bool(part["is_graduated"][0])
                rows = part.to_dicts()
                if has_gen and not any(int(r["trade_type"]) == 8 for r in rows):
                    r0 = rows[0]
                    await eng.process_event_async(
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
                    await eng.process_event_async(parquet_row_to_chain_event(r))
                    step += 1
                    if speed_ms > 0 and step % 25 == 0:
                        eng.circuit_breaker.record_heartbeat()
                        await eng.signal_hub.broadcast({"type": "STATUS", "data": eng.telemetry_snapshot()})
                        await asyncio.sleep(speed_ms / 1000.0)

                st = eng.active_pools.pop(str(tid), None)
                if st is not None:
                    if is_grad:
                        st.is_graduated = True
                    eng.shadow_trader.update_graduation_flag(str(tid), st.is_graduated)
                    closed = eng.shadow_trader.force_settle_dormant_pool(st)
                    if closed is not None:
                        await eng.signal_hub.broadcast({"type": "POSITION_UPDATE", "data": closed.to_dict()})

            await eng.signal_hub.broadcast({"type": "STATUS", "data": eng.telemetry_snapshot()})

        app.state.replay_task = asyncio.create_task(_runner())
        return JSONResponse({"status": "started", "dataset": fixture_p.name})

    @app.websocket("/ws/signals")
    async def ws_signals(ws: WebSocket) -> None:
        await ws.accept()
        eng.signal_hub.register_ws(ws)
        try:
            await ws.send_json(
                {
                    "type": "INIT",
                    "data": {
                        "status": eng.telemetry_snapshot(),
                        "signals": list(eng.signal_hub.signals_history)[:40],
                        "gates": list(eng.signal_hub.gate_blocks_history)[:40],
                        "positions": [
                            p.to_dict() for p in reversed(eng.shadow_trader.closed_positions[-30:])
                        ],
                    },
                }
            )
            while True:
                msg = await ws.receive_text()
                if msg == "ping":
                    await ws.send_json({"type": "PONG"})
        except WebSocketDisconnect:
            pass
        finally:
            eng.signal_hub.unregister_ws(ws)

    return app
