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
    app = FastAPI(title="Pump-Aegis v2.2 Signal Terminal & Auto-Bot API", version="2.2.0")
    eng = engine or PumpAegisEngine()
    app.state.engine, app.state.replay_task = eng, None
    app.state.api_token = api_token if api_token is not None else os.environ.get("PUMP_AEGIS_API_TOKEN", "").strip()
    repo_root = Path(__file__).resolve().parents[2]
    web_html, inspect_html = repo_root / "web" / "index.html", repo_root / "web" / "inspect.html"

    async def require_control_auth(request: Request) -> None:
        if (request.headers.get("sec-fetch-site") or "").strip().lower() == "cross-site":
            raise HTTPException(status_code=403, detail="cross-site control request blocked")
        origin, host = (request.headers.get("origin") or "").strip(), (request.headers.get("host") or "").strip()
        if origin and host and (netloc := urlparse(origin).netloc) and netloc.lower() != host.lower():
            raise HTTPException(status_code=403, detail="cross-origin control request blocked")
        if not (expected := app.state.api_token):
            return
        provided = (request.headers.get("x-aegis-token") or "").strip()
        if not provided and (ah := (request.headers.get("authorization") or "").strip()).lower().startswith("bearer "):
            provided = ah[7:].strip()
        if not provided or not hmac.compare_digest(provided, expected):
            raise HTTPException(status_code=401, detail="missing or invalid X-Aegis-Token / Bearer token")

    @app.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse: return HTMLResponse(web_html.read_text(encoding="utf-8") if web_html.exists() else "<h1>Pump-Aegis v2.2 API Online</h1>")

    @app.get("/inspect", response_class=HTMLResponse)
    async def inspect_page() -> HTMLResponse: return HTMLResponse(inspect_html.read_text(encoding="utf-8") if inspect_html.exists() else "<h1>Pump-Aegis CA Inspector</h1>")

    @app.get("/api/inspect-recent")
    async def get_inspect_recent() -> JSONResponse:
        sigs = [{"mint": s["mint"], "symbol": s.get("token_symbol") or "", "tag": f"SIGNAL · {s.get('branch') or s.get('structure')}", "curve_pct": s.get("curve_pct", 0)} for s in list(eng.signal_hub.signals_history)[:8] if s.get("mint")]
        blocks = [{"mint": b["mint"], "symbol": b.get("token_symbol") or "", "tag": f"BLOCK · {b.get('gate') or b.get('gate_code')}", "curve_pct": b.get("curve_pct", 0)} for b in list(eng.signal_hub.gate_blocks_history)[:8] if b.get("mint")]
        hot = sorted((st for st in eng.active_pools.values() if st.valid_swap_count >= 5), key=lambda s: (s.curve_pct, s.valid_swap_count), reverse=True)[:8]
        return JSONResponse({"signals": sigs, "blocks": blocks, "active_pools": [{"mint": st.mint, "symbol": st.token_symbol or "", "tag": "GRADUATED" if st.is_graduated else f"CURVE {st.curve_pct:.0f}%", "curve_pct": round(st.curve_pct, 1)} for st in hot]})

    @app.get("/api/inspect/{mint}")
    async def inspect_ca_endpoint(mint: str) -> JSONResponse:
        from pump_aegis.inspector import inspect_token_ca
        runner = getattr(app.state, "runner", None)
        rpc = getattr(runner, "rpc", None) if runner is not None else None
        if rpc is None:
            if not hasattr(app.state, "_fallback_rpc"):
                try:
                    from pump_aegis.live_config import load_live_config
                    from pump_aegis.live_runner import build_rpc
                    lcfg = load_live_config()
                    app.state._fallback_rpc = build_rpc(lcfg) if lcfg.active_rpc_endpoints else None
                except Exception: app.state._fallback_rpc = None
            rpc = app.state._fallback_rpc
        try: return JSONResponse(await inspect_token_ca(mint, eng, rpc=rpc))
        except ValueError as exc: raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/status")
    async def get_status() -> JSONResponse:
        eng.reload_config_if_changed()
        return JSONResponse(eng.telemetry_snapshot())

    @app.get("/api/signals")
    async def get_signals(channel: Optional[str] = Query(default=None), structure: Optional[str] = Query(default=None), limit: int = Query(default=50, ge=1, le=200)) -> JSONResponse:
        items = list(eng.signal_hub.signals_history)
        if channel: items = [x for x in items if channel.upper() in x.get("target_channels", [])]
        if structure: items = [x for x in items if x.get("structure") == structure.upper()]
        return JSONResponse({"signals": items[:limit]})

    @app.get("/api/gates")
    async def get_gate_blocks(limit: int = Query(default=50, ge=1, le=200)) -> JSONResponse:
        return JSONResponse({"summary": eng.gate_telemetry.snapshot(), "recent_blocks": list(eng.signal_hub.gate_blocks_history)[:limit]})

    def _enrich_position(p: Any) -> Dict[str, Any]:
        d, st, trader = p.to_dict(), eng.active_pools.get(p.mint), eng.trader
        fb_p = getattr(trader, "_amm_prices", {}).get(p.mint) or getattr(trader, "_last_prices", {}).get(p.mint) or p.outer_peak_price or 0.0
        if st is not None:
            d.update({"live_curve_pct": round(st.curve_pct, 2), "live_price_sol_per_m": st.last_price_sol_per_m, "outer_last_price_sol_per_m": st.outer_last_price_sol_per_m or fb_p, "s01_first_sell_fired": st.s01_first_sell_fired, "token_symbol": d.get("token_symbol") or st.token_symbol, "token_name": d.get("token_name") or st.token_name})
            ref_p = (st.outer_last_price_sol_per_m or fb_p) if (st.is_outer_pool or d.get("state") == "HOLDING_OUTER_MOONBAG") else st.last_price_sol_per_m
        else:
            if d.get("state") == "HOLDING_OUTER_MOONBAG": d["live_curve_pct"], d["outer_last_price_sol_per_m"] = 100.0, fb_p
            ref_p = fb_p
        if ref_p > 0 and (ep := (p.fill_price_sol_per_m or p.signal_price_sol_per_m)) > 0:
            d["unrealized_pnl_pct"] = round(((ref_p / ep) - 1.0) * 100.0, 2)
        return d

    def _compute_attribution() -> list[Dict[str, Any]]:
        buckets: Dict[str, list[Any]] = {}
        for p in getattr(eng.trader, "closed_positions", []):
            buckets.setdefault(p.branch or p.structure or "UNKNOWN", []).append(p)
        rows = []
        for branch, items in buckets.items():
            n, gw, gl = len(items), sum(max(0.0, p.realized_net_sol) for p in items), sum(abs(min(0.0, p.realized_net_sol)) for p in items)
            rows.append({"branch": branch, "structure": items[0].structure, "trades": n, "win_rate_pct": round((sum(1 for p in items if p.realized_pnl_pct > 0) / n) * 100.0, 2) if n else 0.0, "mean_ev_pct": round(sum(p.realized_pnl_pct for p in items) / n, 2) if n else 0.0, "profit_factor": round(gw / gl, 2) if gl > 1e-12 else (99.0 if gw > 0 else 0.0), "total_net_sol": round(sum(p.realized_net_sol for p in items), 6)})
        return sorted(rows, key=lambda r: (r["total_net_sol"], r["trades"]), reverse=True)

    def _pending_positions() -> list[Dict[str, Any]]:
        return [_enrich_position(it.pos if hasattr(it, "pos") else it) for it in getattr(eng.trader, "_pending_buys", {}).values()]

    def _build_equity_curve() -> list[float]:
        eq = base = float(getattr(eng.trader, "initial_balance_sol", None) or 0.0)
        pts = [round(base, 4)] + [round(eq := eq + float(p.realized_net_sol or 0.0), 4) for p in getattr(eng.trader, "closed_positions", [])]
        return pts if len(pts) > 1 else [round(base, 4), round(base, 4)]

    async def _broadcast_newly_closed(trader: Any, prev_n: int) -> None:
        if getattr(trader, "position_listener", None) is None:
            for p in getattr(trader, "closed_positions", [])[prev_n:]:
                await eng.signal_hub.broadcast(eng.signal_hub.record_position_sync(p))

    def _live_info(order_lim: int = 25, with_risk: bool = False) -> Dict[str, Any]:
        trader, runner = eng.trader, getattr(app.state, "runner", None)
        out: Dict[str, Any] = {"mode": eng.trading_mode, "summary": trader.summary()}
        if hasattr(trader, "order_log"): out["recent_orders"] = list(trader.order_log)[:order_lim]
        if runner is not None and runner.stream is not None: out["stream"] = runner.stream.snapshot()
        if with_risk and runner is not None: out["recent_risk_events"] = runner.store.recent_risk_events(30)
        return out

    @app.get("/api/dashboard")
    async def get_dashboard() -> JSONResponse:
        eng.reload_config_if_changed()
        trader = eng.trader
        return JSONResponse({"status": eng.telemetry_snapshot(), "live": _live_info(25), "signals": list(eng.signal_hub.signals_history)[:30], "pending": _pending_positions(), "active": [_enrich_position(p) for p in trader.active_positions.values()], "closed": [p.to_dict() for p in reversed(trader.closed_positions[-50:])], "equity_curve": _build_equity_curve(), "branches": _compute_attribution(), "recent_blocks": list(eng.signal_hub.gate_blocks_history)[:8]})

    @app.get("/api/positions")
    async def get_positions(limit: int = Query(default=50, ge=1, le=200)) -> JSONResponse:
        trader = eng.trader
        return JSONResponse({"mode": eng.trading_mode, "summary": trader.summary(), "pending": _pending_positions(), "active": [_enrich_position(p) for p in trader.active_positions.values()], "closed": [p.to_dict() for p in reversed(trader.closed_positions[-limit:])], "equity_curve": _build_equity_curve()})

    @app.get("/api/attribution")
    async def get_attribution() -> JSONResponse: return JSONResponse({"mode": eng.trading_mode, "branches": _compute_attribution()})

    @app.post("/api/positions/{mint}/close", dependencies=[Depends(require_control_auth)])
    async def close_single_position(mint: str) -> JSONResponse:
        trader = eng.trader
        if hasattr(trader, "close_position"):
            prev_n = len(getattr(trader, "closed_positions", ()))
            if not await trader.close_position(mint, "API_SINGLE_CLOSE"):
                raise HTTPException(status_code=404, detail=f"active position not found for {mint}")
            await _broadcast_newly_closed(trader, prev_n)
            return JSONResponse({"closed": True, "mint": mint, "mode": eng.trading_mode})
        if mint not in eng.shadow_trader.active_positions: raise HTTPException(status_code=404, detail=f"active shadow position not found for {mint}")
        if (st := eng.active_pools.get(mint)) is None: raise HTTPException(status_code=409, detail=f"no live pool state available to settle {mint}")
        if (closed := eng.shadow_trader.force_settle_dormant_pool(st)) is not None:
            await eng.signal_hub.broadcast(eng.signal_hub.record_position_sync(closed))
        return JSONResponse({"closed": closed is not None, "mint": mint, "mode": "shadow"})

    @app.get("/api/diagnostics")
    async def get_diagnostics(scope: str = "session") -> JSONResponse:
        from pump_aegis.diagnostics import build_diagnostic_report
        runner = getattr(app.state, "runner", None)
        log_dir = runner.audit.log_dir if (runner is not None and getattr(runner, "audit", None) is not None) else (repo_root / "runtime_data" / "logs")
        since_ts = int(runner.started_ts) if (scope != "all" and runner is not None and int(getattr(runner, "started_ts", 0)) > 0) else None
        return JSONResponse(build_diagnostic_report(log_dir=log_dir, live_status=eng.telemetry_snapshot(), live_stream=(runner.stream.snapshot() if (runner is not None and runner.stream is not None) else None), since_ts=since_ts))

    @app.get("/api/live")
    async def get_live() -> JSONResponse: return JSONResponse(_live_info(50, with_risk=True))

    @app.post("/api/kill-switch", dependencies=[Depends(require_control_auth)])
    async def kill_switch(on: bool = Query(default=True), reason: str = Query(default="api")) -> JSONResponse:
        if (risk := getattr(eng.trader, "risk", None)) is None:
            return JSONResponse({"error": "kill switch only available in dryrun/canary/live"}, status_code=400)
        risk.set_kill_switch(on, reason)
        return JSONResponse({"kill_switch": risk.kill_switch_active()})

    @app.post("/api/flatten", dependencies=[Depends(require_control_auth)])
    async def flatten() -> JSONResponse:
        trader = eng.trader
        if not hasattr(trader, "flatten_all"):
            return JSONResponse({"error": "flatten only available in dryrun/canary/live"}, status_code=400)
        prev_n = len(getattr(trader, "closed_positions", ()))
        n = await trader.flatten_all("API_FLATTEN")
        await _broadcast_newly_closed(trader, prev_n)
        return JSONResponse({"flattened": n})

    @app.post("/api/reload-config", dependencies=[Depends(require_control_auth)])
    async def reload_config() -> JSONResponse:
        return JSONResponse({"reloaded": eng.reload_config_if_changed(), "schema_version": eng.cfg.schema_version, "bot_enabled_structures": list(eng.cfg.runtime.bot_enabled_structures), "human_enabled_structures": list(eng.cfg.runtime.human_enabled_structures)})

    @app.post("/api/replay-demo", dependencies=[Depends(require_control_auth)])
    async def start_replay_demo(speed_ms: int = Query(default=2, ge=0, le=100)) -> JSONResponse:
        if getattr(app.state, "runner", None) is not None: return JSONResponse({"error": "replay-demo is disabled while connected to live mainnet stream"}, status_code=409)
        if app.state.replay_task is not None and not app.state.replay_task.done(): return JSONResponse({"status": "already_running"})
        if not (fixture_p := repo_root / "tests" / "fixtures" / "oos_sample_slice.parquet").exists(): return JSONResponse({"status": "fixture_not_found"}, status_code=404)

        async def _runner() -> None:
            df = pl.read_parquet(fixture_p)
            tok_order = df.group_by("token_id").agg(pl.col("start_time").min().alias("t0")).sort(["t0", "token_id"])["token_id"].to_list()
            parts, step = {str(p["token_id"][0]): p.sort("tx_idx") for p in df.partition_by("token_id", maintain_order=True)}, 0
            for tid in tok_order:
                eng.circuit_breaker.record_heartbeat()
                part = parts[str(tid)]
                rows, is_grad = part.to_dicts(), bool(part["is_graduated"][0])
                if bool(part["has_genesis_mint"][0]) and not any(int(r["trade_type"]) == 8 for r in rows):
                    r0, dw = rows[0], str(part["dev_wallet"][0] or "")
                    await eng.process_event_async(ChainEvent(mint=str(tid), kind=EventKind.MINT, slot=int(r0["block_id"]), block_time=int(r0["start_time"]), token_amount_ui=1e9, ori_sender=dw, trader_wallet=dw))
                for r in rows:
                    await eng.process_event_async(parquet_row_to_chain_event(r))
                    step += 1
                    if speed_ms > 0 and step % 25 == 0:
                        eng.circuit_breaker.record_heartbeat()
                        await eng.signal_hub.broadcast({"type": "STATUS", "data": eng.telemetry_snapshot()})
                        await asyncio.sleep(speed_ms / 1000.0)
                if (st := eng.active_pools.pop(str(tid), None)) is not None:
                    st.is_graduated = st.is_graduated or is_grad
                    eng.shadow_trader.update_graduation_flag(str(tid), st.is_graduated)
                    if (closed := eng.shadow_trader.force_settle_dormant_pool(st)) is not None:
                        await eng.signal_hub.broadcast({"type": "POSITION_UPDATE", "data": closed.to_dict()})
            await eng.signal_hub.broadcast({"type": "STATUS", "data": eng.telemetry_snapshot()})

        app.state.replay_task = asyncio.create_task(_runner())
        return JSONResponse({"status": "started", "dataset": fixture_p.name})

    @app.websocket("/ws/signals")
    async def ws_signals(ws: WebSocket) -> None:
        await ws.accept()
        eng.signal_hub.register_ws(ws)
        try:
            trader = eng.trader
            await ws.send_json({"type": "INIT", "data": {"status": eng.telemetry_snapshot(), "signals": list(eng.signal_hub.signals_history)[:40], "gates": list(eng.signal_hub.gate_blocks_history)[:40], "active_positions": [_enrich_position(p) for p in trader.active_positions.values()], "pending_positions": _pending_positions(), "positions": [p.to_dict() for p in reversed(trader.closed_positions[-50:])], "equity_curve": _build_equity_curve(), "attribution": _compute_attribution()}})
            while True:
                if await ws.receive_text() == "ping":
                    await ws.send_json({"type": "PONG"})
        except (WebSocketDisconnect, asyncio.CancelledError): pass
        finally: eng.signal_hub.unregister_ws(ws)

    return app
