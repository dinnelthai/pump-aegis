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
        title="Pump-Aegis v2.2 Signal Terminal & Auto-Bot API",
        version="2.2.0",
    )
    eng = engine or PumpAegisEngine()
    app.state.engine = eng
    app.state.replay_task = None
    configured_token = api_token if api_token is not None else os.environ.get("PUMP_AEGIS_API_TOKEN", "").strip()
    app.state.api_token = configured_token

    repo_root = Path(__file__).resolve().parents[2]
    web_html_path = repo_root / "web" / "index.html"
    inspect_html_path = repo_root / "web" / "inspect.html"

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
        return HTMLResponse("<h1>Pump-Aegis v2.2 API Online</h1>")

    @app.get("/inspect", response_class=HTMLResponse)
    async def inspect_page() -> HTMLResponse:
        if inspect_html_path.exists():
            return HTMLResponse(inspect_html_path.read_text(encoding="utf-8"))
        return HTMLResponse("<h1>Pump-Aegis CA Inspector</h1>")

    @app.get("/api/inspect-recent")
    async def get_inspect_recent() -> JSONResponse:
        """Return recent live signals, gate blocks, and active pools for one-click CA inspection."""
        sigs = [
            {
                "mint": s.get("mint"),
                "symbol": s.get("token_symbol") or "",
                "tag": f"SIGNAL · {s.get('branch') or s.get('structure')}",
                "curve_pct": s.get("curve_pct", 0),
            }
            for s in list(eng.signal_hub.signals_history)[:8]
            if s.get("mint")
        ]
        blocks = [
            {
                "mint": b.get("mint"),
                "symbol": b.get("token_symbol") or "",
                "tag": f"BLOCK · {b.get('gate_code')}",
                "curve_pct": b.get("curve_pct", 0),
            }
            for b in list(eng.signal_hub.gate_blocks_history)[:8]
            if b.get("mint")
        ]
        hot_pools = sorted(
            (st for st in eng.active_pools.values() if st.valid_swap_count >= 5),
            key=lambda s: (s.curve_pct, s.valid_swap_count),
            reverse=True,
        )[:8]
        pools = [
            {
                "mint": st.mint,
                "symbol": st.token_symbol or "",
                "tag": "GRADUATED" if st.is_graduated else f"CURVE {st.curve_pct:.0f}%",
                "curve_pct": round(st.curve_pct, 1),
            }
            for st in hot_pools
        ]
        return JSONResponse({"signals": sigs, "blocks": blocks, "active_pools": pools})

    @app.get("/api/inspect/{mint}")
    async def inspect_ca_endpoint(mint: str) -> JSONResponse:
        from pump_aegis.inspector import inspect_token_ca

        runner = getattr(app.state, "runner", None)
        rpc = getattr(runner, "rpc", None) if runner is not None else None
        if rpc is None:
            # Standalone `serve` fallback: build read-only RPC client from live config if available
            if not hasattr(app.state, "_fallback_rpc"):
                try:
                    from pump_aegis.live_config import load_live_config
                    from pump_aegis.live_runner import build_rpc

                    lcfg = load_live_config()
                    app.state._fallback_rpc = build_rpc(lcfg) if lcfg.active_rpc_endpoints else None
                except Exception:  # noqa: BLE001
                    app.state._fallback_rpc = None
            rpc = app.state._fallback_rpc
        try:
            report = await inspect_token_ca(mint, eng, rpc=rpc)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return JSONResponse(report)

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

    def _enrich_position(p: Any) -> Dict[str, Any]:
        d = p.to_dict()
        st = eng.active_pools.get(p.mint)
        trader = eng.trader
        fallback_p = (
            getattr(trader, "_amm_prices", {}).get(p.mint)
            or getattr(trader, "_last_prices", {}).get(p.mint)
            or p.outer_peak_price
            or 0.0
        )
        if st is not None:
            d["live_curve_pct"] = round(st.curve_pct, 2)
            d["live_price_sol_per_m"] = st.last_price_sol_per_m
            d["outer_last_price_sol_per_m"] = st.outer_last_price_sol_per_m or fallback_p
            d["s01_first_sell_fired"] = st.s01_first_sell_fired
            if not d.get("token_symbol") and st.token_symbol:
                d["token_symbol"] = st.token_symbol
            if not d.get("token_name") and st.token_name:
                d["token_name"] = st.token_name
            ref_p = (
                (st.outer_last_price_sol_per_m or fallback_p)
                if (st.is_outer_pool or d.get("state") == "HOLDING_OUTER_MOONBAG")
                else st.last_price_sol_per_m
            )
        else:
            if d.get("state") == "HOLDING_OUTER_MOONBAG":
                d["live_curve_pct"] = 100.0
                d["outer_last_price_sol_per_m"] = fallback_p
            ref_p = fallback_p
        entry_p = p.fill_price_sol_per_m or p.signal_price_sol_per_m
        if ref_p > 0 and entry_p > 0:
            d["unrealized_pnl_pct"] = round(((ref_p / entry_p) - 1.0) * 100.0, 2)
        return d

    def _compute_attribution() -> list[Dict[str, Any]]:
        trader = eng.trader
        buckets: Dict[str, list[Any]] = {}
        for p in getattr(trader, "closed_positions", []):
            key = p.branch or p.structure or "UNKNOWN"
            buckets.setdefault(key, []).append(p)
        rows: list[Dict[str, Any]] = []
        for branch, items in buckets.items():
            n = len(items)
            wins = [p for p in items if p.realized_pnl_pct > 0]
            gross_win = sum(max(0.0, p.realized_net_sol) for p in items)
            gross_loss = sum(abs(min(0.0, p.realized_net_sol)) for p in items)
            pf = round(gross_win / gross_loss, 2) if gross_loss > 1e-12 else (99.0 if gross_win > 0 else 0.0)
            rows.append(
                {
                    "branch": branch,
                    "structure": items[0].structure,
                    "trades": n,
                    "win_rate_pct": round((len(wins) / n) * 100.0, 2) if n else 0.0,
                    "mean_ev_pct": round(sum(p.realized_pnl_pct for p in items) / n, 2) if n else 0.0,
                    "profit_factor": pf,
                    "total_net_sol": round(sum(p.realized_net_sol for p in items), 6),
                }
            )
        rows.sort(key=lambda r: (r["total_net_sol"], r["trades"]), reverse=True)
        return rows

    def _pending_positions() -> list[Dict[str, Any]]:
        trader = eng.trader
        out: list[Dict[str, Any]] = []
        for item in getattr(trader, "_pending_buys", {}).values():
            pos = item.pos if hasattr(item, "pos") else item
            out.append(_enrich_position(pos))
        return out

    def _build_equity_curve() -> list[float]:
        trader = eng.trader
        base = float(getattr(trader, "initial_balance_sol", None) or 0.0)
        eq = base
        pts = [round(base, 4)]
        for p in getattr(trader, "closed_positions", []):
            eq += float(p.realized_net_sol or 0.0)
            pts.append(round(eq, 4))
        if len(pts) == 1:
            pts.append(round(base, 4))
        return pts

    @app.get("/api/dashboard")
    async def get_dashboard() -> JSONResponse:
        """Combined single-roundtrip snapshot for the OMEGA web UI to eliminate 5x polling overhead."""
        eng.reload_config_if_changed()
        trader = eng.trader
        runner = getattr(app.state, "runner", None)
        live_out: Dict[str, Any] = {"mode": eng.trading_mode, "summary": trader.summary()}
        if hasattr(trader, "order_log"):
            live_out["recent_orders"] = list(trader.order_log)[:25]
        if runner is not None and runner.stream is not None:
            live_out["stream"] = runner.stream.snapshot()
        return JSONResponse(
            {
                "status": eng.telemetry_snapshot(),
                "live": live_out,
                "signals": list(eng.signal_hub.signals_history)[:30],
                "pending": _pending_positions(),
                "active": [_enrich_position(p) for p in trader.active_positions.values()],
                "closed": [p.to_dict() for p in reversed(trader.closed_positions[-50:])],
                "equity_curve": _build_equity_curve(),
                "branches": _compute_attribution(),
                "recent_blocks": list(eng.signal_hub.gate_blocks_history)[:8],
            }
        )

    @app.get("/api/positions")
    async def get_positions(limit: int = Query(default=50, ge=1, le=200)) -> JSONResponse:
        trader = eng.trader
        active = [_enrich_position(p) for p in trader.active_positions.values()]
        closed = [p.to_dict() for p in reversed(trader.closed_positions[-limit:])]
        return JSONResponse(
            {
                "mode": eng.trading_mode,
                "summary": trader.summary(),
                "pending": _pending_positions(),
                "active": active,
                "closed": closed,
                "equity_curve": _build_equity_curve(),
            }
        )

    @app.get("/api/attribution")
    async def get_attribution() -> JSONResponse:
        return JSONResponse(
            {
                "mode": eng.trading_mode,
                "branches": _compute_attribution(),
            }
        )

    @app.post("/api/positions/{mint}/close", dependencies=[Depends(require_control_auth)])
    async def close_single_position(mint: str) -> JSONResponse:
        trader = eng.trader
        if hasattr(trader, "close_position"):
            ok = await trader.close_position(mint, "API_SINGLE_CLOSE")
            if not ok:
                raise HTTPException(status_code=404, detail=f"active position not found for {mint}")
            return JSONResponse({"closed": True, "mint": mint, "mode": eng.trading_mode})
        # Shadow mode fallback
        st = eng.active_pools.get(mint)
        if mint not in eng.shadow_trader.active_positions:
            raise HTTPException(status_code=404, detail=f"active shadow position not found for {mint}")
        if st is None:
            raise HTTPException(status_code=409, detail=f"no live pool state available to settle {mint}")
        closed = eng.shadow_trader.force_settle_dormant_pool(st)
        if closed is not None:
            await eng.signal_hub.broadcast({"type": "POSITION_UPDATE", "data": closed.to_dict()})
        return JSONResponse({"closed": closed is not None, "mint": mint, "mode": "shadow"})

    @app.get("/api/diagnostics")
    async def get_diagnostics(scope: str = "session") -> JSONResponse:
        from pump_aegis.diagnostics import build_diagnostic_report

        runner = getattr(app.state, "runner", None)
        log_dir = (
            runner.audit.log_dir
            if (runner is not None and getattr(runner, "audit", None) is not None)
            else (repo_root / "runtime_data" / "logs")
        )
        stream_snap = runner.stream.snapshot() if (runner is not None and runner.stream is not None) else None
        since_ts = (
            int(runner.started_ts)
            if (scope != "all" and runner is not None and int(getattr(runner, "started_ts", 0)) > 0)
            else None
        )
        rep = build_diagnostic_report(
            log_dir=log_dir,
            live_status=eng.telemetry_snapshot(),
            live_stream=stream_snap,
            since_ts=since_ts,
        )
        return JSONResponse(rep)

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
        if getattr(app.state, "runner", None) is not None:
            return JSONResponse(
                {"error": "replay-demo is disabled while connected to live mainnet stream"},
                status_code=409,
            )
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
            trader = eng.trader
            await ws.send_json(
                {
                    "type": "INIT",
                    "data": {
                        "status": eng.telemetry_snapshot(),
                        "signals": list(eng.signal_hub.signals_history)[:40],
                        "gates": list(eng.signal_hub.gate_blocks_history)[:40],
                        "active_positions": [_enrich_position(p) for p in trader.active_positions.values()],
                        "pending_positions": _pending_positions(),
                        "positions": [
                            p.to_dict() for p in reversed(trader.closed_positions[-50:])
                        ],
                        "equity_curve": _build_equity_curve(),
                        "attribution": _compute_attribution(),
                    },
                }
            )
            while True:
                msg = await ws.receive_text()
                if msg == "ping":
                    await ws.send_json({"type": "PONG"})
        except (WebSocketDisconnect, asyncio.CancelledError):
            pass
        finally:
            eng.signal_hub.unregister_ws(ws)

    return app
