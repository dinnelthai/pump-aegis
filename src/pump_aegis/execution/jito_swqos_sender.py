"""Jito Bundle / SWQoS Order Executor with Canary Size Cap & Fallback RPC Failover."""

from __future__ import annotations

from dataclasses import make_dataclass
from typing import Any, Awaitable, Callable, Dict, Optional

import httpx

from pump_aegis.config import StrategyConfig
from pump_aegis.execution.pumpfun_tx_builder import compute_buy_bounds, compute_sell_bounds, encode_pumpfun_buy_ix_data, encode_pumpfun_sell_ix_data
from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker
from pump_aegis.models import ExitInstruction, PositionRecord

RpcTransportFn = Callable[[str, Dict[str, Any]], Awaitable[Dict[str, Any]]]
TxSubmissionReceipt = make_dataclass("TxSubmissionReceipt", (("accepted", bool), ("endpoint_used", str), ("route_kind", str), ("tx_or_bundle_id", str), ("priority_fee_lamports", int), ("ix_payload_hex", str), ("error", str, "")), slots=True)


class JitoSwqosExecutor:
    CANARY_MAX_ORDER_SOL: float = 0.20

    def __init__(self, cfg: StrategyConfig, circuit_breaker: StreamCircuitBreaker, mode: str = "canary", primary_rpc_url: str = "https://api.mainnet-beta.solana.com", fallback_rpc_url: str = "https://api.mainnet-beta.solana.com", jito_bundle_url: str = "", transport: Optional[RpcTransportFn] = None) -> None:
        self.cfg, self.cb, self.mode = cfg, circuit_breaker, mode.lower()
        self.primary_rpc_url, self.fallback_rpc_url, self.jito_bundle_url = primary_rpc_url, fallback_rpc_url, jito_bundle_url
        self._client: Optional[httpx.AsyncClient] = None
        self._transport = transport or self._default_http_transport
        self.submitted_receipts: list[Any] = []

    async def _default_http_transport(self, url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        if self._client is None: self._client = httpx.AsyncClient(timeout=2.5)
        resp = await self._client.post(url, json=payload)
        resp.raise_for_status()
        return resp.json()

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def _record(self, rec: Any) -> Any:
        self.submitted_receipts.append(rec)
        return rec

    async def submit_buy(self, pos: PositionRecord, signed_tx_base64: str = "", now_mono_ms: Optional[float] = None) -> Any:
        if not self.cb.can_open_new_positions(now_mono_ms):
            return self._record(TxSubmissionReceipt(False, "NONE", "CIRCUIT_BREAKER_HALTED", "", 0, "", "Stream lag > 1500ms: new entries suspended by circuit breaker"))
        if self.mode == "canary" and pos.order_sol > self.CANARY_MAX_ORDER_SOL:
            pos.order_sol = self.CANARY_MAX_ORDER_SOL
        b = compute_buy_bounds(pos.order_sol, pos.signal_price_sol_per_m, pos.max_buy_slippage_pct)
        ix_hex, prio = encode_pumpfun_buy_ix_data(b["token_amount_raw"], b["max_sol_cost_lamports"]).hex(), self.cfg.exit.priority_fee_escalation_lamports[0]
        if not signed_tx_base64:
            return self._record(TxSubmissionReceipt(True, self.jito_bundle_url or self.primary_rpc_url, "JITO_BUNDLE" if self.jito_bundle_url else "PRIMARY_SWQOS_RPC", f"DRYRUN_BUY_{pos.mint[:10]}_{pos.signal_slot}", prio, ix_hex))
        return await self._dispatch_raw_tx(signed_tx_base64, False, prio, ix_hex)

    async def submit_exit(self, pos: PositionRecord, inst: ExitInstruction, held_token_amount_raw: int, signed_tx_base64: str = "", now_mono_ms: Optional[float] = None) -> Any:
        use_fb = self.cb.should_use_fallback_rpc_for_exits(now_mono_ms)
        b = compute_sell_bounds(max(1, held_token_amount_raw), inst.sell_fraction, max(1e-9, inst.trigger_price_sol_per_m), inst.max_slippage_pct)
        ix_hex = encode_pumpfun_sell_ix_data(b["token_amount_raw"], b["min_sol_output_lamports"]).hex()
        if not signed_tx_base64:
            ep = self.fallback_rpc_url if use_fb else (self.jito_bundle_url or self.primary_rpc_url)
            rk = "FALLBACK_BACKUP_RPC" if use_fb else ("JITO_BUNDLE" if self.jito_bundle_url else "PRIMARY_SWQOS_RPC")
            return self._record(TxSubmissionReceipt(True, ep, rk, f"DRYRUN_SELL_{pos.mint[:10]}_A{inst.attempt}", inst.priority_fee_lamports, ix_hex))
        return await self._dispatch_raw_tx(signed_tx_base64, use_fb, inst.priority_fee_lamports, ix_hex)

    async def _dispatch_raw_tx(self, signed_tx_base64: str, use_fallback_rpc: bool, prio_fee: int, ix_hex: str) -> Any:
        if not use_fallback_rpc and self.jito_bundle_url:
            try:
                res = await self._transport(self.jito_bundle_url, {"jsonrpc": "2.0", "id": 1, "method": "sendBundle", "params": [[signed_tx_base64], {"encoding": "base64"}]})
                bid = str(res.get("result") or "")
                rec = self._record(TxSubmissionReceipt(bool(bid), self.jito_bundle_url, "JITO_BUNDLE", bid, prio_fee, ix_hex, "" if bid else str(res.get("error") or "empty_bundle_id")))
                if rec.accepted: return rec
            except Exception: use_fallback_rpc = True
        url, route = (self.fallback_rpc_url, "FALLBACK_BACKUP_RPC") if use_fallback_rpc else (self.primary_rpc_url, "PRIMARY_SWQOS_RPC")
        try:
            res = await self._transport(url, {"jsonrpc": "2.0", "id": 1, "method": "sendTransaction", "params": [signed_tx_base64, {"encoding": "base64", "skipPreflight": True, "maxRetries": 0}]})
            sig = str(res.get("result") or "")
            return self._record(TxSubmissionReceipt(bool(sig), url, route, sig, prio_fee, ix_hex, "" if sig else str(res.get("error") or "rpc_error")))
        except Exception as exc:
            return self._record(TxSubmissionReceipt(False, url, route, "", prio_fee, ix_hex, str(exc)))
