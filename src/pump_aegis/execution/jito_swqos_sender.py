"""Jito Bundle / SWQoS Order Executor with Canary Size Cap & Fallback RPC Failover."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, Optional

import httpx

from pump_aegis.config import StrategyConfig
from pump_aegis.execution.pumpfun_tx_builder import (
    compute_buy_bounds,
    compute_sell_bounds,
    encode_pumpfun_buy_ix_data,
    encode_pumpfun_sell_ix_data,
)
from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker
from pump_aegis.models import ExitInstruction, PositionRecord

RpcTransportFn = Callable[[str, Dict[str, Any]], Awaitable[Dict[str, Any]]]


@dataclass(slots=True)
class TxSubmissionReceipt:
    accepted: bool
    endpoint_used: str
    route_kind: str  # "JITO_BUNDLE" | "PRIMARY_SWQOS_RPC" | "FALLBACK_BACKUP_RPC"
    tx_or_bundle_id: str
    priority_fee_lamports: int
    ix_payload_hex: str
    error: str = ""


class JitoSwqosExecutor:
    """Phase 3/4 Live & Canary Executor with automatic fallback RPC failover during stream stalls."""

    CANARY_MAX_ORDER_SOL: float = 0.20

    def __init__(
        self,
        cfg: StrategyConfig,
        circuit_breaker: StreamCircuitBreaker,
        mode: str = "canary",
        primary_rpc_url: str = "https://api.mainnet-beta.solana.com",
        fallback_rpc_url: str = "https://api.mainnet-beta.solana.com",
        jito_bundle_url: str = "",
        transport: Optional[RpcTransportFn] = None,
    ) -> None:
        self.cfg = cfg
        self.cb = circuit_breaker
        self.mode = mode.lower()
        self.primary_rpc_url = primary_rpc_url
        self.fallback_rpc_url = fallback_rpc_url
        self.jito_bundle_url = jito_bundle_url
        self._transport = transport or self._default_http_transport
        self.submitted_receipts: list[TxSubmissionReceipt] = []

    async def _default_http_transport(self, url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        async with httpx.AsyncClient(timeout=2.5) as client:
            resp = await client.post(url, json=payload)
            resp.raise_for_status()
            return resp.json()

    async def submit_buy(
        self,
        pos: PositionRecord,
        signed_tx_base64: str = "",
        now_mono_ms: Optional[float] = None,
    ) -> TxSubmissionReceipt:
        """Submit high-priority buy order; blocked immediately if CircuitBreaker is tripped or Canary cap exceeded."""
        if not self.cb.can_open_new_positions(now_mono_ms):
            rec = TxSubmissionReceipt(
                accepted=False,
                endpoint_used="NONE",
                route_kind="CIRCUIT_BREAKER_HALTED",
                tx_or_bundle_id="",
                priority_fee_lamports=0,
                ix_payload_hex="",
                error="Stream lag > 1500ms: new entries suspended by circuit breaker",
            )
            self.submitted_receipts.append(rec)
            return rec

        eff_sol = pos.order_sol
        if self.mode == "canary" and eff_sol > self.CANARY_MAX_ORDER_SOL:
            eff_sol = self.CANARY_MAX_ORDER_SOL
            pos.order_sol = eff_sol

        bounds = compute_buy_bounds(eff_sol, pos.signal_price_sol_per_m, pos.max_buy_slippage_pct)
        ix_bytes = encode_pumpfun_buy_ix_data(bounds["token_amount_raw"], bounds["max_sol_cost_lamports"])
        prio_fee = self.cfg.exit.priority_fee_escalation_lamports[0]

        if not signed_tx_base64:
            rec = TxSubmissionReceipt(
                accepted=True,
                endpoint_used=self.jito_bundle_url or self.primary_rpc_url,
                route_kind="JITO_BUNDLE" if self.jito_bundle_url else "PRIMARY_SWQOS_RPC",
                tx_or_bundle_id=f"DRYRUN_BUY_{pos.mint[:10]}_{pos.signal_slot}",
                priority_fee_lamports=prio_fee,
                ix_payload_hex=ix_bytes.hex(),
            )
            self.submitted_receipts.append(rec)
            return rec

        return await self._dispatch_raw_tx(
            signed_tx_base64=signed_tx_base64,
            use_fallback_rpc=False,
            prio_fee=prio_fee,
            ix_hex=ix_bytes.hex(),
        )

    async def submit_exit(
        self,
        pos: PositionRecord,
        inst: ExitInstruction,
        held_token_amount_raw: int,
        signed_tx_base64: str = "",
        now_mono_ms: Optional[float] = None,
    ) -> TxSubmissionReceipt:
        """Submit exit order; automatically fails over to `fallback_rpc_url` when primary stream lags > 1500ms!"""
        use_fallback = self.cb.should_use_fallback_rpc_for_exits(now_mono_ms)
        bounds = compute_sell_bounds(
            held_token_amount_raw=max(1, held_token_amount_raw),
            sell_fraction=inst.sell_fraction,
            trigger_price_sol_per_m=max(1e-9, inst.trigger_price_sol_per_m),
            max_slippage_pct=inst.max_slippage_pct,
        )
        ix_bytes = encode_pumpfun_sell_ix_data(bounds["token_amount_raw"], bounds["min_sol_output_lamports"])

        if not signed_tx_base64:
            endpoint = self.fallback_rpc_url if use_fallback else (self.jito_bundle_url or self.primary_rpc_url)
            route = (
                "FALLBACK_BACKUP_RPC"
                if use_fallback
                else ("JITO_BUNDLE" if self.jito_bundle_url else "PRIMARY_SWQOS_RPC")
            )
            rec = TxSubmissionReceipt(
                accepted=True,
                endpoint_used=endpoint,
                route_kind=route,
                tx_or_bundle_id=f"DRYRUN_SELL_{pos.mint[:10]}_A{inst.attempt}",
                priority_fee_lamports=inst.priority_fee_lamports,
                ix_payload_hex=ix_bytes.hex(),
            )
            self.submitted_receipts.append(rec)
            return rec

        return await self._dispatch_raw_tx(
            signed_tx_base64=signed_tx_base64,
            use_fallback_rpc=use_fallback,
            prio_fee=inst.priority_fee_lamports,
            ix_hex=ix_bytes.hex(),
        )

    async def _dispatch_raw_tx(
        self,
        signed_tx_base64: str,
        use_fallback_rpc: bool,
        prio_fee: int,
        ix_hex: str,
    ) -> TxSubmissionReceipt:
        if not use_fallback_rpc and self.jito_bundle_url:
            payload = {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "sendBundle",
                "params": [[signed_tx_base64], {"encoding": "base64"}],
            }
            try:
                res = await self._transport(self.jito_bundle_url, payload)
                bid = str(res.get("result") or "")
                rec = TxSubmissionReceipt(
                    accepted=bool(bid),
                    endpoint_used=self.jito_bundle_url,
                    route_kind="JITO_BUNDLE",
                    tx_or_bundle_id=bid,
                    priority_fee_lamports=prio_fee,
                    ix_payload_hex=ix_hex,
                    error="" if bid else str(res.get("error") or "empty_bundle_id"),
                )
                self.submitted_receipts.append(rec)
                if rec.accepted:
                    return rec
            except Exception:
                use_fallback_rpc = True

        target_url = self.fallback_rpc_url if use_fallback_rpc else self.primary_rpc_url
        route = "FALLBACK_BACKUP_RPC" if use_fallback_rpc else "PRIMARY_SWQOS_RPC"
        rpc_payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "sendTransaction",
            "params": [
                signed_tx_base64,
                {"encoding": "base64", "skipPreflight": True, "maxRetries": 0},
            ],
        }
        try:
            res = await self._transport(target_url, rpc_payload)
            sig = str(res.get("result") or "")
            rec = TxSubmissionReceipt(
                accepted=bool(sig),
                endpoint_used=target_url,
                route_kind=route,
                tx_or_bundle_id=sig,
                priority_fee_lamports=prio_fee,
                ix_payload_hex=ix_hex,
                error="" if sig else str(res.get("error") or "rpc_error"),
            )
        except Exception as exc:
            rec = TxSubmissionReceipt(
                accepted=False,
                endpoint_used=target_url,
                route_kind=route,
                tx_or_bundle_id="",
                priority_fee_lamports=prio_fee,
                ix_payload_hex=ix_hex,
                error=str(exc),
            )
        self.submitted_receipts.append(rec)
        return rec
