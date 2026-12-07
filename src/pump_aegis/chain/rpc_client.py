"""Multi-endpoint Solana JSON-RPC client with failover, latency ranking and a background blockhash cache.

Works with any standard RPC provider (Helius, Triton, QuickNode, Alchemy, Chainstack, public mainnet...).
"""

from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass, field
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Tuple

import httpx

RpcTransport = Callable[[str, Dict[str, Any]], Awaitable[Dict[str, Any]]]

# Transient / node-local JSON-RPC error codes & substrings that MUST fail over to the next endpoint.
_FAILOVER_RPC_CODES = frozenset({-32005, -32429, -32603, -32004, -32001, -32007, -32008, -32009, -32015, -32016, 429, 502, 503, 504})
_FAILOVER_MSG_HINTS = (
    "rate limit",
    "too many requests",
    "node is behind",
    "node is unhealthy",
    "unhealthy",
    "timed out",
    "timeout",
    "internal error",
    "service unavailable",
    "temporarily unavailable",
    "try again",
    "blockhash not found",
    "slot was skipped",
    "method not found",
    "not supported",
    "disabled on this",
    "403",
    "429",
)


def _is_failover_rpc_error(method: str, err: Any) -> bool:
    """Return True when a JSON-RPC error reflects node health, quota, or replica lag rather than invalid tx/account logic."""
    code: Optional[int] = None
    msg: str
    if isinstance(err, dict):
        raw_code = err.get("code")
        if isinstance(raw_code, int):
            code = raw_code
        msg = str(err.get("message") or err)
    else:
        msg = str(err)
    low = msg.lower()
    # Missing token account on getTokenAccountBalance is a normal deterministic state ("could not find account").
    if method == "getTokenAccountBalance" and ("could not find account" in low or "invalid param" in low):
        return False
    if code in _FAILOVER_RPC_CODES:
        return True
    return any(h in low for h in _FAILOVER_MSG_HINTS)


class RpcError(RuntimeError):
    pass


@dataclass
class RpcEndpoint:
    name: str
    url: str
    read: bool = True
    send: bool = True
    headers: Dict[str, str] = field(default_factory=dict)
    # runtime stats
    ewma_latency_ms: float = 250.0
    consecutive_failures: int = 0
    disabled_until: float = 0.0

    def healthy(self, now: float) -> bool:
        return now >= self.disabled_until


@dataclass(slots=True)
class AccountData:
    pubkey: str
    owner: str
    lamports: int
    data: bytes


class MultiRpcClient:
    def __init__(
        self,
        endpoints: Sequence[RpcEndpoint],
        timeout_sec: float = 3.0,
        transport: Optional[RpcTransport] = None,
    ) -> None:
        if not endpoints:
            raise ValueError("MultiRpcClient requires at least one endpoint")
        self.endpoints: List[RpcEndpoint] = list(endpoints)
        self.timeout_sec = timeout_sec
        self._client: Optional[httpx.AsyncClient] = None
        self._transport = transport
        self._req_id = 0

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _post(self, ep: RpcEndpoint, payload: Dict[str, Any]) -> Dict[str, Any]:
        if self._transport is not None:
            return await self._transport(ep.url, payload)
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self.timeout_sec, limits=httpx.Limits(max_keepalive_connections=32))
        resp = await self._client.post(ep.url, json=payload, headers=ep.headers or None)
        resp.raise_for_status()
        return resp.json()

    def _ranked(self, role: str) -> List[RpcEndpoint]:
        now = time.monotonic()
        eps = [e for e in self.endpoints if getattr(e, role)]
        healthy = [e for e in eps if e.healthy(now)]
        pool = healthy or eps
        return sorted(pool, key=lambda e: (e.consecutive_failures, e.ewma_latency_ms))

    def _record_failure(self, ep: RpcEndpoint) -> None:
        ep.consecutive_failures += 1
        if ep.consecutive_failures >= 2:
            ep.disabled_until = time.monotonic() + min(30.0, 2.0 * ep.consecutive_failures)

    async def call(self, method: str, params: List[Any], role: str = "read") -> Any:
        last_err: str = "no endpoints"
        for ep in self._ranked(role):
            self._req_id += 1
            payload = {"jsonrpc": "2.0", "id": self._req_id, "method": method, "params": params}
            t0 = time.monotonic()
            try:
                res = await self._post(ep, payload)
            except Exception as exc:  # noqa: BLE001
                self._record_failure(ep)
                last_err = f"{ep.name}: {type(exc).__name__}"
                continue

            if "error" in res and res["error"]:
                err = res["error"]
                err_msg = err.get("message", err) if isinstance(err, dict) else err
                if _is_failover_rpc_error(method, err):
                    self._record_failure(ep)
                    last_err = f"{ep.name}: {err_msg}"
                    continue
                # Deterministic application error (bad params / invalid account): do not reset failure count or latency,
                # and do not retry across all replicas needlessly.
                raise RpcError(f"{ep.name}: {err_msg}")

            dt = (time.monotonic() - t0) * 1000.0
            ep.ewma_latency_ms = 0.8 * ep.ewma_latency_ms + 0.2 * dt
            ep.consecutive_failures = 0
            return res.get("result")
        raise RpcError(f"all endpoints failed for {method}: {last_err}")

    # ------------------------------------------------------------------ typed helpers
    async def get_latest_blockhash(self, commitment: str = "confirmed") -> Tuple[str, int]:
        res = await self.call("getLatestBlockhash", [{"commitment": commitment}])
        val = res["value"]
        return str(val["blockhash"]), int(val["lastValidBlockHeight"])

    async def get_block_height(self, commitment: str = "confirmed") -> int:
        return int(await self.call("getBlockHeight", [{"commitment": commitment}]))

    async def get_slot(self, commitment: str = "processed") -> int:
        return int(await self.call("getSlot", [{"commitment": commitment}]))

    async def get_balance_lamports(self, pubkey: str, commitment: str = "confirmed") -> int:
        res = await self.call("getBalance", [pubkey, {"commitment": commitment}])
        return int(res["value"])

    async def get_multiple_accounts(self, pubkeys: Sequence[str], commitment: str = "confirmed") -> List[Optional[AccountData]]:
        res = await self.call("getMultipleAccounts", [list(pubkeys), {"encoding": "base64", "commitment": commitment}])
        out: List[Optional[AccountData]] = []
        for key, acc in zip(pubkeys, res["value"]):
            if acc is None:
                out.append(None)
                continue
            raw = acc["data"][0] if isinstance(acc["data"], list) else acc["data"]
            out.append(AccountData(pubkey=key, owner=str(acc["owner"]), lamports=int(acc["lamports"]), data=base64.b64decode(raw)))
        return out

    async def get_account(self, pubkey: str, commitment: str = "confirmed") -> Optional[AccountData]:
        return (await self.get_multiple_accounts([pubkey], commitment))[0]

    async def get_token_account_balance_raw(self, ata: str, commitment: str = "confirmed") -> Optional[int]:
        try:
            res = await self.call("getTokenAccountBalance", [ata, {"commitment": commitment}])
        except RpcError as exc:
            if "could not find account" in str(exc).lower() or "invalid param" in str(exc).lower():
                return None
            raise
        return int(res["value"]["amount"])

    async def get_token_accounts_by_owner(
        self,
        owner: str,
        program_id: str,
        commitment: str = "confirmed",
    ) -> List[Tuple[str, int]]:
        """Return list of `(mint, raw_amount)` for non-zero token accounts owned by `owner` under `program_id`."""
        res = await self.call(
            "getTokenAccountsByOwner",
            [owner, {"programId": program_id}, {"encoding": "jsonParsed", "commitment": commitment}],
        )
        out: List[Tuple[str, int]] = []
        for item in (res or {}).get("value") or []:
            try:
                info = (((item.get("account") or {}).get("data") or {}).get("parsed") or {}).get("info") or {}
                mint = str(info.get("mint") or "")
                amt = int(((info.get("tokenAmount") or {}).get("amount")) or 0)
                if mint and amt > 0:
                    out.append((mint, amt))
            except Exception:  # noqa: BLE001
                continue
        return out

    async def get_token_largest_accounts(
        self,
        mint: str,
        commitment: str = "confirmed",
    ) -> List[Tuple[str, int]]:
        """Return up to 20 largest token accounts `(ata_pubkey, raw_amount)` for `mint` (free standard RPC)."""
        res = await self.call("getTokenLargestAccounts", [mint, {"commitment": commitment}])
        out: List[Tuple[str, int]] = []
        for item in (res or {}).get("value") or []:
            try:
                addr = str(item.get("address") or "")
                amt = int(item.get("amount") or 0)
                if addr and amt > 0:
                    out.append((addr, amt))
            except Exception:  # noqa: BLE001
                continue
        return out

    async def get_signature_statuses(self, sigs: Sequence[str]) -> List[Optional[Dict[str, Any]]]:
        res = await self.call("getSignatureStatuses", [list(sigs), {"searchTransactionHistory": False}])
        return list(res["value"])

    async def get_signatures_for_address(
        self,
        address: str,
        limit: int = 80,
        before: Optional[str] = None,
        commitment: str = "confirmed",
    ) -> List[Dict[str, Any]]:
        opts: Dict[str, Any] = {"limit": max(1, min(1000, int(limit))), "commitment": commitment}
        if before:
            opts["before"] = before
        res = await self.call("getSignaturesForAddress", [address, opts])
        return list(res or [])

    async def get_transaction(self, sig: str, commitment: str = "confirmed") -> Optional[Dict[str, Any]]:
        return await self.call(
            "getTransaction",
            [sig, {"encoding": "json", "commitment": commitment, "maxSupportedTransactionVersion": 1}],
        )

    async def simulate_transaction(self, tx_b64: str) -> Dict[str, Any]:
        res = await self.call(
            "simulateTransaction",
            [tx_b64, {"encoding": "base64", "sigVerify": True, "replaceRecentBlockhash": False, "commitment": "processed"}],
        )
        return res["value"]

    async def get_program_accounts(self, program: str, filters: List[Dict[str, Any]]) -> List[AccountData]:
        res = await self.call(
            "getProgramAccounts", [program, {"encoding": "base64", "commitment": "confirmed", "filters": filters}]
        )
        out: List[AccountData] = []
        for item in res or []:
            acc = item["account"]
            raw = acc["data"][0] if isinstance(acc["data"], list) else acc["data"]
            out.append(AccountData(item["pubkey"], str(acc["owner"]), int(acc["lamports"]), base64.b64decode(raw)))
        return out


class BlockhashCache:
    """Keeps a fresh recent blockhash in memory so the order hot path never waits on RPC."""

    def __init__(self, rpc: MultiRpcClient, refresh_sec: float = 1.5, max_age_sec: float = 20.0) -> None:
        self.rpc = rpc
        self.refresh_sec = refresh_sec
        self.max_age_sec = max_age_sec
        self._value: Optional[Tuple[str, int]] = None
        self._fetched_at: float = 0.0
        self._stop = False

    async def get(self) -> Tuple[str, int]:
        if self._value is None or (time.monotonic() - self._fetched_at) > self.max_age_sec:
            await self.refresh()
        assert self._value is not None
        return self._value

    async def refresh(self) -> None:
        self._value = await self.rpc.get_latest_blockhash()
        self._fetched_at = time.monotonic()

    def stop(self) -> None:
        self._stop = True

    async def run(self) -> None:
        while not self._stop:
            try:
                await self.refresh()
            except Exception:  # noqa: BLE001
                pass
            await asyncio.sleep(self.refresh_sec)
