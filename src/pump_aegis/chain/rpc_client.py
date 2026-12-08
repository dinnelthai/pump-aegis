"""Multi-endpoint Solana JSON-RPC client with HTTP/2 pooling, failover, EWMA latency ranking, and blockhash cache."""
from __future__ import annotations
import asyncio
import base64
from dataclasses import dataclass, field, make_dataclass
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Tuple
import httpx
RpcTransport = Callable[[str, Dict[str, Any]], Awaitable[Dict[str, Any]]]
_FAILOVER_RPC_CODES = frozenset({-32005, -32429, -32603, -32004, -32001, -32007, -32008, -32009, -32015, -32016, 429, 502, 503, 504})
_FAILOVER_MSG_HINTS = ("rate limit", "too many requests", "node is behind", "node is unhealthy", "unhealthy", "timed out", "timeout", "internal error", "service unavailable", "temporarily unavailable", "try again", "blockhash not found", "slot was skipped", "method not found", "not supported", "disabled on this", "403", "429")

def make_http2_client(timeout_sec: float) -> httpx.AsyncClient:
    lim = httpx.Limits(max_connections=64, max_keepalive_connections=32, keepalive_expiry=60.0)
    try: return httpx.AsyncClient(http2=True, timeout=timeout_sec, limits=lim)
    except ImportError: return httpx.AsyncClient(timeout=timeout_sec, limits=lim)

def _is_failover_rpc_error(method: str, err: Any) -> bool:
    code = err.get("code") if isinstance(err, dict) and isinstance(err.get("code"), int) else None
    low = str((err.get("message") or err) if isinstance(err, dict) else err).lower()
    return False if (method == "getTokenAccountBalance" and ("could not find account" in low or "invalid param" in low)) else ((code in _FAILOVER_RPC_CODES) or any(h in low for h in _FAILOVER_MSG_HINTS))

class RpcError(RuntimeError): pass

@dataclass
class RpcEndpoint:
    name: str; url: str; read: bool = True; send: bool = True; headers: Dict[str, str] = field(default_factory=dict)
    ewma_latency_ms: float = 250.0; consecutive_failures: int = 0; disabled_until: float = 0.0
    def healthy(self, now: float) -> bool: return now >= self.disabled_until
AccountData = make_dataclass("AccountData", (("pubkey", str), ("owner", str), ("lamports", int), ("data", bytes)), slots=True)

class MultiRpcClient:
    def __init__(self, endpoints: Sequence[RpcEndpoint], timeout_sec: float = 3.0, transport: Optional[RpcTransport] = None) -> None:
        if not endpoints: raise ValueError("MultiRpcClient requires at least one endpoint")
        self.endpoints, self.timeout_sec, self._transport = list(endpoints), timeout_sec, transport
        self._client: Optional[httpx.AsyncClient] = None
        self._req_id = 0
    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
    async def warm_once(self) -> int:
        if self._transport is not None: return 0
        if self._client is None: self._client = make_http2_client(self.timeout_sec)
        client = self._client
        async def _ping(ep: RpcEndpoint) -> int:
            try: await client.post(ep.url, json={"jsonrpc": "2.0", "id": 0, "method": "getHealth"}, headers=ep.headers or None); return 1
            except Exception: return 0
        return sum(await asyncio.gather(*(_ping(ep) for ep in self.endpoints)))
    async def _post(self, ep: RpcEndpoint, payload: Dict[str, Any]) -> Dict[str, Any]:
        if self._transport is not None: return await self._transport(ep.url, payload)
        if self._client is None: self._client = make_http2_client(self.timeout_sec)
        resp = await self._client.post(ep.url, json=payload, headers=ep.headers or None)
        resp.raise_for_status()
        return resp.json()
    def _ranked(self, role: str) -> List[RpcEndpoint]:
        now, eps = time.monotonic(), [e for e in self.endpoints if getattr(e, role)]
        return sorted([e for e in eps if e.healthy(now)] or eps, key=lambda e: (e.consecutive_failures, e.ewma_latency_ms))
    def _record_failure(self, ep: RpcEndpoint) -> None:
        ep.consecutive_failures += 1
        if ep.consecutive_failures >= 2: ep.disabled_until = time.monotonic() + min(30.0, 2.0 * ep.consecutive_failures)
    async def call(self, method: str, params: List[Any], role: str = "read") -> Any:
        last_err = "no endpoints"
        for ep in self._ranked(role):
            self._req_id += 1
            t0 = time.monotonic()
            try: res = await self._post(ep, {"jsonrpc": "2.0", "id": self._req_id, "method": method, "params": params})
            except Exception as exc:
                self._record_failure(ep); last_err = f"{ep.name}: {type(exc).__name__}"; continue
            if err := res.get("error"):
                err_msg = err.get("message", err) if isinstance(err, dict) else err
                if _is_failover_rpc_error(method, err):
                    self._record_failure(ep); last_err = f"{ep.name}: {err_msg}"; continue
                raise RpcError(f"{ep.name}: {err_msg}")
            ep.ewma_latency_ms = 0.8 * ep.ewma_latency_ms + 0.2 * ((time.monotonic() - t0) * 1000.0)
            ep.consecutive_failures = 0
            return res.get("result")
        raise RpcError(f"all endpoints failed for {method}: {last_err}")
    async def get_latest_blockhash(self, commitment: str = "confirmed") -> Tuple[str, int]:
        val = (await self.call("getLatestBlockhash", [{"commitment": commitment}]))["value"]
        return str(val["blockhash"]), int(val["lastValidBlockHeight"])
    async def get_block_height(self, commitment: str = "confirmed") -> int: return int(await self.call("getBlockHeight", [{"commitment": commitment}]))
    async def get_slot(self, commitment: str = "processed") -> int: return int(await self.call("getSlot", [{"commitment": commitment}]))
    async def get_balance_lamports(self, pubkey: str, commitment: str = "confirmed") -> int: return int((await self.call("getBalance", [pubkey, {"commitment": commitment}]))["value"])
    async def get_multiple_accounts(self, pubkeys: Sequence[str], commitment: str = "confirmed") -> List[Optional[AccountData]]:
        res = await self.call("getMultipleAccounts", [list(pubkeys), {"encoding": "base64", "commitment": commitment}])
        return [None if acc is None else AccountData(k, str(acc["owner"]), int(acc["lamports"]), base64.b64decode(acc["data"][0] if isinstance(acc["data"], list) else acc["data"])) for k, acc in zip(pubkeys, res["value"])]
    async def get_account(self, pubkey: str, commitment: str = "confirmed") -> Optional[AccountData]: return (await self.get_multiple_accounts([pubkey], commitment))[0]
    async def get_token_account_balance_raw(self, ata: str, commitment: str = "confirmed") -> Optional[int]:
        try: return int((await self.call("getTokenAccountBalance", [ata, {"commitment": commitment}]))["value"]["amount"])
        except RpcError as exc:
            if "could not find account" in str(exc).lower() or "invalid param" in str(exc).lower(): return None
            raise
    async def get_token_accounts_by_owner(self, owner: str, program_id: str, commitment: str = "confirmed") -> List[Tuple[str, int]]:
        res, out = await self.call("getTokenAccountsByOwner", [owner, {"programId": program_id}, {"encoding": "jsonParsed", "commitment": commitment}]), []
        for item in (res or {}).get("value") or []:
            try:
                info = (((item.get("account") or {}).get("data") or {}).get("parsed") or {}).get("info") or {}
                if (mint := str(info.get("mint") or "")) and (amt := int(((info.get("tokenAmount") or {}).get("amount")) or 0)) > 0: out.append((mint, amt))
            except Exception: continue
        return out
    async def get_token_largest_accounts(self, mint: str, commitment: str = "confirmed") -> List[Tuple[str, int]]:
        res, out = await self.call("getTokenLargestAccounts", [mint, {"commitment": commitment}]), []
        for item in (res or {}).get("value") or []:
            try:
                if (addr := str(item.get("address") or "")) and (amt := int(item.get("amount") or 0)) > 0: out.append((addr, amt))
            except Exception: continue
        return out
    async def get_signature_statuses(self, sigs: Sequence[str]) -> List[Optional[Dict[str, Any]]]:
        return list((await self.call("getSignatureStatuses", [list(sigs), {"searchTransactionHistory": False}]))["value"])
    async def get_signatures_for_address(self, address: str, limit: int = 80, before: Optional[str] = None, commitment: str = "confirmed") -> List[Dict[str, Any]]:
        opts: Dict[str, Any] = {"limit": max(1, min(1000, int(limit))), "commitment": commitment}
        if before: opts["before"] = before
        return list(await self.call("getSignaturesForAddress", [address, opts]) or [])
    async def get_transaction(self, sig: str, commitment: str = "confirmed") -> Optional[Dict[str, Any]]:
        return await self.call("getTransaction", [sig, {"encoding": "json", "commitment": commitment, "maxSupportedTransactionVersion": 1}])
    async def simulate_transaction(self, tx_b64: str) -> Dict[str, Any]:
        return (await self.call("simulateTransaction", [tx_b64, {"encoding": "base64", "sigVerify": True, "replaceRecentBlockhash": False, "commitment": "processed"}]))["value"]
    async def get_program_accounts(self, program: str, filters: List[Dict[str, Any]]) -> List[AccountData]:
        res = await self.call("getProgramAccounts", [program, {"encoding": "base64", "commitment": "confirmed", "filters": filters}])
        return [AccountData(it["pubkey"], str(it["account"]["owner"]), int(it["account"]["lamports"]), base64.b64decode(it["account"]["data"][0] if isinstance(it["account"]["data"], list) else it["account"]["data"])) for it in (res or [])]

class BlockhashCache:
    def __init__(self, rpc: MultiRpcClient, refresh_sec: float = 4.0, max_age_sec: float = 20.0) -> None:
        self.rpc, self.refresh_sec, self.max_age_sec = rpc, refresh_sec, max_age_sec
        self._value, self._fetched_at, self._stop = None, 0.0, False
    async def get(self) -> Tuple[str, int]:
        if self._value is None or (time.monotonic() - self._fetched_at) > self.max_age_sec: await self.refresh()
        assert self._value is not None
        return self._value
    async def refresh(self) -> None:
        self._value, self._fetched_at = await self.rpc.get_latest_blockhash(), time.monotonic()
    def stop(self) -> None: self._stop = True
    async def run(self) -> None:
        while not self._stop:
            try: await self.refresh()
            except Exception: pass
            await asyncio.sleep(self.refresh_sec)
