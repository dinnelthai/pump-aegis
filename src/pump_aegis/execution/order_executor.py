"""Live order executor: build -> sign -> broadcast (multi-sender race) -> confirm -> parse exact on-chain fill.

The SAME signed transaction is fanned out to every configured sender (Jito regions, Helius Sender, SWQoS RPCs),
so there is exactly one signature and no risk of double fills. `simulate_only=True` (dryrun mode) signs real
transactions but only calls `simulateTransaction`, decoding the simulated TradeEvent for a realistic fill.
"""

from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass, field
import logging
import random
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

import httpx
from solders.instruction import Instruction
from solders.keypair import Keypair
from solders.pubkey import Pubkey

from pump_aegis.chain.constants import (
    ACC_DISC_AMM_POOL,
    PUMP_AMM_PROGRAM,
    TOKEN_2022_PROGRAM,
    TOKEN_PROGRAM,
    WSOL_MINT,
    associated_token_address,
    bonding_curve_pda,
    canonical_pump_pool_pda,
    pk,
)
from pump_aegis.chain.rpc_client import BlockhashCache, MultiRpcClient, RpcError
from pump_aegis.execution.curve_math import amm_price_sol_per_m
from pump_aegis.execution.pump_instructions import (
    AmmPoolInfo,
    build_amm_sell_v2_ix,
    build_buy_exact_quote_in_v3_ix,
    build_close_token_account_ix,
    build_create_ata_idempotent_ix,
    build_sell_v3_ix,
    compute_budget_ixs,
    decode_amm_pool_account,
    sign_transaction,
    tip_ix,
)
from pump_aegis.ingest.pumpfun_decoder import decode_program_logs
from pump_aegis.live_config import ExecutionCfg, SenderCfg, SenderSettings
from pump_aegis.models import EventKind

log = logging.getLogger("pump_aegis.exec")


@dataclass(slots=True)
class OrderResult:
    ok: bool
    status: str  # CONFIRMED | FAILED | EXPIRED | SIMULATED | SIM_FAILED | SEND_FAILED | BUILD_FAILED
    side: str
    venue: str
    sig: str = ""
    slot: int = 0
    block_time: int = 0
    lamports_delta: int = 0  # wallet native SOL change (all-in: fees, tip, rent)
    token_delta_raw: int = 0
    price_sol_per_m: float = 0.0
    error: str = ""
    senders_accepted: List[str] = field(default_factory=list)
    latency_ms: float = 0.0


@dataclass(slots=True)
class MintMeta:
    mint: str
    token_program: str
    complete: bool = False
    is_cashback: bool = False
    is_mayhem: bool = False
    quote_mint: str = ""
    creator: str = ""
    v_sol: int = 0
    v_tok: int = 0


class TxBroadcaster:
    """Fan out one signed tx to every sender + every send-capable RPC endpoint concurrently."""

    def __init__(self, senders: Sequence[SenderCfg], rpc: Optional[MultiRpcClient] = None, timeout_sec: float = 2.5, transport: Any = None) -> None:
        self.senders = [s for s in senders if s.enabled]
        self.rpc = rpc
        self.timeout_sec = timeout_sec
        self._transport = transport
        self._client: Optional[httpx.AsyncClient] = None
        self.stats: Dict[str, Dict[str, int]] = {}

    @property
    def tip_required(self) -> bool:
        return any(s.requires_tip or s.kind in ("jito", "helius_sender") for s in self.senders)

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _post(self, url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        if self._transport is not None:
            return await self._transport(url, payload)
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self.timeout_sec)
        r = await self._client.post(url, json=payload)
        r.raise_for_status()
        return r.json()

    def _targets(self) -> List[Tuple[str, str]]:
        out = [(s.name, s.url) for s in self.senders]
        if self.rpc is not None:
            out += [(e.name, e.url) for e in self.rpc.endpoints if e.send]
        seen = set()
        uniq = []
        for name, url in out:
            if url not in seen:
                seen.add(url)
                uniq.append((name, url))
        return uniq

    async def broadcast(self, tx_b64: str) -> List[str]:
        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "sendTransaction",
            "params": [tx_b64, {"encoding": "base64", "skipPreflight": True, "maxRetries": 0}],
        }

        async def _one(name: str, url: str) -> Optional[str]:
            st = self.stats.setdefault(name, {"ok": 0, "err": 0})
            try:
                res = await self._post(url, payload)
                if res.get("result"):
                    st["ok"] += 1
                    return name
                st["err"] += 1
            except Exception:  # noqa: BLE001
                st["err"] += 1
            return None

        results = await asyncio.gather(*(_one(n, u) for n, u in self._targets()))
        return [r for r in results if r]


def parse_fill_from_transaction(tx: Dict[str, Any], wallet: str, mint: str) -> Tuple[int, int, float, Optional[str]]:
    """Return (wallet_lamports_delta, wallet_token_delta_raw, trade_price_sol_per_m, error_str)."""
    meta = tx.get("meta") or {}
    err = meta.get("err")
    msg = (tx.get("transaction") or {}).get("message") or {}
    keys: List[str] = [k if isinstance(k, str) else k.get("pubkey", "") for k in msg.get("accountKeys", [])]
    loaded = meta.get("loadedAddresses") or {}
    keys += list(loaded.get("writable", [])) + list(loaded.get("readonly", []))
    lam_delta = 0
    if wallet in keys:
        i = keys.index(wallet)
        pre, post = meta.get("preBalances", []), meta.get("postBalances", [])
        if i < len(pre) and i < len(post):
            lam_delta = int(post[i]) - int(pre[i])

    def _bal(entries: List[Dict[str, Any]]) -> int:
        tot = 0
        for e in entries or []:
            if e.get("mint") == mint and e.get("owner") == wallet:
                tot += int((e.get("uiTokenAmount") or {}).get("amount", 0))
        return tot

    tok_delta = _bal(meta.get("postTokenBalances", [])) - _bal(meta.get("preTokenBalances", []))
    price = 0.0
    for ev in decode_program_logs(meta.get("logMessages") or [], slot=int(tx.get("slot", 0))):
        if ev.mint == mint and ev.trader_wallet == wallet and ev.kind in (EventKind.BUY, EventKind.SELL) and ev.token_amount_ui > 0:
            price = ev.sol_amount / (ev.token_amount_ui / 1_000_000.0)
    return lam_delta, tok_delta, price, (str(err) if err is not None else None)


def decode_bonding_curve_meta(mint: str, owner_program: str, curve_data: Optional[bytes]) -> MintMeta:
    meta = MintMeta(mint=mint, token_program=owner_program or str(TOKEN_PROGRAM))
    if curve_data and len(curve_data) >= 49:
        import struct

        v_tok, v_sol, _r_tok, _r_sol, _supply = struct.unpack_from("<5Q", curve_data, 8)
        meta.v_tok, meta.v_sol = int(v_tok), int(v_sol)
        meta.complete = curve_data[48] != 0
        if len(curve_data) >= 81:
            meta.creator = str(Pubkey.from_bytes(curve_data[49:81]))
        if len(curve_data) >= 83:
            meta.is_mayhem = curve_data[81] != 0
            meta.is_cashback = curve_data[82] != 0
        if len(curve_data) >= 115:
            meta.quote_mint = str(Pubkey.from_bytes(curve_data[83:115]))
    return meta


class PumpOrderExecutor:
    def __init__(
        self,
        keypair: Keypair,
        rpc: MultiRpcClient,
        broadcaster: TxBroadcaster,
        blockhash: BlockhashCache,
        exec_cfg: ExecutionCfg,
        sender_cfg: SenderSettings,
        simulate_only: bool = False,
    ) -> None:
        self.kp = keypair
        self.wallet: Pubkey = keypair.pubkey()
        self.wallet_str = str(self.wallet)
        self.rpc = rpc
        self.broadcaster = broadcaster
        self.blockhash = blockhash
        self.ecfg = exec_cfg
        self.scfg = sender_cfg
        self.simulate_only = simulate_only
        self.balance_lamports: Optional[int] = None
        self._meta_cache: Dict[str, MintMeta] = {}
        self._pool_cache: Dict[str, AmmPoolInfo] = {}
        self.orders_sent = 0

    # ------------------------------------------------------------------ wallet / metadata
    @property
    def balance_sol(self) -> Optional[float]:
        return None if self.balance_lamports is None else self.balance_lamports / 1e9

    async def refresh_balance(self) -> Optional[int]:
        try:
            self.balance_lamports = await self.rpc.get_balance_lamports(self.wallet_str)
        except RpcError as exc:
            log.warning("balance refresh failed: %s", exc)
        return self.balance_lamports

    async def resolve_mint_meta(self, mint: str, refresh: bool = False) -> MintMeta:
        if not refresh and mint in self._meta_cache:
            return self._meta_cache[mint]
        accs = await self.rpc.get_multiple_accounts([mint, str(bonding_curve_pda(mint))])
        mint_acc, curve_acc = accs[0], accs[1]
        meta = decode_bonding_curve_meta(mint, mint_acc.owner if mint_acc else "", curve_acc.data if curve_acc else None)
        self._meta_cache[mint] = meta
        return meta

    def remember_mint_meta(self, mint: str, token_program: str, is_cashback: bool = False, is_mayhem: bool = False) -> None:
        if token_program and mint not in self._meta_cache:
            self._meta_cache[mint] = MintMeta(mint=mint, token_program=token_program, is_cashback=is_cashback, is_mayhem=is_mayhem)

    async def token_balance_raw(self, mint: str, token_program: str) -> int:
        ata = associated_token_address(self.wallet, mint, token_program or TOKEN_PROGRAM)
        bal = await self.rpc.get_token_account_balance_raw(str(ata))
        return int(bal or 0)

    async def get_pool(self, mint: str) -> Optional[AmmPoolInfo]:
        if mint in self._pool_cache:
            return self._pool_cache[mint]
        key = canonical_pump_pool_pda(mint)
        acc = await self.rpc.get_account(str(key))
        info: Optional[AmmPoolInfo] = None
        if acc is not None and acc.data[:8] == ACC_DISC_AMM_POOL:
            info = decode_amm_pool_account(key, acc.data)
        else:
            # Fallback: search pools by base_mint (offset 43) + WSOL quote (offset 75)
            found = await self.rpc.get_program_accounts(
                str(PUMP_AMM_PROGRAM),
                [
                    {"memcmp": {"offset": 43, "bytes": mint}},
                    {"memcmp": {"offset": 75, "bytes": str(WSOL_MINT)}},
                ],
            )
            if found:
                best = max(found, key=lambda a: a.lamports)
                info = decode_amm_pool_account(pk(best.pubkey), best.data)
        if info is not None:
            self._pool_cache[mint] = info
        return info

    async def amm_price(self, mint: str) -> float:
        pool = await self.get_pool(mint)
        if pool is None:
            return 0.0
        accs = await self.rpc.get_multiple_accounts([str(pool.pool_base_token_account), str(pool.pool_quote_token_account)])
        if accs[0] is None or accs[1] is None:
            return 0.0
        base_raw = int.from_bytes(accs[0].data[64:72], "little")
        quote_raw = int.from_bytes(accs[1].data[64:72], "little")
        return amm_price_sol_per_m(base_raw, quote_raw, pool.virtual_quote_reserves)

    # ------------------------------------------------------------------ orders
    def _tip_lamports(self, side: str, urgent: bool) -> int:
        if not self.broadcaster.tip_required:
            return 0
        base = self.scfg.buy_tip_lamports if side == "BUY" else self.scfg.sell_tip_lamports
        return int(base * (self.scfg.urgent_tip_multiplier if urgent else 1.0))

    async def buy(
        self,
        mint: str,
        spend_lamports: int,
        min_tokens_out_raw: int,
        token_program: str,
        priority_fee_lamports: Optional[int] = None,
    ) -> OrderResult:
        mint_pk, tp = pk(mint), pk(token_program or TOKEN_PROGRAM)
        try:
            ixs: List[Instruction] = compute_budget_ixs(
                self.ecfg.buy_compute_unit_limit,
                self.ecfg.buy_priority_fee_lamports if priority_fee_lamports is None else priority_fee_lamports,
            )
            ixs.append(build_create_ata_idempotent_ix(self.wallet, self.wallet, mint_pk, tp))
            ixs.append(build_buy_exact_quote_in_v3_ix(self.wallet, mint_pk, tp, spend_lamports, min_tokens_out_raw))
        except Exception as exc:  # noqa: BLE001
            return OrderResult(False, "BUILD_FAILED", "BUY", "CURVE", error=str(exc))
        return await self._execute(ixs, "BUY", "CURVE", mint, self._tip_lamports("BUY", False))

    async def sell_curve(
        self,
        mint: str,
        token_amount_raw: int,
        min_sol_out_lamports: int,
        token_program: str,
        priority_fee_lamports: int,
        urgent: bool = False,
        close_ata: bool = False,
    ) -> OrderResult:
        mint_pk, tp = pk(mint), pk(token_program or TOKEN_PROGRAM)
        try:
            ixs = compute_budget_ixs(self.ecfg.sell_compute_unit_limit, priority_fee_lamports)
            ixs.append(build_sell_v3_ix(self.wallet, mint_pk, tp, token_amount_raw, min_sol_out_lamports))
            if close_ata:
                ixs.append(build_close_token_account_ix(associated_token_address(self.wallet, mint_pk, tp), self.wallet, self.wallet, tp))
        except Exception as exc:  # noqa: BLE001
            return OrderResult(False, "BUILD_FAILED", "SELL", "CURVE", error=str(exc))
        return await self._execute(ixs, "SELL", "CURVE", mint, self._tip_lamports("SELL", urgent))

    async def sell_amm(
        self,
        mint: str,
        token_amount_raw: int,
        min_sol_out_lamports: int,
        token_program: str,
        priority_fee_lamports: int,
        urgent: bool = False,
    ) -> OrderResult:
        pool = await self.get_pool(mint)
        if pool is None:
            return OrderResult(False, "BUILD_FAILED", "SELL", "AMM", error="pumpswap pool not found")
        tp = pk(token_program or TOKEN_PROGRAM)
        try:
            ixs = compute_budget_ixs(self.ecfg.amm_sell_compute_unit_limit, priority_fee_lamports)
            ixs.append(build_create_ata_idempotent_ix(self.wallet, self.wallet, WSOL_MINT, TOKEN_PROGRAM))
            ixs.append(build_amm_sell_v2_ix(self.wallet, pool, tp, token_amount_raw, min_sol_out_lamports))
            if self.ecfg.unwrap_wsol_after_amm_sell:
                wsol_ata = associated_token_address(self.wallet, WSOL_MINT, TOKEN_PROGRAM)
                ixs.append(build_close_token_account_ix(wsol_ata, self.wallet, self.wallet, TOKEN_PROGRAM))
        except Exception as exc:  # noqa: BLE001
            return OrderResult(False, "BUILD_FAILED", "SELL", "AMM", error=str(exc))
        return await self._execute(ixs, "SELL", "AMM", mint, self._tip_lamports("SELL", urgent))

    async def _execute(self, ixs: List[Instruction], side: str, venue: str, mint: str, tip_lamports: int) -> OrderResult:
        t0 = time.monotonic()
        try:
            bh, last_valid_height = await self.blockhash.get()
            if tip_lamports > 0:
                ixs = ixs + [tip_ix(self.wallet, random.choice(self.scfg.tip_accounts), tip_lamports)]
            _tx, raw, sig = sign_transaction(self.kp, ixs, bh)
        except Exception as exc:  # noqa: BLE001
            return OrderResult(False, "BUILD_FAILED", side, venue, error=f"{type(exc).__name__}: {exc}")
        tx_b64 = base64.b64encode(raw).decode("ascii")

        if self.simulate_only:
            return await self._simulate(tx_b64, sig, side, venue, mint, t0)

        self.orders_sent += 1
        accepted = await self.broadcaster.broadcast(tx_b64)
        if not accepted:
            return OrderResult(False, "SEND_FAILED", side, venue, sig=sig, error="no sender accepted tx", latency_ms=(time.monotonic() - t0) * 1000)

        deadline = t0 + self.scfg.confirm_timeout_sec
        last_rebroadcast = time.monotonic()
        poll = self.scfg.confirm_poll_ms / 1000.0
        status: Optional[Dict[str, Any]] = None
        while time.monotonic() < deadline:
            await asyncio.sleep(poll)
            try:
                status = (await self.rpc.get_signature_statuses([sig]))[0]
            except RpcError:
                status = None
            if status is not None:
                if status.get("err") is not None:
                    break
                if status.get("confirmationStatus") in ("confirmed", "finalized"):
                    break
            now = time.monotonic()
            if (now - last_rebroadcast) * 1000 >= self.scfg.rebroadcast_interval_ms:
                last_rebroadcast = now
                asyncio.create_task(self.broadcaster.broadcast(tx_b64))
                try:
                    if await self.rpc.get_block_height() > last_valid_height:
                        status = None
                        break
                except RpcError:
                    pass

        latency = (time.monotonic() - t0) * 1000
        if status is None:
            return OrderResult(False, "EXPIRED", side, venue, sig=sig, error="not confirmed before blockhash expiry/timeout", senders_accepted=accepted, latency_ms=latency)
        if status.get("err") is not None:
            return OrderResult(False, "FAILED", side, venue, sig=sig, slot=int(status.get("slot") or 0), error=str(status["err"]), senders_accepted=accepted, latency_ms=latency)

        tx_json: Optional[Dict[str, Any]] = None
        for _ in range(8):
            try:
                tx_json = await self.rpc.get_transaction(sig)
            except RpcError:
                tx_json = None
            if tx_json:
                break
            await asyncio.sleep(0.4)
        if not tx_json:
            # Confirmed but tx body not yet indexed: caller reconciles via token balance.
            return OrderResult(True, "CONFIRMED", side, venue, sig=sig, slot=int(status.get("slot") or 0), error="tx_body_unavailable", senders_accepted=accepted, latency_ms=latency)
        lam, tok, price, err = parse_fill_from_transaction(tx_json, self.wallet_str, mint)
        if err is not None:
            return OrderResult(False, "FAILED", side, venue, sig=sig, slot=int(tx_json.get("slot", 0)), error=err, senders_accepted=accepted, latency_ms=latency)
        if price <= 0 and tok != 0:
            price = abs(lam) / 1e9 / (abs(tok) / 1e6) * 1e6
        if self.balance_lamports is not None:
            self.balance_lamports += lam
        return OrderResult(
            True,
            "CONFIRMED",
            side,
            venue,
            sig=sig,
            slot=int(tx_json.get("slot", 0)),
            block_time=int(tx_json.get("blockTime") or 0),
            lamports_delta=lam,
            token_delta_raw=tok,
            price_sol_per_m=price,
            senders_accepted=accepted,
            latency_ms=latency,
        )

    async def _simulate(self, tx_b64: str, sig: str, side: str, venue: str, mint: str, t0: float) -> OrderResult:
        try:
            val = await self.rpc.simulate_transaction(tx_b64)
        except RpcError as exc:
            return OrderResult(False, "SIM_FAILED", side, venue, sig=sig, error=str(exc))
        latency = (time.monotonic() - t0) * 1000
        if val.get("err") is not None:
            tail = " | ".join((val.get("logs") or [])[-4:])
            return OrderResult(False, "SIM_FAILED", side, venue, sig=sig, error=f"{val['err']} :: {tail}"[:600], latency_ms=latency)
        res = OrderResult(True, "SIMULATED", side, venue, sig=sig, latency_ms=latency)
        for ev in decode_program_logs(val.get("logs") or [], slot=0):
            if ev.mint == mint and ev.trader_wallet == self.wallet_str and ev.token_amount_ui > 0:
                res.price_sol_per_m = ev.sol_amount / (ev.token_amount_ui / 1e6)
                if ev.kind == EventKind.BUY:
                    res.token_delta_raw = ev.raw_token_units
                    res.lamports_delta = -ev.raw_lamports
                else:
                    res.token_delta_raw = -ev.raw_token_units
                    res.lamports_delta = ev.raw_lamports
        return res


def default_token_program(is_token_2022: bool) -> str:
    return str(TOKEN_2022_PROGRAM if is_token_2022 else TOKEN_PROGRAM)
