"""Live order executor: build -> sign -> broadcast (multi-sender race) -> confirm -> parse exact on-chain fill.

The SAME signed transaction is fanned out to every configured sender (Jito regions, Helius Sender, SWQoS RPCs),
so there is exactly one signature and no risk of double fills. `simulate_only=True` (dryrun mode) signs real
transactions but only calls `simulateTransaction`, decoding the simulated TradeEvent for a realistic fill.
"""

from __future__ import annotations

import asyncio
import base64
from collections import OrderedDict
from dataclasses import dataclass, field
import logging
import random
import time
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

import httpx
from solders.instruction import Instruction
from solders.keypair import Keypair
from solders.pubkey import Pubkey

from pump_aegis.chain.constants import (
    ACC_DISC_AMM_POOL,
    DEFAULT_HELIUS_TIP_ACCOUNTS,
    DEFAULT_JITO_TIP_ACCOUNTS,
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
    def needs_jito_tip(self) -> bool:
        return any(s.kind == "jito" or (s.requires_tip and s.kind != "helius_sender") for s in self.senders)

    @property
    def needs_helius_tip(self) -> bool:
        return any(s.kind == "helius_sender" for s in self.senders)

    @property
    def tip_required(self) -> bool:
        return self.needs_jito_tip or self.needs_helius_tip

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

    @property
    def has_private_senders(self) -> bool:
        return any(s.kind in ("jito", "helius_sender") for s in self.senders)

    def _targets(self, include_rpc: bool = True) -> List[Tuple[str, str]]:
        out = [(s.name, s.url) for s in self.senders]
        if include_rpc and self.rpc is not None:
            out += [(e.name, e.url) for e in self.rpc.endpoints if e.send]
        seen = set()
        uniq = []
        for name, url in out:
            if url not in seen:
                seen.add(url)
                uniq.append((name, url))
        return uniq

    async def broadcast(self, tx_b64: str, *, urgent: bool = False, private_only: bool = False) -> List[str]:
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

        # When private_only=True and not urgent, isolate tipped tx to private MEV/SWQoS senders first
        # so public RPCs don't leak it to sandwich bots or burn tips needlessly; fallback to RPC only if all private senders fail.
        use_private_only = private_only and (not urgent) and self.has_private_senders
        primary_targets = self._targets(include_rpc=not use_private_only)
        results = await asyncio.gather(*(_one(n, u) for n, u in primary_targets))
        accepted = [r for r in results if r]
        if not accepted and use_private_only and self.rpc is not None:
            rpc_targets = [(e.name, e.url) for e in self.rpc.endpoints if e.send]
            if rpc_targets:
                fb = await asyncio.gather(*(_one(n, u) for n, u in rpc_targets))
                accepted = [r for r in fb if r]
        return accepted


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
    _CACHE_MAX = 4096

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
        self._meta_cache: "OrderedDict[str, MintMeta]" = OrderedDict()
        self._pool_cache: "OrderedDict[str, AmmPoolInfo]" = OrderedDict()
        self._inflight_events: Dict[str, asyncio.Event] = {}
        self._stream_fills: Dict[str, Dict[str, Any]] = {}
        self.orders_sent = 0

    def notify_stream_fill(
        self,
        sig: str,
        *,
        slot: int = 0,
        block_time: int = 0,
        lamports_delta: int = 0,
        token_delta_raw: int = 0,
        price_sol_per_m: float = 0.0,
    ) -> bool:
        """Fast-path confirmation triggered directly by our live stream seeing our own wallet's trade."""
        if not sig or sig not in self._inflight_events:
            return False
        self._stream_fills[sig] = {
            "slot": int(slot),
            "block_time": int(block_time),
            "lamports_delta": int(lamports_delta),
            "token_delta_raw": int(token_delta_raw),
            "price_sol_per_m": float(price_sol_per_m),
        }
        self._inflight_events[sig].set()
        return True

    async def list_wallet_token_balances(self) -> List[Tuple[str, str, int]]:
        """Scan all non-zero SPL and Token-2022 balances for this wallet, excluding WSOL."""
        wsol = str(WSOL_MINT)
        out: List[Tuple[str, str, int]] = []
        for prog in (str(TOKEN_PROGRAM), str(TOKEN_2022_PROGRAM)):
            try:
                rows = await self.rpc.get_token_accounts_by_owner(self.wallet_str, prog)
            except RpcError as exc:
                log.debug("token account scan skipped for %s: %s", prog[:8], exc)
                continue
            for mint, amt in rows:
                if mint and mint != wsol and amt > 0:
                    out.append((mint, prog, amt))
        return out

    async def check_pre_buy_holder_safety(
        self,
        mint: str,
        token_program: str,
        observed_buyer_ui: Optional[Dict[str, float]] = None,
        *,
        has_genesis: bool = False,
        max_top10_pct: float = 45.0,
        stealth_min_pct: float = 1.5,
        timeout_sec: float = 1.0,
    ) -> Tuple[bool, str, Dict[str, Any]]:
        """Zero-cost pre-buy Gate L2/concentration check via standard free `getTokenLargestAccounts`.

        Excludes the bonding-curve ATA, checks Top-10 non-curve concentration, and (when full genesis
        was observed) flags any top holder carrying >= `stealth_min_pct` of 1B supply without matching
        curve buys (stealth SPL dispersion / white-wallet insider bag). Fails open on RPC error/timeout.
        """
        try:
            largest = await asyncio.wait_for(self.rpc.get_token_largest_accounts(mint), timeout=max(0.1, timeout_sec))
        except Exception as exc:  # noqa: BLE001
            log.debug("pre-buy holder check skipped for %s: %s", mint[:8], exc)
            return True, "", {"skipped": True}
        if not largest:
            return True, "", {"accounts": 0}

        tp = token_program or str(TOKEN_PROGRAM)
        curve_atas = {str(associated_token_address(bonding_curve_pda(mint), mint, tp))}
        if not token_program:
            curve_atas.add(str(associated_token_address(bonding_curve_pda(mint), mint, TOKEN_2022_PROGRAM)))
        total_supply_raw = 1_000_000_000 * 1_000_000  # standard 1B * 1e6 pump.fun supply
        non_curve: List[Tuple[str, int]] = []
        for idx, (ata, raw_amt) in enumerate(largest):
            if ata in curve_atas:
                continue
            # Extra safety: if top-1 account holds >15% and matches curve scale when token_program wasn't yet resolved
            if idx == 0 and raw_amt >= int(total_supply_raw * 0.20) and not any(a in curve_atas for a, _ in largest):
                continue
            non_curve.append((ata, raw_amt))

        top10 = non_curve[:10]
        top10_raw = sum(amt for _, amt in top10)
        top10_pct = round((top10_raw / total_supply_raw) * 100.0, 2)
        stats: Dict[str, Any] = {"top10_pct": top10_pct, "holders_checked": len(top10)}

        if max_top10_pct > 0 and top10_pct > max_top10_pct:
            return False, f"PRE_BUY_TOP10_CONCENTRATED:{top10_pct:.1f}%", stats

        if has_genesis and observed_buyer_ui and stealth_min_pct > 0:
            stealth_min_raw = int(total_supply_raw * (stealth_min_pct / 100.0))
            buyer_ata_raw: Dict[str, int] = {}
            ata_progs = (tp,) if token_program else (str(TOKEN_PROGRAM), str(TOKEN_2022_PROGRAM))
            for wallet, ui_amt in observed_buyer_ui.items():
                if ui_amt <= 0 or not wallet:
                    continue
                raw_bought = int(ui_amt * 1_000_000)
                for prog in ata_progs:
                    try:
                        b_ata = str(associated_token_address(wallet, mint, prog))
                        buyer_ata_raw[b_ata] = max(buyer_ata_raw.get(b_ata, 0), raw_bought)
                    except Exception:  # noqa: BLE001
                        continue
            for ata, bal_raw in top10:
                if bal_raw < stealth_min_raw:
                    continue
                bought_raw = buyer_ata_raw.get(ata, 0)
                if bal_raw > max(int(bought_raw * 1.5), stealth_min_raw) and (bal_raw - bought_raw) >= stealth_min_raw:
                    pct = round((bal_raw / total_supply_raw) * 100.0, 2)
                    stats["stealth_ata"] = ata
                    stats["stealth_pct"] = pct
                    return False, f"PRE_BUY_STEALTH_SPL_HOLDER:{pct:.1f}%", stats

        return True, "", stats

    def _put_meta_cache(self, mint: str, meta: MintMeta) -> None:
        self._meta_cache[mint] = meta
        self._meta_cache.move_to_end(mint)
        while len(self._meta_cache) > self._CACHE_MAX:
            self._meta_cache.popitem(last=False)

    def _put_pool_cache(self, mint: str, info: AmmPoolInfo) -> None:
        self._pool_cache[mint] = info
        self._pool_cache.move_to_end(mint)
        while len(self._pool_cache) > self._CACHE_MAX:
            self._pool_cache.popitem(last=False)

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
            self._meta_cache.move_to_end(mint)
            return self._meta_cache[mint]
        accs = await self.rpc.get_multiple_accounts([mint, str(bonding_curve_pda(mint))])
        mint_acc, curve_acc = accs[0], accs[1]
        meta = decode_bonding_curve_meta(mint, mint_acc.owner if mint_acc else "", curve_acc.data if curve_acc else None)
        self._put_meta_cache(mint, meta)
        return meta

    def remember_mint_meta(self, mint: str, token_program: str, is_cashback: bool = False, is_mayhem: bool = False) -> None:
        if token_program and mint not in self._meta_cache:
            self._put_meta_cache(mint, MintMeta(mint=mint, token_program=token_program, is_cashback=is_cashback, is_mayhem=is_mayhem))

    async def token_balance_raw(self, mint: str, token_program: str) -> int:
        ata = associated_token_address(self.wallet, mint, token_program or TOKEN_PROGRAM)
        bal = await self.rpc.get_token_account_balance_raw(str(ata))
        return int(bal or 0)

    async def get_pool(self, mint: str) -> Optional[AmmPoolInfo]:
        if mint in self._pool_cache:
            self._pool_cache.move_to_end(mint)
            return self._pool_cache[mint]
        key = canonical_pump_pool_pda(mint)
        acc = await self.rpc.get_account(str(key))
        info: Optional[AmmPoolInfo] = None
        if acc is not None and acc.data[:8] == ACC_DISC_AMM_POOL:
            info = decode_amm_pool_account(key, acc.data)
        elif self.ecfg.allow_gpa_pool_fallback:
            # Optional fallback only when explicitly enabled: commercial RPCs often 403/timeout on PumpSwap GPA.
            try:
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
            except RpcError as exc:
                log.debug("getProgramAccounts pool fallback skipped for %s: %s", mint, exc)
        if info is not None:
            self._put_pool_cache(mint, info)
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

    async def poll_cohort_offload_ratio(
        self,
        mint: str,
        token_program: str,
        anchor_cohort_init: Dict[str, float],
    ) -> Optional[float]:
        """Single `getMultipleAccounts` RPC call reading all Anchor Cohort token ATAs across inner & outer pools!"""
        if not anchor_cohort_init:
            return None
        init_tot = sum(v for v in anchor_cohort_init.values() if v > 0)
        if init_tot <= 0:
            return None
        resolved_tp = token_program
        if not resolved_tp:
            cached = self._meta_cache.get(mint)
            if cached is not None and cached.token_program:
                resolved_tp = cached.token_program
        tp = pk(resolved_tp or TOKEN_PROGRAM)
        mint_pk = pk(mint)
        items = [(w, init_ui) for w, init_ui in anchor_cohort_init.items() if init_ui > 0][:10]
        if not items:
            return None
        atas = [str(associated_token_address(pk(w), mint_pk, tp)) for w, _ in items]
        try:
            accs = await self.rpc.get_multiple_accounts(atas)
        except Exception as exc:  # noqa: BLE001
            log.debug("cohort ATA poll skipped for %s: %s", mint[:8], exc)
            return None
        if not any(acc is not None and len(acc.data) >= 72 for acc in accs):
            if not resolved_tp:
                # Retry once with Token-2022 ATA derivation in case mint is CreateV2/Token-2022
                try:
                    atas_22 = [str(associated_token_address(pk(w), mint_pk, TOKEN_2022_PROGRAM)) for w, _ in items]
                    accs_22 = await self.rpc.get_multiple_accounts(atas_22)
                    if any(acc is not None and len(acc.data) >= 72 for acc in accs_22):
                        accs = accs_22
                    elif len(items) >= 2:
                        return None
                except Exception as exc:  # noqa: BLE001
                    log.debug("cohort Token-2022 ATA fallback skipped for %s: %s", mint[:8], exc)
                    return None
        rem_ui = 0.0
        sub_init = sum(v for _, v in items)
        for (_w, init_ui), acc in zip(items, accs):
            cur_ui = 0.0
            if acc is not None and len(acc.data) >= 72:
                cur_ui = int.from_bytes(acc.data[64:72], "little") / 1_000_000.0
            rem_ui += min(init_ui, max(0.0, cur_ui))
        return round(max(0.0, min(1.0, 1.0 - (rem_ui / max(1e-9, sub_init)))), 4)

    # ------------------------------------------------------------------ orders
    def _tip_lamports(self, side: str, urgent: bool, notional_lamports: int = 0) -> int:
        if not self.broadcaster.tip_required:
            return 0
        base = self.scfg.buy_tip_lamports if side == "BUY" else self.scfg.sell_tip_lamports
        total = int(base * (self.scfg.urgent_tip_multiplier if urgent else 1.0))
        if (not urgent) and notional_lamports > 0 and self.scfg.max_tip_bps_of_order > 0:
            total = min(total, max(1_000, notional_lamports * int(self.scfg.max_tip_bps_of_order) // 10_000))
        return max(0, total)

    def _build_tip_instructions(self, tip_lamports: int) -> List[Instruction]:
        """Build sender-compatible tip transfer(s) so Jito and Helius Sender both accept the single signed tx."""
        if tip_lamports <= 0:
            return []
        need_jito = self.broadcaster.needs_jito_tip
        need_helius = self.broadcaster.needs_helius_tip
        jito_pool = self.scfg.tip_accounts or DEFAULT_JITO_TIP_ACCOUNTS
        helius_pool = getattr(self.scfg, "helius_tip_accounts", None) or DEFAULT_HELIUS_TIP_ACCOUNTS
        if need_jito and need_helius:
            min_each = max(1, int(getattr(self.scfg, "min_tip_per_sender_lamports", 100_000)))
            half = max(1, tip_lamports // 2)
            # Never split a small tip below the per-sender effective floor (e.g. 100k -> 50k/50k gets dropped by senders).
            jito_amt = max(min_each, half) if tip_lamports >= min_each else half
            helius_amt = max(min_each, tip_lamports - half) if tip_lamports >= min_each else max(1, tip_lamports - half)
            return [
                tip_ix(self.wallet, random.choice(jito_pool), jito_amt),
                tip_ix(self.wallet, random.choice(helius_pool), helius_amt),
            ]
        if need_helius:
            return [tip_ix(self.wallet, random.choice(helius_pool), tip_lamports)]
        return [tip_ix(self.wallet, random.choice(jito_pool), tip_lamports)]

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
        return await self._execute(ixs, "BUY", "CURVE", mint, self._tip_lamports("BUY", False, spend_lamports), urgent=False)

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
        return await self._execute(ixs, "SELL", "CURVE", mint, self._tip_lamports("SELL", urgent, min_sol_out_lamports), urgent=urgent)

    async def sell_amm(
        self,
        mint: str,
        token_amount_raw: int,
        min_sol_out_lamports: int,
        token_program: str,
        priority_fee_lamports: int,
        urgent: bool = False,
        close_base_ata: bool = False,
    ) -> OrderResult:
        pool = await self.get_pool(mint)
        if pool is None:
            return OrderResult(False, "BUILD_FAILED", "SELL", "AMM", error="pumpswap pool not found")
        tp = pk(token_program or TOKEN_PROGRAM)
        try:
            ixs = compute_budget_ixs(self.ecfg.amm_sell_compute_unit_limit, priority_fee_lamports)
            ixs.append(build_create_ata_idempotent_ix(self.wallet, self.wallet, WSOL_MINT, TOKEN_PROGRAM))
            ixs.append(build_amm_sell_v2_ix(self.wallet, pool, tp, token_amount_raw, min_sol_out_lamports))
            if close_base_ata:
                base_ata = associated_token_address(self.wallet, pool.base_mint, tp)
                ixs.append(build_close_token_account_ix(base_ata, self.wallet, self.wallet, tp))
            if self.ecfg.unwrap_wsol_after_amm_sell:
                wsol_ata = associated_token_address(self.wallet, WSOL_MINT, TOKEN_PROGRAM)
                ixs.append(build_close_token_account_ix(wsol_ata, self.wallet, self.wallet, TOKEN_PROGRAM))
        except Exception as exc:  # noqa: BLE001
            return OrderResult(False, "BUILD_FAILED", "SELL", "AMM", error=str(exc))
        return await self._execute(ixs, "SELL", "AMM", mint, self._tip_lamports("SELL", urgent, min_sol_out_lamports), urgent=urgent)

    async def _execute(self, ixs: List[Instruction], side: str, venue: str, mint: str, tip_lamports: int, *, urgent: bool = False) -> OrderResult:
        t0 = time.monotonic()
        pre_balance_lamports = self.balance_lamports
        try:
            bh, last_valid_height = await self.blockhash.get()
            if tip_lamports > 0:
                ixs = ixs + self._build_tip_instructions(tip_lamports)
            _tx, raw, sig = sign_transaction(self.kp, ixs, bh)
        except Exception as exc:  # noqa: BLE001
            return OrderResult(False, "BUILD_FAILED", side, venue, error=f"{type(exc).__name__}: {exc}")
        tx_b64 = base64.b64encode(raw).decode("ascii")

        if self.simulate_only:
            return await self._simulate(tx_b64, sig, side, venue, mint, t0)

        self.orders_sent += 1
        priv_only = bool(getattr(self.scfg, "private_sender_only", False))
        # Register stream fast-confirm event BEFORE broadcast so ultra-fast processed fills never race past us.
        fill_ev = asyncio.Event()
        self._inflight_events[sig] = fill_ev

        async def _broadcast_call() -> List[str]:
            if priv_only or urgent:
                return await self.broadcaster.broadcast(tx_b64, urgent=urgent, private_only=priv_only)
            return await self.broadcaster.broadcast(tx_b64)

        try:
            accepted = await _broadcast_call()
            if not accepted:
                return OrderResult(False, "SEND_FAILED", side, venue, sig=sig, error="no sender accepted tx", latency_ms=(time.monotonic() - t0) * 1000)

            timeout_sec = self.scfg.buy_confirm_timeout_sec if side == "BUY" else self.scfg.confirm_timeout_sec
            max_rebroadcasts = self.scfg.buy_max_rebroadcasts if side == "BUY" else None
            deadline = t0 + timeout_sec
            last_rebroadcast = time.monotonic()
            rebroadcasts_done = 0
            poll = max(0.001, self.scfg.confirm_poll_ms / 1000.0)
            status: Optional[Dict[str, Any]] = None
            stream_fill: Optional[Dict[str, Any]] = None
            rebroadcast_tasks: Set[asyncio.Task] = set()
            try:
                while time.monotonic() < deadline:
                    try:
                        await asyncio.wait_for(fill_ev.wait(), timeout=poll)
                        stream_fill = self._stream_fills.pop(sig, None)
                        if stream_fill is not None:
                            break
                    except asyncio.TimeoutError:
                        pass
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
                        if max_rebroadcasts is None or rebroadcasts_done < max_rebroadcasts:
                            rebroadcasts_done += 1
                            rb_task = asyncio.create_task(_broadcast_call())
                            rebroadcast_tasks.add(rb_task)
                            rb_task.add_done_callback(rebroadcast_tasks.discard)
                        try:
                            if await self.rpc.get_block_height() > last_valid_height:
                                status = None
                                break
                        except RpcError:
                            pass
            finally:
                for rb in list(rebroadcast_tasks):
                    rb.cancel()
                if rebroadcast_tasks:
                    await asyncio.gather(*rebroadcast_tasks, return_exceptions=True)

            latency = (time.monotonic() - t0) * 1000
            if stream_fill is not None:
                lam = int(stream_fill["lamports_delta"])
                tok = int(stream_fill["token_delta_raw"])
                price = float(stream_fill["price_sol_per_m"])
                if self.balance_lamports is not None and lam != 0:
                    self.balance_lamports += lam
                return OrderResult(
                    True,
                    "CONFIRMED",
                    side,
                    venue,
                    sig=sig,
                    slot=int(stream_fill["slot"]),
                    block_time=int(stream_fill["block_time"]),
                    lamports_delta=lam,
                    token_delta_raw=tok,
                    price_sol_per_m=price,
                    senders_accepted=accepted,
                    latency_ms=latency,
                )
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
                await asyncio.sleep(0.2)
            if not tx_json:
                # Confirmed on-chain, but archive `getTransaction` lagged: reconcile exact native SOL delta from wallet balance!
                fallback_lam_delta = 0
                post_bal = await self.refresh_balance()
                if pre_balance_lamports is not None and post_bal is not None:
                    fallback_lam_delta = int(post_bal - pre_balance_lamports)
                return OrderResult(
                    True,
                    "CONFIRMED",
                    side,
                    venue,
                    sig=sig,
                    slot=int(status.get("slot") or 0),
                    lamports_delta=fallback_lam_delta,
                    error="tx_body_unavailable",
                    senders_accepted=accepted,
                    latency_ms=latency,
                )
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
        finally:
            self._inflight_events.pop(sig, None)
            self._stream_fills.pop(sig, None)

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
