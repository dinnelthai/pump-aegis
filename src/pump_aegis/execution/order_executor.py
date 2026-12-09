"""Live order executor: HTTP/2 warm pool, 0ms closed-ledger L2, 95% AMM prewarm + lock-free seeded WSOL, Jito dynamic tip."""
from __future__ import annotations
import asyncio
import base64
from collections import OrderedDict
from dataclasses import field, make_dataclass
import logging
import random
import struct
import time
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple
import httpx
from solders.instruction import Instruction
from solders.keypair import Keypair
from solders.pubkey import Pubkey
from pump_aegis.chain.constants import (
    ACC_DISC_AMM_POOL, DEFAULT_HELIUS_TIP_ACCOUNTS, DEFAULT_JITO_TIP_ACCOUNTS,
    PUMP_AMM_PROGRAM, TOKEN_2022_PROGRAM, TOKEN_PROGRAM, WSOL_MINT,
    associated_token_address, bonding_curve_pda, canonical_pump_pool_pda, pk,
)
from pump_aegis.chain.rpc_client import BlockhashCache, MultiRpcClient, RpcError, make_http2_client
from pump_aegis.execution.curve_math import amm_price_sol_per_m
from pump_aegis.execution.pump_instructions import (
    AmmPoolInfo, build_amm_sell_v2_ix, build_buy_exact_quote_in_v3_ix, build_close_token_account_ix,
    build_create_ata_idempotent_ix, build_ephemeral_wsol_ixs, build_sell_v3_ix, compute_budget_ixs,
    decode_amm_pool_account, derive_canonical_amm_pool, sign_transaction, tip_ix,
)
from pump_aegis.ingest.pumpfun_decoder import decode_program_logs
from pump_aegis.live_config import DEFAULT_JITO_TIP_FLOOR_URL, ExecutionCfg, SenderCfg, SenderSettings
from pump_aegis.models import EventKind
log = logging.getLogger("pump_aegis.exec")
OrderResult = make_dataclass("OrderResult", (("ok", bool), ("status", str), ("side", str), ("venue", str), ("sig", str, ""), ("slot", int, 0), ("block_time", int, 0), ("lamports_delta", int, 0), ("token_delta_raw", int, 0), ("price_sol_per_m", float, 0.0), ("error", str, ""), ("senders_accepted", List[str], field(default_factory=list)), ("latency_ms", float, 0.0), ("priority_fee_lamports", int, 0), ("tip_lamports", int, 0)), slots=True)
MintMeta = make_dataclass("MintMeta", (("mint", str), ("token_program", str), ("complete", bool, False), ("is_cashback", bool, False), ("is_mayhem", bool, False), ("quote_mint", str, ""), ("creator", str, ""), ("v_sol", int, 0), ("v_tok", int, 0)), slots=True)

def analyze_top_holders(mint: str, token_program: str, largest: Sequence[Tuple[str, int]], observed_buyer_ui: Optional[Dict[str, float]] = None, *, extra_excluded: Iterable[str] = (), check_stealth: bool = False, stealth_min_pct: float = 1.5, curve_share_floor: float = 0.20) -> Tuple[float, List[Dict[str, Any]], List[Dict[str, Any]]]:
    tp = token_program or str(TOKEN_PROGRAM)
    excl = {str(associated_token_address(bonding_curve_pda(mint), mint, tp)), *extra_excluded}
    if not token_program:
        excl.add(str(associated_token_address(bonding_curve_pda(mint), mint, TOKEN_2022_PROGRAM)))
    progs = (tp,) if token_program else (str(TOKEN_PROGRAM), str(TOKEN_2022_PROGRAM))
    buyer_ata: Dict[str, Tuple[str, float]] = {}
    for w, ui in (observed_buyer_ui or {}).items():
        if w and ui > 0:
            for prog in progs:
                try:
                    ba = str(associated_token_address(w, mint, prog))
                    if ui > buyer_ata.get(ba, ("", 0.0))[1]:
                        buyer_ata[ba] = (w, float(ui))
                except Exception: continue
    tot_sup, s_min_ui, has_excl = 1_000_000_000 * 1_000_000, 1_000_000_000.0 * (stealth_min_pct / 100.0), any(a in excl for a, _ in largest)
    top_holders, stealth_holders = [], []
    for idx, (ata, raw_amt) in enumerate(largest):
        if ata in excl or (idx == 0 and raw_amt >= int(tot_sup * curve_share_floor) and not has_excl):
            continue
        pct, ui_amt, matched = round((raw_amt / tot_sup) * 100.0, 2), round(raw_amt / 1e6, 1), buyer_ata.get(ata)
        is_stealth, tag = False, "OBSERVED_BUYER"
        if check_stealth and stealth_min_pct > 0 and pct >= stealth_min_pct:
            b_ui = matched[1] if matched else 0.0
            if ui_amt > max(b_ui * 1.5, s_min_ui) and (ui_amt - b_ui) >= s_min_ui:
                is_stealth, tag = True, "STEALTH_UNOBSERVED"
        elif not matched:
            tag = "UNMATCHED_OR_OUTER_BUYER"
        rec = {"rank": len(top_holders) + 1, "token_account": ata, "owner_wallet": matched[0] if matched else "", "tokens_ui": ui_amt, "supply_pct": pct, "tag": tag}
        top_holders.append(rec)
        if is_stealth: stealth_holders.append(rec)
        if len(top_holders) >= 10: break
    return round(sum(h["supply_pct"] for h in top_holders), 2), top_holders, stealth_holders

class TxBroadcaster:
    def __init__(self, senders: Sequence[SenderCfg], rpc: Optional[MultiRpcClient] = None, timeout_sec: float = 2.5, transport: Any = None) -> None:
        self.senders, self.rpc, self.timeout_sec, self._transport = [s for s in senders if s.enabled], rpc, timeout_sec, transport
        self._client: Optional[httpx.AsyncClient] = None
        self.stats: Dict[str, Dict[str, int]] = {}
        self.warm_pings, self._stop = 0, False
    @property
    def needs_jito_tip(self) -> bool: return any(s.kind == "jito" or (s.requires_tip and s.kind != "helius_sender") for s in self.senders)
    @property
    def needs_helius_tip(self) -> bool: return any(s.kind == "helius_sender" for s in self.senders)
    @property
    def tip_required(self) -> bool: return self.needs_jito_tip or self.needs_helius_tip
    @property
    def has_private_senders(self) -> bool: return any(s.kind in ("jito", "helius_sender") for s in self.senders)
    def stop(self) -> None: self._stop = True
    async def close(self) -> None:
        self._stop = True
        if self._client is not None:
            await self._client.aclose()
            self._client = None
    async def warm_once(self, *, force_transport: bool = False) -> int:
        if self._transport is not None and not force_transport:
            return 0
        urls = list({s.url: None for s in self.senders if s.url}.keys())
        if not urls:
            return 0
        if self._transport is None and self._client is None:
            self._client = make_http2_client(self.timeout_sec)
        ping = {"jsonrpc": "2.0", "id": 0, "method": "getHealth"}
        async def _one(u: str) -> int:
            try:
                if self._transport is not None: await self._transport(u, ping)
                else: await self._client.post(u, json=ping)  # type: ignore[union-attr]
                self.warm_pings += 1
                return 1
            except Exception: return 0
        return sum(await asyncio.gather(*(_one(u) for u in urls)))
    async def run_keepalive(self, interval_sec: float = 15.0) -> None:
        step = max(1.0, float(interval_sec))
        while not self._stop:
            try: await self.warm_once()
            except Exception: pass
            await asyncio.sleep(step)
    async def _post(self, url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        if self._transport is not None:
            return await self._transport(url, payload)
        if self._client is None:
            self._client = make_http2_client(self.timeout_sec)
        r = await self._client.post(url, json=payload)
        r.raise_for_status()
        return r.json()
    def _targets(self, include_rpc: bool = True) -> List[Tuple[str, str]]:
        out = [(s.name, s.url) for s in self.senders] + ([(e.name, e.url) for e in self.rpc.endpoints if e.send] if (include_rpc and self.rpc) else [])
        seen: Set[str] = set()
        return [(n, u) for n, u in out if not (u in seen or seen.add(u))]  # type: ignore[func-returns-value]
    async def broadcast(self, tx_b64: str, *, urgent: bool = False, private_only: bool = False) -> List[str]:
        payload = {"jsonrpc": "2.0", "id": 1, "method": "sendTransaction", "params": [tx_b64, {"encoding": "base64", "skipPreflight": True, "maxRetries": 0}]}
        async def _one(name: str, url: str) -> Optional[str]:
            st = self.stats.setdefault(name, {"ok": 0, "err": 0})
            try:
                if (await self._post(url, payload)).get("result"):
                    st["ok"] += 1
                    return name
            except Exception: pass
            st["err"] += 1
            return None
        priv = private_only and (not urgent) and self.has_private_senders
        accepted = [r for r in await asyncio.gather(*(_one(n, u) for n, u in self._targets(include_rpc=not priv))) if r]
        if not accepted and priv and self.rpc is not None and (rpc_t := [(e.name, e.url) for e in self.rpc.endpoints if e.send]):
            accepted = [r for r in await asyncio.gather(*(_one(n, u) for n, u in rpc_t)) if r]
        return accepted

def parse_fill_from_transaction(tx: Dict[str, Any], wallet: str, mint: str) -> Tuple[int, int, float, Optional[str]]:
    meta, msg = tx.get("meta") or {}, (tx.get("transaction") or {}).get("message") or {}
    loaded = meta.get("loadedAddresses") or {}
    keys = [k if isinstance(k, str) else k.get("pubkey", "") for k in msg.get("accountKeys", [])] + list(loaded.get("writable", [])) + list(loaded.get("readonly", []))
    lam_delta = (int(post[i]) - int(pre[i])) if (wallet in keys and (i := keys.index(wallet)) < min(len(pre := meta.get("preBalances", [])), len(post := meta.get("postBalances", [])))) else 0
    bal = lambda entries: sum(int((e.get("uiTokenAmount") or {}).get("amount", 0)) for e in (entries or []) if e.get("mint") == mint and e.get("owner") == wallet)
    tok_delta, price = bal(meta.get("postTokenBalances", [])) - bal(meta.get("preTokenBalances", [])), 0.0
    for ev in decode_program_logs(meta.get("logMessages") or [], slot=int(tx.get("slot", 0))):
        if ev.mint == mint and ev.trader_wallet == wallet and ev.kind in (EventKind.BUY, EventKind.SELL) and ev.token_amount_ui > 0:
            price = ev.sol_amount / (ev.token_amount_ui * 1e-6)
    return lam_delta, tok_delta, price, (str(err) if (err := meta.get("err")) is not None else None)

def decode_bonding_curve_meta(mint: str, owner_program: str, curve_data: Optional[bytes]) -> MintMeta:
    meta = MintMeta(mint=mint, token_program=owner_program or str(TOKEN_PROGRAM))
    if curve_data and len(curve_data) >= 49:
        v_tok, v_sol, _, _, _ = struct.unpack_from("<5Q", curve_data, 8)
        meta.v_tok, meta.v_sol, meta.complete = int(v_tok), int(v_sol), (curve_data[48] != 0)
        if len(curve_data) >= 81: meta.creator = str(Pubkey.from_bytes(curve_data[49:81]))
        if len(curve_data) >= 83: meta.is_mayhem, meta.is_cashback = (curve_data[81] != 0), (curve_data[82] != 0)
        if len(curve_data) >= 115: meta.quote_mint = str(Pubkey.from_bytes(curve_data[83:115]))
    return meta

class PumpOrderExecutor:
    _CACHE_MAX = 4096
    supports_dynamic_tip = True
    def __init__(self, keypair: Keypair, rpc: MultiRpcClient, broadcaster: TxBroadcaster, blockhash: BlockhashCache, exec_cfg: ExecutionCfg, sender_cfg: SenderSettings, simulate_only: bool = False, tip_floor_fetcher: Optional[Callable[[], Awaitable[Any]]] = None) -> None:
        self.kp, self.wallet = keypair, keypair.pubkey()
        self.wallet_str, self.rpc, self.broadcaster, self.blockhash = str(self.wallet), rpc, broadcaster, blockhash
        self.ecfg, self.scfg, self.simulate_only = exec_cfg, sender_cfg, simulate_only
        self.balance_lamports: Optional[int] = None
        self._meta_cache, self._pool_cache, self._prederived_pools = OrderedDict(), OrderedDict(), OrderedDict()
        self._prewarming: Set[str] = set()
        self._inflight_events, self._stream_fills = {}, {}
        self._amm_wsol_inflight, self._seed_seq, self.orders_sent, self.last_order_mono = 0, 0, 0, 0.0
        self._tip_floor: Optional[Dict[str, float]] = None
        self._tip_floor_fetcher, self._tip_http, self._stop_aux = tip_floor_fetcher, None, False
    async def close_aux(self) -> None:
        self._stop_aux = True
        if self._tip_http is not None:
            await self._tip_http.aclose()
            self._tip_http = None
    def update_tip_floor_from_payload(self, data: Any, now_mono: Optional[float] = None) -> Optional[Dict[str, float]]:
        row = data[0] if (isinstance(data, list) and data and isinstance(data[0], dict)) else (data if isinstance(data, dict) else None)
        if not row:
            return None
        g = lambda k, fb=0.0: max(0, int(round(float(row.get(k) or fb) * 1e9)))
        p50 = g("landed_tips_50th_percentile", float(row.get("ema_landed_tips_50th_percentile") or 0.0))
        p75 = max(p50, g("landed_tips_75th_percentile") or p50)
        p95 = max(p75, g("landed_tips_95th_percentile") or p75)
        if p50 <= 0 and p75 <= 0 and p95 <= 0:
            return None
        self._tip_floor = {"p25": float(g("landed_tips_25th_percentile")), "p50": float(p50), "p75": float(p75), "p95": float(p95), "ts_mono": float(time.monotonic() if now_mono is None else now_mono)}
        return self._tip_floor
    async def refresh_tip_floor(self) -> Optional[Dict[str, float]]:
        try:
            if self._tip_floor_fetcher is not None:
                return self.update_tip_floor_from_payload(await self._tip_floor_fetcher())
            url = str(getattr(self.scfg, "tip_floor_url", DEFAULT_JITO_TIP_FLOOR_URL) or "")
            if not url:
                return None
            if self._tip_http is None:
                self._tip_http = make_http2_client(2.0)
            r = await self._tip_http.get(url)
            r.raise_for_status()
            return self.update_tip_floor_from_payload(r.json())
        except Exception:
            return None
    async def run_tip_floor_loop(self) -> None:
        step = max(3.0, float(getattr(self.scfg, "tip_floor_refresh_sec", 10.0)))
        while not self._stop_aux:
            await self.refresh_tip_floor()
            await asyncio.sleep(step)
    def notify_stream_fill(self, sig: str, *, slot: int = 0, block_time: int = 0, lamports_delta: int = 0, token_delta_raw: int = 0, price_sol_per_m: float = 0.0) -> bool:
        if not sig or sig not in self._inflight_events:
            return False
        self._stream_fills[sig] = {"slot": int(slot), "block_time": int(block_time), "lamports_delta": int(lamports_delta), "token_delta_raw": int(token_delta_raw), "price_sol_per_m": float(price_sol_per_m)}
        self._inflight_events[sig].set()
        return True
    async def list_wallet_token_balances(self) -> List[Tuple[str, str, int]]:
        wsol, out = str(WSOL_MINT), []
        for prog in (str(TOKEN_PROGRAM), str(TOKEN_2022_PROGRAM)):
            try: out.extend((mint, prog, amt) for mint, amt in await self.rpc.get_token_accounts_by_owner(self.wallet_str, prog) if mint and mint != wsol and amt > 0)
            except RpcError: continue
        return out
    async def check_pre_buy_holder_safety(self, mint: str, token_program: str, observed_buyer_ui: Optional[Dict[str, float]] = None, *, has_genesis: bool = False, max_top10_pct: float = 45.0, stealth_min_pct: float = 1.5, timeout_sec: float = 1.0, net_holdings_ui: Optional[Dict[str, float]] = None, ledger_closed: bool = False) -> Tuple[bool, str, Dict[str, Any]]:
        if ledger_closed and net_holdings_ui is not None:
            tot_ui, s_min_ui = 1_000_000_000.0, 1_000_000_000.0 * (stealth_min_pct / 100.0)
            holds = sorted(((w, float(v)) for w, v in net_holdings_ui.items() if v > 0.0), key=lambda kv: kv[1], reverse=True)[:10]
            top10_pct = round(sum(v for _, v in holds) / tot_ui * 100.0, 2)
            stats: Dict[str, Any] = {"top10_pct": top10_pct, "holders_checked": len(holds), "bypass_rpc": True}
            if max_top10_pct > 0 and top10_pct > max_top10_pct:
                return False, f"PRE_BUY_TOP10_CONCENTRATED:{top10_pct:.1f}%", stats
            if has_genesis and observed_buyer_ui is not None and stealth_min_pct > 0:
                for w, ui_amt in holds:
                    pct, b_ui = round(ui_amt / tot_ui * 100.0, 2), float(observed_buyer_ui.get(w, 0.0))
                    if pct >= stealth_min_pct and ui_amt > max(b_ui * 1.5, s_min_ui) and (ui_amt - b_ui) >= s_min_ui:
                        stats["stealth_wallet"], stats["stealth_pct"] = w, pct
                        return False, f"PRE_BUY_STEALTH_SPL_HOLDER:{pct:.1f}%", stats
            return True, "", stats
        try: largest = await asyncio.wait_for(self.rpc.get_token_largest_accounts(mint), timeout=max(0.1, timeout_sec))
        except Exception: return True, "", {"skipped": True}
        if not largest:
            return True, "", {"accounts": 0}
        top10_pct, top10, stealth = analyze_top_holders(mint, token_program, largest, observed_buyer_ui, check_stealth=bool(has_genesis and observed_buyer_ui), stealth_min_pct=stealth_min_pct)
        stats = {"top10_pct": top10_pct, "holders_checked": len(top10)}
        if max_top10_pct > 0 and top10_pct > max_top10_pct:
            return False, f"PRE_BUY_TOP10_CONCENTRATED:{top10_pct:.1f}%", stats
        if stealth:
            stats["stealth_ata"], stats["stealth_pct"] = stealth[0]["token_account"], stealth[0]["supply_pct"]
            return False, f"PRE_BUY_STEALTH_SPL_HOLDER:{stealth[0]['supply_pct']:.1f}%", stats
        return True, "", stats
    def _lru_put(self, cache: OrderedDict, key: str, val: Any) -> None:
        cache[key] = val
        cache.move_to_end(key)
        while len(cache) > self._CACHE_MAX:
            cache.popitem(last=False)
    @property
    def balance_sol(self) -> Optional[float]: return None if self.balance_lamports is None else self.balance_lamports / 1e9
    async def refresh_balance(self) -> Optional[int]:
        try: self.balance_lamports = await self.rpc.get_balance_lamports(self.wallet_str)
        except RpcError as exc: log.warning("balance refresh failed: %s", exc)
        return self.balance_lamports
    def _resolve_tp_str(self, mint: str, token_program: str = "") -> str:
        return token_program or (self._meta_cache[mint].token_program if mint in self._meta_cache else "")
    async def resolve_mint_meta(self, mint: str, refresh: bool = False) -> MintMeta:
        if not refresh and mint in self._meta_cache:
            self._meta_cache.move_to_end(mint)
            return self._meta_cache[mint]
        accs = await self.rpc.get_multiple_accounts([mint, str(bonding_curve_pda(mint))])
        meta = decode_bonding_curve_meta(mint, accs[0].owner if accs[0] else "", accs[1].data if accs[1] else None)
        self._lru_put(self._meta_cache, mint, meta)
        return meta
    def remember_mint_meta(self, mint: str, token_program: str, is_cashback: bool = False, is_mayhem: bool = False) -> None:
        if token_program and mint not in self._meta_cache:
            self._lru_put(self._meta_cache, mint, MintMeta(mint=mint, token_program=token_program, is_cashback=is_cashback, is_mayhem=is_mayhem))
    async def token_balance_raw(self, mint: str, token_program: str) -> int:
        return int((await self.rpc.get_token_account_balance_raw(str(associated_token_address(self.wallet, mint, token_program or TOKEN_PROGRAM)))) or 0)
    async def prewarm_amm_pool(self, mint: str, token_program: str = "") -> Optional[AmmPoolInfo]:
        tp = self._resolve_tp_str(mint, token_program)
        if tp and mint not in self._prederived_pools:
            self._lru_put(self._prederived_pools, mint, derive_canonical_amm_pool(mint, tp))
        if mint in self._pool_cache:
            return self._pool_cache[mint]
        self._prewarming.add(mint)
        try: return await self.get_pool(mint)
        except Exception: return self._prederived_pools.get(mint)
        finally: self._prewarming.discard(mint)
    def trigger_amm_prewarm(self, mint: str, token_program: str = "") -> None:
        tp = self._resolve_tp_str(mint, token_program)
        if tp and mint not in self._prederived_pools:
            self._lru_put(self._prederived_pools, mint, derive_canonical_amm_pool(mint, tp))
        if mint not in self._pool_cache and mint not in self._prewarming:
            try: asyncio.get_running_loop().create_task(self.prewarm_amm_pool(mint, tp), name=f"prewarm:{mint[:8]}")
            except RuntimeError: pass
    async def get_pool(self, mint: str) -> Optional[AmmPoolInfo]:
        if mint in self._pool_cache:
            self._pool_cache.move_to_end(mint)
            return self._pool_cache[mint]
        key = canonical_pump_pool_pda(mint)
        acc, info = await self.rpc.get_account(str(key)), None
        if acc is not None and acc.data[:8] == ACC_DISC_AMM_POOL:
            info = decode_amm_pool_account(key, acc.data)
        elif self.ecfg.allow_gpa_pool_fallback:
            try:
                if found := await self.rpc.get_program_accounts(str(PUMP_AMM_PROGRAM), [{"memcmp": {"offset": 43, "bytes": mint}}, {"memcmp": {"offset": 75, "bytes": str(WSOL_MINT)}}]):
                    best = max(found, key=lambda a: a.lamports)
                    info = decode_amm_pool_account(pk(best.pubkey), best.data)
            except RpcError: pass
        if info is not None:
            self._lru_put(self._pool_cache, mint, info)
        return info
    async def amm_price(self, mint: str) -> float:
        if (pool := (await self.get_pool(mint) or self._prederived_pools.get(mint))) is None:
            return 0.0
        accs = await self.rpc.get_multiple_accounts([str(pool.pool_base_token_account), str(pool.pool_quote_token_account)])
        return 0.0 if (accs[0] is None or accs[1] is None) else amm_price_sol_per_m(int.from_bytes(accs[0].data[64:72], "little"), int.from_bytes(accs[1].data[64:72], "little"), pool.virtual_quote_reserves)
    async def poll_cohort_offload_ratio(self, mint: str, token_program: str, anchor_cohort_init: Dict[str, float]) -> Optional[float]:
        items = [(w, v) for w, v in (anchor_cohort_init or {}).items() if v > 0][:10]
        if not items or (sub_init := sum(v for _, v in items)) <= 0:
            return None
        resolved_tp = self._resolve_tp_str(mint, token_program)
        mint_pk = pk(mint)
        try: accs = await self.rpc.get_multiple_accounts([str(associated_token_address(pk(w), mint_pk, pk(resolved_tp or TOKEN_PROGRAM))) for w, _ in items])
        except Exception: return None
        if not any(a is not None and len(a.data) >= 72 for a in accs) and not resolved_tp:
            try:
                accs_22 = await self.rpc.get_multiple_accounts([str(associated_token_address(pk(w), mint_pk, TOKEN_2022_PROGRAM)) for w, _ in items])
                if any(a is not None and len(a.data) >= 72 for a in accs_22): accs = accs_22
                elif len(items) >= 2: return None
            except Exception: return None
        rem_ui = sum(min(init_ui, max(0.0, int.from_bytes(acc.data[64:72], "little") / 1e6 if (acc is not None and len(acc.data) >= 72) else 0.0)) for (_, init_ui), acc in zip(items, accs))
        return round(max(0.0, min(1.0, 1.0 - (rem_ui / max(1e-9, sub_init)))), 4)
    def _tip_lamports(self, side: str, urgent: bool, notional_lamports: int = 0, *, signal_ev_bps: int = 0) -> int:
        if not self.broadcaster.tip_required:
            return 0
        base = int(self.scfg.buy_tip_lamports if side == "BUY" else self.scfg.sell_tip_lamports)
        tf = self._tip_floor if (getattr(self.scfg, "dynamic_tip_enabled", True) and self._tip_floor and (time.monotonic() - float(self._tip_floor.get("ts_mono", 0.0))) <= 120.0) else None
        if urgent:
            urg_static = int(base * self.scfg.urgent_tip_multiplier)
            return max(0, max(urg_static, int(tf["p95"])) if tf else urg_static)
        if tf is not None:
            p50, p75, p95 = int(tf["p50"]), int(tf["p75"]), max(int(tf["p75"]), int(tf["p95"]))
            helius_floor = (int(getattr(self.scfg, "min_tip_per_sender_lamports", 100_000)) * (2 if self.broadcaster.needs_jito_tip else 1)) if self.broadcaster.needs_helius_tip else 0
            floor_min = max(1_000, int(getattr(self.scfg, "min_dynamic_tip_lamports", 25_000)), helius_floor)
            raw_dyn = (p75 + (p95 - p75) // 2) if (side == "BUY" and signal_ev_bps >= 350) else (p75 if (side == "BUY" and signal_ev_bps >= 220) else ((p50 + p75) // 2))
            total = max(floor_min, raw_dyn)
            if side == "BUY" and signal_ev_bps > 0 and notional_lamports > 0:
                total = min(total, max(floor_min, (notional_lamports * int(signal_ev_bps)) // 40_000))
        else:
            total = base
        if notional_lamports > 0 and self.scfg.max_tip_bps_of_order > 0:
            total = min(total, max(1_000, notional_lamports * int(self.scfg.max_tip_bps_of_order) // 10_000))
        return max(0, total)
    def _build_tip_instructions(self, tip_lamports: int) -> List[Instruction]:
        if tip_lamports <= 0:
            return []
        nj, nh = self.broadcaster.needs_jito_tip, self.broadcaster.needs_helius_tip
        jpool, hpool = self.scfg.tip_accounts or DEFAULT_JITO_TIP_ACCOUNTS, getattr(self.scfg, "helius_tip_accounts", None) or DEFAULT_HELIUS_TIP_ACCOUNTS
        if nj and nh:
            min_e, half = max(1, int(getattr(self.scfg, "min_tip_per_sender_lamports", 100_000))), max(1, tip_lamports // 2)
            return [tip_ix(self.wallet, random.choice(jpool), max(min_e, half) if tip_lamports >= min_e else half), tip_ix(self.wallet, random.choice(hpool), max(min_e, tip_lamports - half) if tip_lamports >= min_e else max(1, tip_lamports - half))]
        return [tip_ix(self.wallet, random.choice(hpool if nh else jpool), tip_lamports)]
    async def buy(self, mint: str, spend_lamports: int, min_tokens_out_raw: int, token_program: str, priority_fee_lamports: Optional[int] = None, *, signal_ev_bps: int = 0) -> OrderResult:
        try:
            mint_pk, tp = pk(mint), pk(token_program or TOKEN_PROGRAM)
            prio = self.ecfg.buy_priority_fee_lamports if priority_fee_lamports is None else priority_fee_lamports
            ixs = compute_budget_ixs(self.ecfg.buy_compute_unit_limit, prio) + [build_create_ata_idempotent_ix(self.wallet, self.wallet, mint_pk, tp), build_buy_exact_quote_in_v3_ix(self.wallet, mint_pk, tp, spend_lamports, min_tokens_out_raw)]
        except Exception as exc: return OrderResult(False, "BUILD_FAILED", "BUY", "CURVE", error=str(exc))
        return await self._execute(ixs, "BUY", "CURVE", mint, self._tip_lamports("BUY", False, spend_lamports, signal_ev_bps=signal_ev_bps), urgent=False, prio_lamports=int(prio))
    async def sell_curve(self, mint: str, token_amount_raw: int, min_sol_out_lamports: int, token_program: str, priority_fee_lamports: int, urgent: bool = False, close_ata: bool = False) -> OrderResult:
        try:
            mint_pk, tp = pk(mint), pk(token_program or TOKEN_PROGRAM)
            ixs = compute_budget_ixs(self.ecfg.sell_compute_unit_limit, priority_fee_lamports) + [build_sell_v3_ix(self.wallet, mint_pk, tp, token_amount_raw, min_sol_out_lamports)]
            if close_ata: ixs.append(build_close_token_account_ix(associated_token_address(self.wallet, mint_pk, tp), self.wallet, self.wallet, tp))
        except Exception as exc: return OrderResult(False, "BUILD_FAILED", "SELL", "CURVE", error=str(exc))
        return await self._execute(ixs, "SELL", "CURVE", mint, self._tip_lamports("SELL", urgent, min_sol_out_lamports), urgent=urgent, prio_lamports=int(priority_fee_lamports))
    async def sell_amm(self, mint: str, token_amount_raw: int, min_sol_out_lamports: int, token_program: str, priority_fee_lamports: int, urgent: bool = False, close_base_ata: bool = False, *, ephemeral_wsol: bool = False) -> OrderResult:
        tp_str = self._resolve_tp_str(mint, token_program)
        pool = self._pool_cache.get(mint)
        if pool is None:
            try: pool = await self.get_pool(mint)
            except RpcError: pool = None
        if pool is None and getattr(self.ecfg, "blind_derive_amm_fallback", True):
            pool = self._prederived_pools.get(mint) or derive_canonical_amm_pool(mint, tp_str or str(TOKEN_PROGRAM))
        if pool is None:
            return OrderResult(False, "BUILD_FAILED", "SELL", "AMM", error="pumpswap pool not found")
        use_ephem = bool(ephemeral_wsol or (self.ecfg.unwrap_wsol_after_amm_sell and self._amm_wsol_inflight > 0))
        try:
            tp = pk(tp_str or TOKEN_PROGRAM)
            if use_ephem:
                self._seed_seq = (self._seed_seq + 1) & 0xFFFFF
                wsol_ta, wsol_ixs = build_ephemeral_wsol_ixs(self.wallet, f"w{int(time.time() * 1000) & 0xFFFFFF:06x}{self._seed_seq:05x}")
            else:
                wsol_ta, wsol_ixs = associated_token_address(self.wallet, WSOL_MINT, TOKEN_PROGRAM), [build_create_ata_idempotent_ix(self.wallet, self.wallet, WSOL_MINT, TOKEN_PROGRAM)]
            ixs = compute_budget_ixs(self.ecfg.amm_sell_compute_unit_limit, priority_fee_lamports) + wsol_ixs + [build_amm_sell_v2_ix(self.wallet, pool, tp, token_amount_raw, min_sol_out_lamports, user_quote_ta=wsol_ta)]
            if close_base_ata: ixs.append(build_close_token_account_ix(associated_token_address(self.wallet, pool.base_mint, tp), self.wallet, self.wallet, tp))
            if self.ecfg.unwrap_wsol_after_amm_sell or use_ephem: ixs.append(build_close_token_account_ix(wsol_ta, self.wallet, self.wallet, TOKEN_PROGRAM))
        except Exception as exc: return OrderResult(False, "BUILD_FAILED", "SELL", "AMM", error=str(exc))
        tip = self._tip_lamports("SELL", urgent, min_sol_out_lamports)
        if not use_ephem and self.ecfg.unwrap_wsol_after_amm_sell:
            self._amm_wsol_inflight += 1
            try: return await self._execute(ixs, "SELL", "AMM", mint, tip, urgent=urgent, prio_lamports=int(priority_fee_lamports))
            finally: self._amm_wsol_inflight = max(0, self._amm_wsol_inflight - 1)
        return await self._execute(ixs, "SELL", "AMM", mint, tip, urgent=urgent, prio_lamports=int(priority_fee_lamports))
    async def _execute(self, ixs: List[Instruction], side: str, venue: str, mint: str, tip_lamports: int, *, urgent: bool = False, prio_lamports: int = 0) -> OrderResult:
        t0, solo_pre_bal = time.monotonic(), (self.balance_lamports if not self._inflight_events else None)
        try:
            bh, last_valid_height = await self.blockhash.get()
            _, raw, sig = sign_transaction(self.kp, ixs + self._build_tip_instructions(tip_lamports) if tip_lamports > 0 else ixs, bh)
        except Exception as exc: return OrderResult(False, "BUILD_FAILED", side, venue, error=f"{type(exc).__name__}: {exc}")
        tx_b64 = base64.b64encode(raw).decode("ascii")
        if self.simulate_only:
            return await self._simulate(tx_b64, sig, side, venue, mint, t0, prio_lamports=prio_lamports, tip_lamports=tip_lamports)
        self.orders_sent += 1
        self.last_order_mono = time.monotonic()
        priv_only = bool(getattr(self.scfg, "private_sender_only", False))
        self._inflight_events[sig] = fill_ev = asyncio.Event()
        bcast = lambda: self.broadcaster.broadcast(tx_b64, urgent=urgent, private_only=priv_only) if (priv_only or urgent) else self.broadcaster.broadcast(tx_b64)
        try:
            if not (accepted := await bcast()):
                return OrderResult(False, "SEND_FAILED", side, venue, sig=sig, error="no sender accepted tx", latency_ms=(time.monotonic() - t0) * 1000)
            deadline = t0 + (self.scfg.buy_confirm_timeout_sec if side == "BUY" else self.scfg.confirm_timeout_sec)
            max_rb = self.scfg.buy_max_rebroadcasts if side == "BUY" else None
            last_rb, rb_done, poll = time.monotonic(), 0, max(0.001, self.scfg.confirm_poll_ms / 1000.0)
            status, stream_fill, rb_tasks = None, None, set()
            try:
                while time.monotonic() < deadline:
                    try:
                        await asyncio.wait_for(fill_ev.wait(), timeout=poll)
                        if (stream_fill := self._stream_fills.pop(sig, None)) is not None: break
                    except asyncio.TimeoutError: pass
                    try: status = (await self.rpc.get_signature_statuses([sig]))[0]
                    except RpcError: status = None
                    if status is not None and (status.get("err") is not None or status.get("confirmationStatus") in ("confirmed", "finalized")): break
                    if ((now := time.monotonic()) - last_rb) * 1000 >= self.scfg.rebroadcast_interval_ms:
                        last_rb = now
                        if max_rb is None or rb_done < max_rb:
                            rb_done += 1
                            rt = asyncio.create_task(bcast())
                            rb_tasks.add(rt)
                            rt.add_done_callback(rb_tasks.discard)
                        try:
                            if await self.rpc.get_block_height() > last_valid_height:
                                status = None
                                break
                        except RpcError: pass
            finally:
                for rt in list(rb_tasks): rt.cancel()
                if rb_tasks: await asyncio.gather(*rb_tasks, return_exceptions=True)
            latency = (time.monotonic() - t0) * 1000
            if stream_fill is not None:
                lam, tok, pr = int(stream_fill["lamports_delta"]), int(stream_fill["token_delta_raw"]), float(stream_fill["price_sol_per_m"])
                if self.balance_lamports is not None and lam != 0: self.balance_lamports += lam
                return OrderResult(True, "CONFIRMED", side, venue, sig=sig, slot=int(stream_fill["slot"]), block_time=int(stream_fill["block_time"]), lamports_delta=lam, token_delta_raw=tok, price_sol_per_m=pr, senders_accepted=accepted, latency_ms=latency, priority_fee_lamports=prio_lamports, tip_lamports=tip_lamports)
            if status is None:
                return OrderResult(False, "EXPIRED", side, venue, sig=sig, error="not confirmed before blockhash expiry/timeout", senders_accepted=accepted, latency_ms=latency)
            if status.get("err") is not None:
                return OrderResult(False, "FAILED", side, venue, sig=sig, slot=int(status.get("slot") or 0), error=str(status["err"]), senders_accepted=accepted, latency_ms=latency)
            tx_json: Optional[Dict[str, Any]] = None
            for _ in range(8):
                try:
                    if tx_json := await self.rpc.get_transaction(sig): break
                except RpcError: pass
                await asyncio.sleep(0.2)
            if not tx_json:
                post_bal = await self.refresh_balance()
                fb_lam = int(post_bal - solo_pre_bal) if (solo_pre_bal is not None and post_bal is not None and len(self._inflight_events) <= 1) else 0
                return OrderResult(True, "CONFIRMED", side, venue, sig=sig, slot=int(status.get("slot") or 0), lamports_delta=fb_lam, error="tx_body_unavailable", senders_accepted=accepted, latency_ms=latency, priority_fee_lamports=prio_lamports, tip_lamports=tip_lamports)
            lam, tok, price, err = parse_fill_from_transaction(tx_json, self.wallet_str, mint)
            if err is not None:
                return OrderResult(False, "FAILED", side, venue, sig=sig, slot=int(tx_json.get("slot", 0)), error=err, senders_accepted=accepted, latency_ms=latency)
            if price <= 0 and tok != 0: price = abs(lam) / 1e9 / (abs(tok) / 1e6) * 1e6
            if self.balance_lamports is not None: self.balance_lamports += lam
            return OrderResult(True, "CONFIRMED", side, venue, sig=sig, slot=int(tx_json.get("slot", 0)), block_time=int(tx_json.get("blockTime") or 0), lamports_delta=lam, token_delta_raw=tok, price_sol_per_m=price, senders_accepted=accepted, latency_ms=latency, priority_fee_lamports=prio_lamports, tip_lamports=tip_lamports)
        finally:
            self._inflight_events.pop(sig, None)
            self._stream_fills.pop(sig, None)
    async def _simulate(self, tx_b64: str, sig: str, side: str, venue: str, mint: str, t0: float, *, prio_lamports: int = 0, tip_lamports: int = 0) -> OrderResult:
        try: val = await self.rpc.simulate_transaction(tx_b64)
        except RpcError as exc: return OrderResult(False, "SIM_FAILED", side, venue, sig=sig, error=str(exc))
        latency = (time.monotonic() - t0) * 1000
        if val.get("err") is not None:
            return OrderResult(False, "SIM_FAILED", side, venue, sig=sig, error=f"{val['err']} :: {' | '.join((val.get('logs') or [])[-4:])}"[:600], latency_ms=latency)
        res = OrderResult(True, "SIMULATED", side, venue, sig=sig, latency_ms=latency, priority_fee_lamports=prio_lamports, tip_lamports=tip_lamports)
        for ev in decode_program_logs(val.get("logs") or [], slot=0):
            if ev.mint == mint and ev.trader_wallet == self.wallet_str and ev.token_amount_ui > 0:
                res.price_sol_per_m = ev.sol_amount / (ev.token_amount_ui * 1e-6)
                sign = 1 if ev.kind == EventKind.BUY else -1
                res.token_delta_raw, res.lamports_delta = sign * ev.raw_token_units, -sign * ev.raw_lamports
        return res
