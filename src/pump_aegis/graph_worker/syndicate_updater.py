"""Incremental Master 5 Burner-Bridge & Master 1 (Sync-Gas + Fee-less Genesis Co-Buy) Louvain Graph Updater."""

from __future__ import annotations

import asyncio
from collections import deque
import hashlib
from itertools import combinations
from typing import Any, Deque, Dict, Iterable, List, Optional, Sequence, Set, Tuple

import networkx as nx

from pump_aegis.config import Master1GraphConfig, Master5GraphConfig, StrategyConfig
from pump_aegis.models import CompletedPoolSummary, SyndicateMatch
from pump_aegis.state.reputation_store import ReputationStore


def _compute_master5_from_snapshot(pools_snap: Sequence[CompletedPoolSummary], m5_cfg: Master5GraphConfig, public_bots: Set[str], rolling_counts: Dict[str, int]) -> Dict[str, SyndicateMatch]:
    wallet_toks, bnd_devs, bnd_toks, spl_devs, spl_toks, dev_pools = {}, {}, {}, {}, {}, {}
    for pool in pools_snap:
        for w in pool.all_traders:
            wallet_toks.setdefault(w, set()).add(pool.mint)
        if not pool.has_genesis_mint or not pool.dev_wallet or pool.dev_wallet == "UNKNOWN_DEV":
            continue
        dev_pools.setdefault(pool.dev_wallet, []).append(pool)
        for bw in pool.bundler_bridge_candidates:
            if bw not in public_bots:
                bnd_devs.setdefault(bw, set()).add(pool.dev_wallet); bnd_toks.setdefault(bw, set()).add(pool.mint)
        for sw in pool.spl_bridge_candidates:
            if sw not in public_bots:
                spl_devs.setdefault(sw, set()).add(pool.dev_wallet); spl_toks.setdefault(sw, set()).add(pool.mint)

    g_syn = nx.Graph()
    for kind, dmap, tmap, mn, mx, ex_min in (("BND", bnd_devs, bnd_toks, m5_cfg.bundler_min_devs, m5_cfg.bundler_max_devs, m5_cfg.bundler_min_exclusivity), ("SPL", spl_devs, spl_toks, m5_cfg.spl_min_devs, m5_cfg.spl_max_devs, m5_cfg.spl_min_exclusivity)):
        for w, devs in dmap.items():
            cnt, tot = len(tmap[w]), max(len(tmap[w]), len(wallet_toks.get(w, ())), rolling_counts.get(w, 0))
            if mn <= len(devs) <= mx and tot <= m5_cfg.max_public_bot_tokens_96h and (cnt / max(1, tot)) >= ex_min:
                for dw in devs: g_syn.add_edge(("DEV", dw), (kind, w))
    if g_syn.number_of_nodes() == 0:
        return {}

    subcomps: List[Set[Tuple[str, str]]] = []
    for comp in nx.connected_components(g_syn):
        if (n_devs := sum(1 for n in comp if n[0] == "DEV")) >= 2:
            if n_devs > m5_cfg.louvain_split_dev_threshold:
                subcomps.extend(set(sc) for sc in nx.community.louvain_communities(g_syn.subgraph(comp), seed=42, resolution=m5_cfg.louvain_resolution) if sum(1 for n in sc if n[0] == "DEV") >= 2)
            else:
                subcomps.append(set(comp))

    discovered: Dict[str, SyndicateMatch] = {}
    for comp in subcomps:
        devs, bnds, spls = sorted({n[1] for n in comp if n[0] == "DEV"}), sorted({n[1] for n in comp if n[0] == "BND"}), sorted({n[1] for n in comp if n[0] == "SPL"})
        if len(pools := [p for dw in devs for p in dev_pools.get(dw, ())]) < 2:
            continue
        tot_l, grads = len(pools), sum(1 for p in pools if p.is_graduated)
        grad_r, net_sol, spl_rate = grads / tot_l, sum(p.insider_net_sol for p in pools), sum(1 for p in pools if p.has_spl_dispersion) / tot_l
        tag = "CONDITIONAL_WHITELIST_MM_SYNDICATE" if (grads >= 2 and ((grads >= 5 and grad_r >= 0.08) or (tot_l >= 3 and grad_r >= 0.15))) else ("BLACKLIST_BURNER_RUG_EMPIRE" if ((tot_l >= 3 and grad_r <= 0.035) or (grads == 0 and net_sol >= 2.0) or (spl_rate >= 0.70 and grad_r < 0.05)) else "GRAYLIST_ROTATION_CLUSTER")
        sid = f"LIVE_SYN_{hashlib.blake2s(','.join(devs[:4] + bnds[:4] + spls[:4]).encode(), digest_size=3).hexdigest().upper()}"
        for role, ws in (("BURNER_DEV", devs), ("BUNDLER_BRIDGE", bnds), ("SPL_DUMPER_BRIDGE", spls)):
            for w in ws:
                discovered[w] = SyndicateMatch(wallet=w, syndicate_id=sid, role=role, tag=tag)
    return discovered


def _compute_master1_from_snapshot(pools_snap: Sequence[CompletedPoolSummary], m1_cfg: Master1GraphConfig, public_bots: Set[str]) -> Tuple[Set[str], Set[str]]:
    pair_toks: Dict[Tuple[str, str], Set[str]] = {}
    pair_evs: Dict[Tuple[str, str], int] = {}
    w_stats: Dict[str, List[Tuple[str, bool, float, float]]] = {}
    cobuy_on = bool(getattr(m1_cfg, "cobuy_enabled", True))
    for pool in pools_snap:
        for w in pool.all_traders:
            if w not in public_bots and ((bt := pool.wallet_buy_tokens.get(w, 0.0)) > 0 or (st := pool.wallet_sell_tokens.get(w, 0.0)) > 0):
                w_stats.setdefault(w, []).append((pool.mint, pool.is_graduated, pool.wallet_buy_tokens.get(w, 0.0), pool.wallet_sell_tokens.get(w, 0.0)))
        pool_gas_pairs: Set[Tuple[str, str]] = set()
        for wset in pool.sync_gas_buckets.values():
            if m1_cfg.min_bucket_wallets <= len(cws := sorted(w for w in wset if w not in public_bots)) <= m1_cfg.max_bucket_wallets:
                for pair in combinations(cws, 2):
                    pair_toks.setdefault(pair, set()).add(pool.mint)
                    pair_evs[pair] = pair_evs.get(pair, 0) + 1
                    pool_gas_pairs.add(pair)
        if cobuy_on and pool.has_genesis_mint and (graw := getattr(pool, "genesis_cobuy_wallets", None)):
            if m1_cfg.min_bucket_wallets <= len(gws := sorted(w for w in graw if w not in public_bots)) <= m1_cfg.max_bucket_wallets:
                for pair in combinations(gws, 2):
                    pair_toks.setdefault(pair, set()).add(pool.mint)
                    if pair not in pool_gas_pairs:
                        pair_evs[pair] = pair_evs.get(pair, 0) + 1
    graph = nx.Graph()
    for pair, tset in pair_toks.items():
        if len(tset) >= m1_cfg.min_co_tokens and (ev_cnt := pair_evs.get(pair, 0)) >= m1_cfg.min_co_sync_events:
            graph.add_edge(pair[0], pair[1], weight=float(ev_cnt) + 2.0 * len(tset))
    if graph.number_of_nodes() == 0:
        return set(), set()

    ruggers, cabals = set(), set()
    for comm in nx.community.louvain_communities(graph, weight="weight", resolution=m1_cfg.louvain_resolution, seed=42):
        if len(comm) < 2: continue
        cabals.update(comm)
        t_grad, t_buy, t_sell = {}, {}, {}
        for w in comm:
            for mint, is_g, bt, st in w_stats.get(w, ()):
                t_grad[mint] = t_grad.get(mint, False) or is_g
                t_buy[mint], t_sell[mint] = t_buy.get(mint, 0.0) + bt, t_sell[mint] + st if mint in t_sell else st
        if len(t_grad) >= m1_cfg.min_cluster_tokens:
            grad_r = sum(1 for g in t_grad.values() if g) / len(t_grad)
            avg_off = sum(min(1.5, t_sell[m] / (t_buy[m] + 1.0)) for m in t_grad) / len(t_grad)
            if grad_r <= m1_cfg.max_rugger_grad_rate and avg_off >= m1_cfg.min_rugger_offload_ratio:
                ruggers.update(comm)
    return ruggers, cabals


class SyndicateGraphUpdater:
    def __init__(self, cfg: StrategyConfig, reputation: ReputationStore, rolling_window_sec: int = 96 * 3600, store: Optional[Any] = None, max_archived_pools: int = 3_500) -> None:
        self.cfg, self.reputation, self.rolling_window_sec, self.store = cfg, reputation, rolling_window_sec, store
        self.max_archived_pools = max(500, int(max_archived_pools))
        self._completed_pools: Deque[CompletedPoolSummary] = deque()
        self.last_master5_refresh_ts = self.last_master1_refresh_ts = self.master5_updates_applied = self.master1_updates_applied = 0
        self._refresh_lock = asyncio.Lock()

    def persist_reputation_if_configured(self, force: bool = False) -> bool:
        if self.store is None or not hasattr(self.store, "save_reputation_snapshot") or (not force and not self.reputation.has_unsaved_changes):
            return False
        self.store.save_reputation_snapshot(self.reputation.export_runtime_snapshot())
        self.reputation.mark_snapshot_saved()
        return True

    @property
    def archived_pools_count(self) -> int: return len(self._completed_pools)

    def _snapshot_public_bots_and_counts(self) -> Tuple[Set[str], Dict[str, int]]:
        min_pub, pub = self.cfg.runtime.global_public_bot_min_tokens, set(self.reputation.seed_public_bots)
        counts = {w: len(tm) for w, tm in self.reputation._rolling_wallet_tokens.items()}
        pub.update(w for w, c in counts.items() if c >= min_pub)
        return pub, counts

    def _record_pool_no_refresh(self, summary: CompletedPoolSummary) -> int:
        now_ts = max(summary.end_ts, summary.genesis_ts)
        cutoff = now_ts - self.rolling_window_sec
        while self._completed_pools and self._completed_pools[0].end_ts < cutoff:
            self._completed_pools.popleft()
        while len(self._completed_pools) >= self.max_archived_pools:
            self._completed_pools.popleft()
        self._completed_pools.append(summary)
        for trader in summary.all_traders:
            self.reputation.record_wallet_token_participation(trader, summary.mint, now_ts)
        return now_ts

    def ingest_completed_pool(self, summary: CompletedPoolSummary) -> Dict[str, int]:
        now_ts, m5, m1 = self._record_pool_no_refresh(summary), 0, 0
        if (now_ts - self.last_master5_refresh_ts) >= self.cfg.runtime.master5_refresh_interval_sec:
            m5, self.last_master5_refresh_ts = self.refresh_master5_syndicates(), now_ts
        if (now_ts - self.last_master1_refresh_ts) >= self.cfg.runtime.master1_refresh_interval_sec:
            m1, self.last_master1_refresh_ts = self.refresh_master1_cabals(), now_ts
        return {"new_master5_wallets": m5, "new_master1_ruggers": m1}

    async def ingest_completed_pools_async(self, summaries: Iterable[CompletedPoolSummary]) -> Dict[str, int]:
        latest_ts = max((self._record_pool_no_refresh(s) for s in summaries), default=0)
        need_m5 = (latest_ts - self.last_master5_refresh_ts) >= self.cfg.runtime.master5_refresh_interval_sec
        need_m1 = (latest_ts - self.last_master1_refresh_ts) >= self.cfg.runtime.master1_refresh_interval_sec
        if latest_ts <= 0 or self._refresh_lock.locked() or not (need_m5 or need_m1):
            return {"new_master5_wallets": 0, "new_master1_ruggers": 0}
        async with self._refresh_lock:
            snap, (pub, counts), m5, m1 = tuple(self._completed_pools), self._snapshot_public_bots_and_counts(), 0, 0
            if need_m5:
                m5 = self.reputation.apply_master5_update(await asyncio.to_thread(_compute_master5_from_snapshot, snap, self.cfg.master5_graph, pub, counts))
                self.master5_updates_applied += m5; self.last_master5_refresh_ts = latest_ts
            if need_m1:
                m1 = self.reputation.apply_master1_update(*(await asyncio.to_thread(_compute_master1_from_snapshot, snap, self.cfg.master1_graph, pub)))
                self.master1_updates_applied += m1; self.last_master1_refresh_ts = latest_ts
            self.persist_reputation_if_configured()
            return {"new_master5_wallets": m5, "new_master1_ruggers": m1}

    def refresh_master5_syndicates(self) -> int:
        pub, counts = self._snapshot_public_bots_and_counts()
        self.master5_updates_applied += (added := self.reputation.apply_master5_update(_compute_master5_from_snapshot(tuple(self._completed_pools), self.cfg.master5_graph, pub, counts)))
        self.persist_reputation_if_configured()
        return added

    def refresh_master1_cabals(self) -> int:
        pub, _ = self._snapshot_public_bots_and_counts()
        self.master1_updates_applied += (added := self.reputation.apply_master1_update(*_compute_master1_from_snapshot(tuple(self._completed_pools), self.cfg.master1_graph, pub)))
        self.persist_reputation_if_configured()
        return added
