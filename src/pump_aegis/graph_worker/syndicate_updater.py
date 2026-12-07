"""Chapter 7.1 & 7.2 Incremental Master 5 Burner-Bridge & Master 1 Sync-Gas Graph Updater."""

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


def _compute_master5_from_snapshot(
    pools_snap: Sequence[CompletedPoolSummary],
    m5_cfg: Master5GraphConfig,
    public_bots: Set[str],
    rolling_counts: Dict[str, int],
) -> Dict[str, SyndicateMatch]:
    wallet_total_toks: Dict[str, Set[str]] = {}
    bnd_to_devs: Dict[str, Set[str]] = {}
    bnd_to_toks: Dict[str, Set[str]] = {}
    spl_to_devs: Dict[str, Set[str]] = {}
    spl_to_toks: Dict[str, Set[str]] = {}
    dev_to_pools: Dict[str, List[CompletedPoolSummary]] = {}

    for pool in pools_snap:
        for w in pool.all_traders:
            wallet_total_toks.setdefault(w, set()).add(pool.mint)
        if not pool.has_genesis_mint or not pool.dev_wallet or pool.dev_wallet == "UNKNOWN_DEV":
            continue
        dev_to_pools.setdefault(pool.dev_wallet, []).append(pool)
        for bw in pool.bundler_bridge_candidates:
            if bw in public_bots:
                continue
            bnd_to_devs.setdefault(bw, set()).add(pool.dev_wallet)
            bnd_to_toks.setdefault(bw, set()).add(pool.mint)
        for sw in pool.spl_bridge_candidates:
            if sw in public_bots:
                continue
            spl_to_devs.setdefault(sw, set()).add(pool.dev_wallet)
            spl_to_toks.setdefault(sw, set()).add(pool.mint)

    g_syn = nx.Graph()
    for bw, devs in bnd_to_devs.items():
        b_cnt = len(bnd_to_toks[bw])
        tot_cnt = max(b_cnt, len(wallet_total_toks.get(bw, set())), rolling_counts.get(bw, 0))
        excl = b_cnt / max(1, tot_cnt)
        if (
            m5_cfg.bundler_min_devs <= len(devs) <= m5_cfg.bundler_max_devs
            and tot_cnt <= m5_cfg.max_public_bot_tokens_96h
            and excl >= m5_cfg.bundler_min_exclusivity
        ):
            for dw in devs:
                g_syn.add_edge(("DEV", dw), ("BND", bw))

    for sw, devs in spl_to_devs.items():
        s_cnt = len(spl_to_toks[sw])
        tot_cnt = max(s_cnt, len(wallet_total_toks.get(sw, set())), rolling_counts.get(sw, 0))
        excl = s_cnt / max(1, tot_cnt)
        if (
            m5_cfg.spl_min_devs <= len(devs) <= m5_cfg.spl_max_devs
            and tot_cnt <= m5_cfg.max_public_bot_tokens_96h
            and excl >= m5_cfg.spl_min_exclusivity
        ):
            for dw in devs:
                g_syn.add_edge(("DEV", dw), ("SPL", sw))

    if g_syn.number_of_nodes() == 0:
        return {}

    subcomponents: List[Set[Tuple[str, str]]] = []
    for comp in nx.connected_components(g_syn):
        c_devs = [n for n in comp if n[0] == "DEV"]
        if len(c_devs) < 2:
            continue
        if len(c_devs) > m5_cfg.louvain_split_dev_threshold:
            comms = nx.community.louvain_communities(
                g_syn.subgraph(comp), seed=42, resolution=m5_cfg.louvain_resolution
            )
            for sc in comms:
                if sum(1 for n in sc if n[0] == "DEV") >= 2:
                    subcomponents.append(set(sc))
        else:
            subcomponents.append(set(comp))

    discovered: Dict[str, SyndicateMatch] = {}
    for idx, comp in enumerate(subcomponents, start=1):
        devs = sorted({n[1] for n in comp if n[0] == "DEV"})
        bnds = sorted({n[1] for n in comp if n[0] == "BND"})
        spls = sorted({n[1] for n in comp if n[0] == "SPL"})
        pools: List[CompletedPoolSummary] = []
        for dw in devs:
            pools.extend(dev_to_pools.get(dw, []))
        if len(pools) < 2:
            continue

        total_l = len(pools)
        grads = sum(1 for p in pools if p.is_graduated)
        grad_r = grads / max(1, total_l)
        net_sol = sum(p.insider_net_sol for p in pools)
        spl_rate = sum(1 for p in pools if p.has_spl_dispersion) / max(1, total_l)

        if grads >= 2 and ((grads >= 5 and grad_r >= 0.08) or (total_l >= 3 and grad_r >= 0.15)):
            tag = "CONDITIONAL_WHITELIST_MM_SYNDICATE"
        elif (
            (total_l >= 3 and grad_r <= 0.035)
            or (grads == 0 and net_sol >= 2.0)
            or (spl_rate >= 0.70 and grad_r < 0.05)
        ):
            tag = "BLACKLIST_BURNER_RUG_EMPIRE"
        else:
            tag = "GRAYLIST_ROTATION_CLUSTER"

        digest = hashlib.blake2s(",".join(devs[:4] + bnds[:4] + spls[:4]).encode("utf-8"), digest_size=3).hexdigest().upper()
        sid = f"LIVE_SYN_{digest}"
        for dw in devs:
            discovered[dw] = SyndicateMatch(wallet=dw, syndicate_id=sid, role="BURNER_DEV", tag=tag)
        for bw in bnds:
            discovered[bw] = SyndicateMatch(wallet=bw, syndicate_id=sid, role="BUNDLER_BRIDGE", tag=tag)
        for sw in spls:
            discovered[sw] = SyndicateMatch(wallet=sw, syndicate_id=sid, role="SPL_DUMPER_BRIDGE", tag=tag)
    return discovered


def _compute_master1_from_snapshot(
    pools_snap: Sequence[CompletedPoolSummary],
    m1_cfg: Master1GraphConfig,
    public_bots: Set[str],
) -> Tuple[Set[str], Set[str]]:
    pair_tokens: Dict[Tuple[str, str], Set[str]] = {}
    pair_events: Dict[Tuple[str, str], int] = {}
    wallet_pool_stats: Dict[str, List[Tuple[str, bool, float, float]]] = {}

    for pool in pools_snap:
        for w in pool.all_traders:
            if w in public_bots:
                continue
            bt = pool.wallet_buy_tokens.get(w, 0.0)
            st = pool.wallet_sell_tokens.get(w, 0.0)
            if bt > 0 or st > 0:
                wallet_pool_stats.setdefault(w, []).append((pool.mint, pool.is_graduated, bt, st))

        for _, wset in pool.sync_gas_buckets.items():
            clean_ws = sorted(w for w in wset if w not in public_bots)
            if not (m1_cfg.min_bucket_wallets <= len(clean_ws) <= m1_cfg.max_bucket_wallets):
                continue
            for wa, wb in combinations(clean_ws, 2):
                pair = (wa, wb)
                pair_tokens.setdefault(pair, set()).add(pool.mint)
                pair_events[pair] = pair_events.get(pair, 0) + 1

    graph = nx.Graph()
    for pair, tset in pair_tokens.items():
        ev_cnt = pair_events.get(pair, 0)
        if len(tset) >= m1_cfg.min_co_tokens and ev_cnt >= m1_cfg.min_co_sync_events:
            weight = float(ev_cnt) + 2.0 * float(len(tset))
            graph.add_edge(pair[0], pair[1], weight=weight)

    if graph.number_of_nodes() == 0:
        return set(), set()

    comms = nx.community.louvain_communities(
        graph, weight="weight", resolution=m1_cfg.louvain_resolution, seed=42
    )
    new_ruggers: Set[str] = set()
    new_cabals: Set[str] = set()

    for comm in comms:
        if len(comm) < 2:
            continue
        new_cabals.update(comm)
        tok_grad: Dict[str, bool] = {}
        tok_buy: Dict[str, float] = {}
        tok_sell: Dict[str, float] = {}
        for w in comm:
            for mint, is_g, bt, st in wallet_pool_stats.get(w, []):
                tok_grad[mint] = tok_grad.get(mint, False) or is_g
                tok_buy[mint] = tok_buy.get(mint, 0.0) + bt
                tok_sell[mint] = tok_sell.get(mint, 0.0) + st

        if len(tok_grad) < m1_cfg.min_cluster_tokens:
            continue
        grad_rate = sum(1 for g in tok_grad.values() if g) / len(tok_grad)
        offloads = [
            min(1.5, tok_sell[m] / (tok_buy[m] + 1.0))
            for m in tok_grad
        ]
        avg_offload = sum(offloads) / len(offloads)
        if grad_rate <= m1_cfg.max_rugger_grad_rate and avg_offload >= m1_cfg.min_rugger_offload_ratio:
            new_ruggers.update(comm)

    return new_ruggers, new_cabals


class SyndicateGraphUpdater:
    """Incrementally maintains Master 5 Burner Syndicates (10m) & Master 1 Non-Default Gas Cabals (30m)."""

    def __init__(
        self,
        cfg: StrategyConfig,
        reputation: ReputationStore,
        rolling_window_sec: int = 96 * 3600,
        store: Optional[Any] = None,
        max_archived_pools: int = 3_500,
    ) -> None:
        self.cfg = cfg
        self.reputation = reputation
        self.rolling_window_sec = rolling_window_sec
        self.store = store
        self.max_archived_pools = max(500, int(max_archived_pools))
        self._completed_pools: Deque[CompletedPoolSummary] = deque()
        self.last_master5_refresh_ts: int = 0
        self.last_master1_refresh_ts: int = 0
        self.master5_updates_applied: int = 0
        self.master1_updates_applied: int = 0
        self._refresh_lock = asyncio.Lock()

    def persist_reputation_if_configured(self, force: bool = False) -> bool:
        """Checkpoint incremental L1 / L1b / L3 intelligence to SQLite when configured."""
        if self.store is None or not hasattr(self.store, "save_reputation_snapshot"):
            return False
        if not force and not self.reputation.has_unsaved_changes:
            return False
        self.store.save_reputation_snapshot(self.reputation.export_runtime_snapshot())
        self.reputation.mark_snapshot_saved()
        return True

    @property
    def archived_pools_count(self) -> int:
        return len(self._completed_pools)

    def _snapshot_public_bots_and_counts(self) -> Tuple[Set[str], Dict[str, int]]:
        min_pub = self.cfg.runtime.global_public_bot_min_tokens
        pub = set(self.reputation.seed_public_bots)
        counts: Dict[str, int] = {}
        for w, tok_map in self.reputation._rolling_wallet_tokens.items():
            cnt = len(tok_map)
            counts[w] = cnt
            if cnt >= min_pub:
                pub.add(w)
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
        """Ingest one completed inner pool and trigger scheduled Master 5 / Master 1 graph refreshes synchronously."""
        now_ts = self._record_pool_no_refresh(summary)

        added_m5 = 0
        added_m1 = 0
        if (now_ts - self.last_master5_refresh_ts) >= self.cfg.runtime.master5_refresh_interval_sec:
            added_m5 = self.refresh_master5_syndicates()
            self.last_master5_refresh_ts = now_ts

        if (now_ts - self.last_master1_refresh_ts) >= self.cfg.runtime.master1_refresh_interval_sec:
            added_m1 = self.refresh_master1_cabals()
            self.last_master1_refresh_ts = now_ts

        return {"new_master5_wallets": added_m5, "new_master1_ruggers": added_m1}

    async def ingest_completed_pools_async(self, summaries: Iterable[CompletedPoolSummary]) -> Dict[str, int]:
        """Ingest completed pools and offload CPU-heavy Louvain clustering to a worker thread so asyncio never stalls."""
        latest_ts = 0
        for s in summaries:
            latest_ts = max(latest_ts, self._record_pool_no_refresh(s))
        if latest_ts <= 0 or self._refresh_lock.locked():
            return {"new_master5_wallets": 0, "new_master1_ruggers": 0}

        need_m5 = (latest_ts - self.last_master5_refresh_ts) >= self.cfg.runtime.master5_refresh_interval_sec
        need_m1 = (latest_ts - self.last_master1_refresh_ts) >= self.cfg.runtime.master1_refresh_interval_sec
        if not (need_m5 or need_m1):
            return {"new_master5_wallets": 0, "new_master1_ruggers": 0}

        async with self._refresh_lock:
            pools_snap = tuple(self._completed_pools)
            pub_bots, rolling_counts = self._snapshot_public_bots_and_counts()
            m5_cfg = self.cfg.master5_graph
            m1_cfg = self.cfg.master1_graph

            added_m5 = 0
            added_m1 = 0
            if need_m5:
                discovered = await asyncio.to_thread(_compute_master5_from_snapshot, pools_snap, m5_cfg, pub_bots, rolling_counts)
                added_m5 = self.reputation.apply_master5_update(discovered)
                self.master5_updates_applied += added_m5
                self.last_master5_refresh_ts = latest_ts
            if need_m1:
                ruggers, cabals = await asyncio.to_thread(_compute_master1_from_snapshot, pools_snap, m1_cfg, pub_bots)
                added_m1 = self.reputation.apply_master1_update(ruggers, cabals)
                self.master1_updates_applied += added_m1
                self.last_master1_refresh_ts = latest_ts
            self.persist_reputation_if_configured()
            return {"new_master5_wallets": added_m5, "new_master1_ruggers": added_m1}

    def refresh_master5_syndicates(self) -> int:
        pub_bots, rolling_counts = self._snapshot_public_bots_and_counts()
        discovered = _compute_master5_from_snapshot(tuple(self._completed_pools), self.cfg.master5_graph, pub_bots, rolling_counts)
        added = self.reputation.apply_master5_update(discovered)
        self.master5_updates_applied += added
        self.persist_reputation_if_configured()
        return added

    def refresh_master1_cabals(self) -> int:
        pub_bots, _ = self._snapshot_public_bots_and_counts()
        new_ruggers, new_cabals = _compute_master1_from_snapshot(tuple(self._completed_pools), self.cfg.master1_graph, pub_bots)
        added = self.reputation.apply_master1_update(new_ruggers, new_cabals)
        self.master1_updates_applied += added
        self.persist_reputation_if_configured()
        return added
