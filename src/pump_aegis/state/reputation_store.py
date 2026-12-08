"""In-memory O(1) Wallet Reputation & Syndicate Intelligence Index with Copy-on-Write Day-0 Seeds."""

from __future__ import annotations

from collections import deque
from pathlib import Path
from typing import Any, Deque, Dict, FrozenSet, Optional, Set, Tuple

import orjson
import polars as pl

from pump_aegis.config import StrategyConfig
from pump_aegis.models import SyndicateMatch

_SEED_CACHE: Dict[Tuple[str, int, FrozenSet[str]], Tuple[Dict[str, SyndicateMatch], Dict[str, int], Set[str], Set[str], Set[str], Set[str], Set[str]]] = {}


def _load_seed_bundle(sdir: Path, min_pub: int, routers: FrozenSet[str]) -> Tuple[Dict[str, SyndicateMatch], Dict[str, int], Set[str], Set[str], Set[str], Set[str], Set[str]]:
    if (cached := _SEED_CACHE.get(key := (str(sdir.resolve()), int(min_pub), routers))) is not None:
        return cached
    syn, devs, dev_pub, m1_pub, cabals, raw_rug = {}, {}, set(), set(), set(), set()
    if (wl_path := sdir / "burner_syndicate_watchlist.json").exists():
        for wallet, info in orjson.loads(wl_path.read_bytes()).get("wallet_lookup", {}).items():
            if isinstance(info, list) and len(info) >= 3:
                syn[str(wallet)] = SyndicateMatch(str(wallet), str(info[0]), str(info[1]), str(info[2]))
    if (dev_path := sdir / "dev_launch_history.json").exists():
        dd = orjson.loads(dev_path.read_bytes())
        devs = {str(k): int(v) for k, v in dd.get("dev_launch_counts", {}).items()}
        dev_pub = {str(k) for k, v in dd.get("global_public_bots", {}).items() if int(v) >= min_pub}
    if (m1_path := sdir / "master_1_wallet_cabal_tags.parquet").exists() and (m1_df := pl.read_parquet(m1_path)).height > 0:
        cabals = {str(w) for w in m1_df["wallet"].to_list()}
        if "wallet_tokens_traded" in m1_df.columns:
            m1_pub = {str(w) for w in m1_df.filter(pl.col("wallet_tokens_traded") >= min_pub)["wallet"].to_list()}
        raw_rug = {str(w) for w in m1_df.filter(pl.col("cabal_tag") == "SERIAL_RUGGER")["wallet"].to_list()}
    full_pub, no_dev_pub = (dev_pub | m1_pub | set(routers)), (m1_pub | set(routers))
    _SEED_CACHE[key] = bundle = (syn, devs, full_pub, no_dev_pub, cabals, raw_rug - full_pub, raw_rug - no_dev_pub)
    return bundle


class ReputationStore:
    def __init__(self, cfg: StrategyConfig) -> None:
        self.cfg, self._cow_devs, self._has_unsaved_changes = cfg, False, False
        self.dev_launch_counts, self.syndicate_lookup = {}, {}
        self.serial_rugger_wallets, self.cabal_wallets, self.seed_public_bots = set(), set(), set()
        self._rolling_wallet_tokens: Dict[str, Dict[str, int]] = {}
        self._rolling_events: Deque[Tuple[int, str, str]] = deque()
        self.rolling_window_sec, self.max_rolling_events = 96 * 3600, 150_000
        self._dirty_dev_counts, self._dirty_syndicates = {}, {}
        self._dirty_serial_ruggers, self._dirty_cabal_wallets = set(), set()

    @classmethod
    def from_seed_dir(cls, cfg: StrategyConfig, seed_dir: str | Path | None = None, load_dev_history: bool = True) -> "ReputationStore":
        sdir = Path(seed_dir) if seed_dir else Path(__file__).resolve().parents[3] / "seed_data"
        syn, devs, full_pub, no_dev_pub, cabals, rug_full, rug_nodev = _load_seed_bundle(sdir, cfg.runtime.global_public_bot_min_tokens, cfg.denylist.known_public_routers)
        store = cls(cfg)
        store.syndicate_lookup, store.cabal_wallets = syn.copy(), cabals.copy()
        if load_dev_history:
            store.dev_launch_counts, store._cow_devs = devs, True
            store.seed_public_bots, store.serial_rugger_wallets = full_pub.copy(), rug_full.copy()
        else:
            store.seed_public_bots, store.serial_rugger_wallets = no_dev_pub.copy(), rug_nodev.copy()
        return store

    def _mut_devs(self) -> Dict[str, int]:
        if self._cow_devs:
            self.dev_launch_counts, self._cow_devs = self.dev_launch_counts.copy(), False
        return self.dev_launch_counts

    def get_dev_prior_launches(self, dev_wallet: str) -> int:
        return 0 if (not dev_wallet or dev_wallet == "UNKNOWN_DEV") else self.dev_launch_counts.get(dev_wallet, 0)

    def register_new_genesis_dev(self, dev_wallet: str) -> int:
        if not dev_wallet or dev_wallet == "UNKNOWN_DEV":
            return 0
        d = self._mut_devs()
        prior = d.get(dev_wallet, 0)
        d[dev_wallet] = self._dirty_dev_counts[dev_wallet] = prior + 1
        self._has_unsaved_changes = True
        return prior

    def lookup_syndicate(self, wallet: str) -> Optional[SyndicateMatch]:
        return None if (not wallet or self.is_global_public_bot(wallet)) else self.syndicate_lookup.get(wallet)

    def is_blacklist_burner_bridge(self, wallet: str) -> bool:
        return (m := self.lookup_syndicate(wallet)) is not None and m.tag == "BLACKLIST_BURNER_RUG_EMPIRE"

    def is_serial_rugger(self, wallet: str) -> bool:
        return bool(wallet) and not self.is_global_public_bot(wallet) and (wallet in self.serial_rugger_wallets)

    def is_cabal_wallet(self, wallet: str) -> bool: return bool(wallet) and (wallet in self.cabal_wallets)

    def is_global_public_bot(self, wallet: str) -> bool:
        return bool(wallet) and ((wallet in self.seed_public_bots) or ((tm := self._rolling_wallet_tokens.get(wallet)) is not None and len(tm) >= self.cfg.runtime.global_public_bot_min_tokens))

    def _evict_one_rolling(self) -> None:
        old_ts, old_w, old_m = self._rolling_events.popleft()
        if (wd := self._rolling_wallet_tokens.get(old_w)) is not None and wd.get(old_m) == old_ts:
            del wd[old_m]
            if not wd: del self._rolling_wallet_tokens[old_w]

    def record_wallet_token_participation(self, wallet: str, mint: str, ts: int) -> None:
        if not wallet or not mint: return
        cutoff = ts - self.rolling_window_sec
        while self._rolling_events and self._rolling_events[0][0] < cutoff:
            self._evict_one_rolling()
        self._rolling_wallet_tokens.setdefault(wallet, {})[mint] = ts
        self._rolling_events.append((ts, wallet, mint))
        while len(self._rolling_events) > self.max_rolling_events:
            self._evict_one_rolling()

    def get_wallet_96h_token_count(self, wallet: str) -> int:
        cnt = len(self._rolling_wallet_tokens.get(wallet, ()))
        return max(self.cfg.runtime.global_public_bot_min_tokens, cnt) if wallet in self.seed_public_bots else cnt

    def apply_master5_update(self, new_lookup: Dict[str, SyndicateMatch]) -> int:
        added = 0
        for w, match in new_lookup.items():
            if not self.is_global_public_bot(w):
                added += int(w not in self.syndicate_lookup)
                if self.syndicate_lookup.get(w) != match: self._has_unsaved_changes = True
                self.syndicate_lookup[w] = self._dirty_syndicates[w] = match
        return added

    def apply_master1_update(self, new_ruggers: Set[str], new_cabal_wallets: Set[str]) -> int:
        clean = {w for w in new_ruggers if not self.is_global_public_bot(w)}
        b_rug, b_cab = len(self.serial_rugger_wallets), len(self.cabal_wallets)
        self.serial_rugger_wallets.update(clean); self.cabal_wallets.update(new_cabal_wallets)
        self._dirty_serial_ruggers.update(clean); self._dirty_cabal_wallets.update(new_cabal_wallets)
        if (added := len(self.serial_rugger_wallets) - b_rug) > 0 or len(self.cabal_wallets) > b_cab:
            self._has_unsaved_changes = True
        return added

    @property
    def has_unsaved_changes(self) -> bool: return self._has_unsaved_changes

    def mark_snapshot_saved(self) -> None: self._has_unsaved_changes = False

    def export_runtime_snapshot(self) -> Dict[str, Any]:
        return {"schema_version": self.cfg.schema_version, "dev_launch_counts": dict(self._dirty_dev_counts), "syndicate_lookup": {w: [m.syndicate_id, m.role, m.tag] for w, m in self._dirty_syndicates.items()}, "serial_rugger_wallets": sorted(self._dirty_serial_ruggers), "cabal_wallets": sorted(self._dirty_cabal_wallets)}

    def restore_runtime_snapshot(self, snapshot: Optional[Dict[str, Any]]) -> Dict[str, int]:
        if not snapshot or not isinstance(snapshot, dict):
            return {"devs": 0, "syndicate_wallets": 0, "serial_ruggers": 0, "cabal_wallets": 0}
        devs, syn, rug, cab, d = 0, 0, 0, 0, self._mut_devs()
        for dw, cnt in (snapshot.get("dev_launch_counts") or {}).items():
            if (dws := str(dw)) and dws != "UNKNOWN_DEV" and (c := int(cnt)) > 0:
                d[dws] = self._dirty_dev_counts[dws] = max(d.get(dws, 0), c); devs += 1
        for ws_raw, info in (snapshot.get("syndicate_lookup") or {}).items():
            if (ws := str(ws_raw)) and not self.is_global_public_bot(ws) and isinstance(info, list) and len(info) >= 3:
                self.syndicate_lookup[ws] = self._dirty_syndicates[ws] = SyndicateMatch(ws, str(info[0]), str(info[1]), str(info[2])); syn += 1
        for w in snapshot.get("serial_rugger_wallets") or []:
            if (ws := str(w)) and not self.is_global_public_bot(ws):
                self.serial_rugger_wallets.add(ws); self._dirty_serial_ruggers.add(ws); rug += 1
        for w in snapshot.get("cabal_wallets") or []:
            if ws := str(w):
                self.cabal_wallets.add(ws); self._dirty_cabal_wallets.add(ws); cab += 1
        self._has_unsaved_changes = False
        return {"devs": devs, "syndicate_wallets": syn, "serial_ruggers": rug, "cabal_wallets": cab}

    def stats(self) -> Dict[str, Any]:
        vals = self.syndicate_lookup.values()
        return {"known_devs": len(self.dev_launch_counts), "syndicate_wallets_total": len(self.syndicate_lookup), "blacklist_burner_wallets": sum(1 for m in vals if m.tag == "BLACKLIST_BURNER_RUG_EMPIRE"), "whitelist_mm_wallets": sum(1 for m in vals if m.tag == "CONDITIONAL_WHITELIST_MM_SYNDICATE"), "serial_rugger_wallets": len(self.serial_rugger_wallets), "cabal_wallets_total": len(self.cabal_wallets), "global_public_bots": len(self.seed_public_bots)}
