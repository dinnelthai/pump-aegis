"""In-memory O(1) Wallet Reputation & Syndicate Intelligence Index (L1 + L1b Master 5 + L3 Master 1)."""

from __future__ import annotations

from collections import deque
from pathlib import Path
from typing import Any, Deque, Dict, Optional, Set, Tuple

import orjson
import polars as pl

from pump_aegis.config import StrategyConfig
from pump_aegis.models import SyndicateMatch


class ReputationStore:
    """Thread-safe / single-loop O(1) lookup store seeded Day-0 and hot-updated by L6 GraphUpdater."""

    def __init__(self, cfg: StrategyConfig) -> None:
        self.cfg = cfg
        # L1: Dev historical launch counter
        self.dev_launch_counts: Dict[str, int] = {}
        # L1b: Master 5 wallet -> SyndicateMatch (BLACKLIST_BURNER_RUG_EMPIRE | CONDITIONAL_WHITELIST_MM_SYNDICATE | GRAYLIST_ROTATION_CLUSTER)
        self.syndicate_lookup: Dict[str, SyndicateMatch] = {}
        # L3: Master 1 SERIAL_RUGGER wallets (excluding global public bots)
        self.serial_rugger_wallets: Set[str] = set()
        # Master 1 all cabal wallets (for live_purity_score & cabal_hold_pct)
        self.cabal_wallets: Set[str] = set()
        # Global public high-frequency sniper/copy bots (>=120 tokens in rolling 96h window)
        self.seed_public_bots: Set[str] = set()
        self._rolling_wallet_tokens: Dict[str, Dict[str, int]] = {}
        self._rolling_events: Deque[Tuple[int, str, str]] = deque()
        self.rolling_window_sec: int = 96 * 3600

    @classmethod
    def from_seed_dir(
        cls,
        cfg: StrategyConfig,
        seed_dir: str | Path | None = None,
        load_dev_history: bool = True,
    ) -> "ReputationStore":
        repo_root = Path(__file__).resolve().parents[3]
        sdir = Path(seed_dir) if seed_dir else repo_root / "seed_data"
        store = cls(cfg)

        # 1. Load Master 5 Burner Syndicate Watchlist JSON
        wl_path = sdir / "burner_syndicate_watchlist.json"
        if wl_path.exists():
            wl_data = orjson.loads(wl_path.read_bytes())
            for wallet, info in wl_data.get("wallet_lookup", {}).items():
                if isinstance(info, list) and len(info) >= 3:
                    store.syndicate_lookup[str(wallet)] = SyndicateMatch(
                        wallet=str(wallet),
                        syndicate_id=str(info[0]),
                        role=str(info[1]),
                        tag=str(info[2]),
                    )

        # 2. Load Day-0 Dev Launch History & Global Public Bots (if present)
        dev_path = sdir / "dev_launch_history.json"
        if load_dev_history and dev_path.exists():
            dev_data = orjson.loads(dev_path.read_bytes())
            for dev_w, cnt in dev_data.get("dev_launch_counts", {}).items():
                store.dev_launch_counts[str(dev_w)] = int(cnt)
            for bot_w, cnt in dev_data.get("global_public_bots", {}).items():
                if int(cnt) >= cfg.runtime.global_public_bot_min_tokens:
                    store.seed_public_bots.add(str(bot_w))

        for router_w in cfg.denylist.known_public_routers:
            store.seed_public_bots.add(router_w)

        # 3. Load Master 1 Non-Default Gas Cabal Tags Parquet
        m1_path = sdir / "master_1_wallet_cabal_tags.parquet"
        if m1_path.exists():
            m1_df = pl.read_parquet(m1_path)
            if m1_df.height > 0:
                store.cabal_wallets = set(m1_df["wallet"].to_list())
                min_pub = cfg.runtime.global_public_bot_min_tokens
                if "wallet_tokens_traded" in m1_df.columns:
                    pub_from_m1 = m1_df.filter(pl.col("wallet_tokens_traded") >= min_pub)["wallet"].to_list()
                    store.seed_public_bots.update(str(w) for w in pub_from_m1)
                rug_df = m1_df.filter(pl.col("cabal_tag") == "SERIAL_RUGGER")
                for w in rug_df["wallet"].to_list():
                    ws = str(w)
                    if ws not in store.seed_public_bots:
                        store.serial_rugger_wallets.add(ws)

        return store

    def get_dev_prior_launches(self, dev_wallet: str) -> int:
        if not dev_wallet or dev_wallet == "UNKNOWN_DEV":
            return 0
        return self.dev_launch_counts.get(dev_wallet, 0)

    def register_new_genesis_dev(self, dev_wallet: str) -> int:
        """Return strictly prior launch count for `dev_wallet`, then increment for subsequent pools."""
        if not dev_wallet or dev_wallet == "UNKNOWN_DEV":
            return 0
        prior = self.dev_launch_counts.get(dev_wallet, 0)
        self.dev_launch_counts[dev_wallet] = prior + 1
        return prior

    def lookup_syndicate(self, wallet: str) -> Optional[SyndicateMatch]:
        if not wallet or self.is_global_public_bot(wallet):
            return None
        return self.syndicate_lookup.get(wallet)

    def is_blacklist_burner_bridge(self, wallet: str) -> bool:
        m = self.lookup_syndicate(wallet)
        return m is not None and m.tag == "BLACKLIST_BURNER_RUG_EMPIRE"

    def is_serial_rugger(self, wallet: str) -> bool:
        if not wallet or self.is_global_public_bot(wallet):
            return False
        return wallet in self.serial_rugger_wallets

    def is_cabal_wallet(self, wallet: str) -> bool:
        if not wallet:
            return False
        return wallet in self.cabal_wallets

    def is_global_public_bot(self, wallet: str) -> bool:
        if not wallet:
            return False
        if wallet in self.seed_public_bots:
            return True
        tok_map = self._rolling_wallet_tokens.get(wallet)
        return tok_map is not None and len(tok_map) >= self.cfg.runtime.global_public_bot_min_tokens

    def record_wallet_token_participation(self, wallet: str, mint: str, ts: int) -> None:
        """Maintain rolling 96h distinct-token count per wallet to auto-quarantine market-wide sniper routers."""
        if not wallet or not mint:
            return
        cutoff = ts - self.rolling_window_sec
        while self._rolling_events and self._rolling_events[0][0] < cutoff:
            old_ts, old_w, old_m = self._rolling_events.popleft()
            w_dict = self._rolling_wallet_tokens.get(old_w)
            if w_dict is not None and w_dict.get(old_m) == old_ts:
                del w_dict[old_m]
                if not w_dict:
                    del self._rolling_wallet_tokens[old_w]

        w_map = self._rolling_wallet_tokens.setdefault(wallet, {})
        w_map[mint] = ts
        self._rolling_events.append((ts, wallet, mint))

    def get_wallet_96h_token_count(self, wallet: str) -> int:
        if wallet in self.seed_public_bots:
            return max(
                self.cfg.runtime.global_public_bot_min_tokens,
                len(self._rolling_wallet_tokens.get(wallet, {})),
            )
        return len(self._rolling_wallet_tokens.get(wallet, {}))

    def apply_master5_update(self, new_lookup: Dict[str, SyndicateMatch]) -> int:
        """Hot-merge newly discovered Master 5 syndicates into the O(1) dictionary."""
        added = 0
        for w, match in new_lookup.items():
            if self.is_global_public_bot(w):
                continue
            if w not in self.syndicate_lookup:
                added += 1
            self.syndicate_lookup[w] = match
        return added

    def apply_master1_update(self, new_ruggers: Set[str], new_cabal_wallets: Set[str]) -> int:
        """Hot-merge newly clustered Master 1 synchronous non-default gas SERIAL_RUGGER wallets."""
        clean_ruggers = {w for w in new_ruggers if not self.is_global_public_bot(w)}
        before = len(self.serial_rugger_wallets)
        self.serial_rugger_wallets.update(clean_ruggers)
        self.cabal_wallets.update(new_cabal_wallets)
        return len(self.serial_rugger_wallets) - before

    def stats(self) -> Dict[str, Any]:
        bl_cnt = sum(1 for m in self.syndicate_lookup.values() if m.tag == "BLACKLIST_BURNER_RUG_EMPIRE")
        mm_cnt = sum(1 for m in self.syndicate_lookup.values() if m.tag == "CONDITIONAL_WHITELIST_MM_SYNDICATE")
        return {
            "known_devs": len(self.dev_launch_counts),
            "syndicate_wallets_total": len(self.syndicate_lookup),
            "blacklist_burner_wallets": bl_cnt,
            "whitelist_mm_wallets": mm_cnt,
            "serial_rugger_wallets": len(self.serial_rugger_wallets),
            "cabal_wallets_total": len(self.cabal_wallets),
            "global_public_bots": len(self.seed_public_bots),
        }
