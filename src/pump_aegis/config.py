"""Strongly-typed v2.1 strategy configuration, precision constants, and mtime hot-reloader."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import tomllib
from typing import Dict, FrozenSet, Tuple

import orjson

FORBIDDEN_FEATURE_COLUMNS: FrozenSet[str] = frozenset(
    {
        "launch_time",
        "launch_datetime",
        "grad_time_label",
        "is_graduated",
        "grad_slot",
        "grad_tx_idx",
        "future_max_price",
        "future_final_price",
    }
)


def assert_no_leakage_columns(columns: list[str] | Tuple[str, ...]) -> None:
    """Raise ValueError immediately if any forbidden future/label column leaks into live features."""
    leaked = FORBIDDEN_FEATURE_COLUMNS.intersection(columns)
    if leaked:
        raise ValueError(f"[ANTI-LEAKAGE VIOLATION] Forbidden columns in features: {sorted(leaked)}")


@dataclass(frozen=True)
class ProtocolConfig:
    pumpfun_program_id: str
    address_suffix: str
    lamports_per_sol: float
    token_decimals_factor: float
    standard_mint_supply_ui: float
    min_mint_supply_ui: float
    max_mint_supply_ui: float
    virtual_sol_init: float
    virtual_tokens_init_m: float
    real_curve_tokens_init_ui: float
    graduation_sol_benchmark: float
    swap_fee_rate: float
    min_price_update_sol: float
    min_price_update_tokens_ui: float
    inner_min_price_sol_per_m: float
    inner_max_price_sol_per_m: float
    max_single_swap_sol: float
    max_inner_single_tick_jump_ratio: float
    migration_min_tokens_ui: float
    spl_stealth_transfer_min_tokens_ui: float
    reject_mayhem_coins: bool = True


@dataclass(frozen=True)
class RuntimeConfig:
    heartbeat_circuit_breaker_ms: int
    pool_dormant_archive_sec: int
    master5_refresh_interval_sec: int
    master1_refresh_interval_sec: int
    global_public_bot_min_tokens: int
    bot_enabled_structures: Tuple[str, ...]
    human_enabled_structures: Tuple[str, ...]
    max_entries_per_mint: int
    human_s1_branches: Tuple[str, ...] = ("S1_B_CLEAN_WASHOUT",)
    grad_watch_enabled: bool = True
    grad_watch_curve_min: float = 92.0
    grad_watch_curve_max: float = 96.0
    copycat_cooldown_sec: int = 1800


@dataclass(frozen=True)
class GatesConfig:
    l1_max_prior_launches: int
    l1b_max_slot_offset: int
    l1b_min_buy_sol: float
    l2_zero_buy_overage_mult: float
    l2_zero_buy_overage_tokens_ui: float
    l2_zero_buy_min_sell_sol: float
    l3_max_slot_offset: int
    l3_max_early_curve_pct: float
    l3_min_buy_sol: float
    s01_max_slot_offset: int
    s01_min_insider_buy_sol: float
    s01_first_sell_min_sol: float
    l4_min_bundle_supply_pct: float
    l4_bleed_offload_min: float
    l4_bleed_offload_max: float


@dataclass(frozen=True)
class S1Config:
    enabled: bool
    min_valid_swaps: int
    curve_pct_min: float
    curve_pct_max: float
    min_buyer_dispersion: float
    require_above_vwap: bool
    branch_a_wait_sec_min: int
    branch_a_wait_sec_max: int
    branch_a_min_s01_wallets: int
    branch_a_supply_pct_min: float
    branch_a_supply_pct_max: float
    branch_a_max_offload_ratio: float
    branch_b_min_offload_ratio: float
    branch_b_max_unexited_pct: float
    branch_b_min_consec_inflow_slots: int
    min_u10s_buyers: int
    manual_ref_u10s_buyers: int
    min_net10s_sol: float
    branch_a_high_curve_pct: float = 50.0
    branch_a_high_curve_max_supply_pct: float = 38.0
    min_buy_sell_ratio_10s: float = 1.40


@dataclass(frozen=True)
class S2Config:
    enabled: bool
    min_valid_swaps: int
    curve_pct_min: float
    curve_pct_max: float
    zombie_max_elapsed_sec: int
    zombie_min_curve_pct: float
    min_buyer_dispersion: float
    min_organic_buyers: int
    max_s01_unexited_pct: float
    min_u10s_buyers: int
    min_net10s_sol: float
    require_above_vwap: bool
    near_peak_curve_ratio: float
    branch_b_enabled: bool = True
    branch_b_min_vwap_ratio: float = 1.02
    branch_b_min_sec_since_peak: int = 15
    branch_b_max_sec_since_peak: int = 60
    branch_b_min_u10s_buyers: int = 7
    branch_b_min_net10s_sol: float = 2.5
    branch_b_require_zero_insider_sell: bool = True
    high_curve_pct: float = 62.0
    high_curve_max_s01_unexited_pct: float = 10.0
    low_curve_pct: float = 32.0
    low_curve_min_net10s_sol: float = 4.2
    min_buy_sell_ratio_10s: float = 1.60


@dataclass(frozen=True)
class S3Config:
    enabled: bool
    min_valid_swaps: int
    curve_pct_min: float
    curve_pct_max: float
    max_elapsed_sec: int
    min_buyer_dispersion: float
    min_u10s_buyers: int
    min_net10s_sol: float
    require_above_vwap: bool
    near_peak_curve_ratio: float
    max_s01_unexited_pct: float = 12.0
    min_live_purity_score: float = 65.0


@dataclass(frozen=True)
class ExitProfile:
    max_buy_slippage_pct: float
    tp_pct: float
    trail_activate_pct: float
    trail_drawdown_pct: float
    sl_pct: float
    max_hold_sec: int


@dataclass(frozen=True)
class ExitConfig:
    pending_buy_timeout_slots: int
    insider_emergency_exit_on_first_sell: bool
    bifurcation_curve_pct: float
    danger_max_cabal_hold_pct: float
    danger_min_purity_score: float
    healthy_RuleA_min_turnover: float
    healthy_RuleA_min_purity: float
    healthy_RuleB_min_turnover: float
    healthy_RuleB_min_purity: float
    healthy_inner_sell_fraction: float
    healthy_outer_keep_fraction: float
    outer_tp_multiple: float
    outer_peak_drawdown_pct: float
    outer_open_stop_drawdown_pct: float
    timestop_min_gain_pct: float
    emergency_retry_slot_timeout: int
    priority_fee_escalation_lamports: Tuple[int, ...]
    emergency_slippage_escalation_pct: Tuple[float, ...]
    profiles: Dict[str, ExitProfile]
    breakeven_activate_pct: float = 0.18
    breakeven_lock_pct: float = 0.03
    inner_tp1_sell_fraction: float = 0.70
    inner_runner_drawdown_pct: float = 0.22
    inner_runner_min_curve_pct: float = 28.0
    inner_runner_min_u10s_buyers: int = 8


@dataclass(frozen=True)
class Master5GraphConfig:
    max_public_bot_tokens_96h: int
    bundler_min_devs: int
    bundler_max_devs: int
    bundler_min_exclusivity: float
    spl_min_devs: int
    spl_max_devs: int
    spl_min_exclusivity: float
    louvain_split_dev_threshold: int
    louvain_resolution: float


@dataclass(frozen=True)
class Master1GraphConfig:
    min_gas_lamports: int
    min_bucket_wallets: int
    max_bucket_wallets: int
    min_co_tokens: int
    min_co_sync_events: int
    min_cluster_tokens: int
    max_rugger_grad_rate: float
    min_rugger_offload_ratio: float
    louvain_resolution: float


@dataclass(frozen=True)
class DenylistConfig:
    vanity_mev_prefixes: Tuple[str, ...]
    known_migration_authorities: FrozenSet[str]
    ignored_burn_and_fee_receivers: FrozenSet[str]
    default_terminal_gas_lamports: FrozenSet[int]
    known_public_routers: FrozenSet[str]

    def is_mev_bot(self, address: str | None) -> bool:
        if not address:
            return False
        return address.startswith(self.vanity_mev_prefixes)

    def is_default_or_preset_gas(self, gas_lamports: int) -> bool:
        if gas_lamports <= 5000 or gas_lamports in self.default_terminal_gas_lamports:
            return True
        if gas_lamports % 5000 == 0 or (gas_lamports - 5000) % 5000 == 0:
            return True
        return False


@dataclass(frozen=True)
class StrategyConfig:
    schema_version: str
    protocol: ProtocolConfig
    runtime: RuntimeConfig
    gates: GatesConfig
    s1: S1Config
    s2: S2Config
    s3: S3Config
    exit: ExitConfig
    master5_graph: Master5GraphConfig
    master1_graph: Master1GraphConfig
    denylist: DenylistConfig

    @classmethod
    def load(
        cls,
        strategy_toml_path: str | Path | None = None,
        denylist_json_path: str | Path | None = None,
    ) -> "StrategyConfig":
        repo_root = Path(__file__).resolve().parents[2]
        toml_p = Path(strategy_toml_path) if strategy_toml_path else repo_root / "config" / "strategy_v2_1.toml"
        deny_p = Path(denylist_json_path) if denylist_json_path else repo_root / "config" / "mev_and_router_denylist.json"

        raw = tomllib.loads(toml_p.read_text(encoding="utf-8"))
        deny_raw = orjson.loads(deny_p.read_bytes())

        rt = raw["runtime"]
        ex = raw["exit"]
        profiles = {
            k: ExitProfile(**v)
            for k, v in ex["profiles"].items()
        }
        exit_cfg = ExitConfig(
            pending_buy_timeout_slots=int(ex["pending_buy_timeout_slots"]),
            insider_emergency_exit_on_first_sell=bool(ex["insider_emergency_exit_on_first_sell"]),
            bifurcation_curve_pct=float(ex["bifurcation_curve_pct"]),
            danger_max_cabal_hold_pct=float(ex["danger_max_cabal_hold_pct"]),
            danger_min_purity_score=float(ex["danger_min_purity_score"]),
            healthy_RuleA_min_turnover=float(ex["healthy_RuleA_min_turnover"]),
            healthy_RuleA_min_purity=float(ex["healthy_RuleA_min_purity"]),
            healthy_RuleB_min_turnover=float(ex["healthy_RuleB_min_turnover"]),
            healthy_RuleB_min_purity=float(ex["healthy_RuleB_min_purity"]),
            healthy_inner_sell_fraction=float(ex["healthy_inner_sell_fraction"]),
            healthy_outer_keep_fraction=float(ex["healthy_outer_keep_fraction"]),
            outer_tp_multiple=float(ex["outer_tp_multiple"]),
            outer_peak_drawdown_pct=float(ex["outer_peak_drawdown_pct"]),
            outer_open_stop_drawdown_pct=float(ex["outer_open_stop_drawdown_pct"]),
            timestop_min_gain_pct=float(ex["timestop_min_gain_pct"]),
            emergency_retry_slot_timeout=int(ex["emergency_retry_slot_timeout"]),
            priority_fee_escalation_lamports=tuple(int(x) for x in ex["priority_fee_escalation_lamports"]),
            emergency_slippage_escalation_pct=tuple(float(x) for x in ex["emergency_slippage_escalation_pct"]),
            profiles=profiles,
            breakeven_activate_pct=float(ex.get("breakeven_activate_pct", 0.18)),
            breakeven_lock_pct=float(ex.get("breakeven_lock_pct", 0.03)),
            inner_tp1_sell_fraction=float(ex.get("inner_tp1_sell_fraction", 0.70)),
            inner_runner_drawdown_pct=float(ex.get("inner_runner_drawdown_pct", 0.22)),
            inner_runner_min_curve_pct=float(ex.get("inner_runner_min_curve_pct", 28.0)),
            inner_runner_min_u10s_buyers=int(ex.get("inner_runner_min_u10s_buyers", 8)),
        )

        denylist = DenylistConfig(
            vanity_mev_prefixes=tuple(deny_raw.get("vanity_mev_prefixes", [])),
            known_migration_authorities=frozenset(deny_raw.get("known_migration_authorities", [])),
            ignored_burn_and_fee_receivers=frozenset(deny_raw.get("ignored_burn_and_fee_receivers", [])),
            default_terminal_gas_lamports=frozenset(int(x) for x in deny_raw.get("default_terminal_gas_lamports", [])),
            known_public_routers=frozenset(deny_raw.get("known_public_routers", [])),
        )

        return cls(
            schema_version=str(raw.get("schema_version", "2.2.0")),
            protocol=ProtocolConfig(**raw["protocol"]),
            runtime=RuntimeConfig(
                heartbeat_circuit_breaker_ms=int(rt["heartbeat_circuit_breaker_ms"]),
                pool_dormant_archive_sec=int(rt["pool_dormant_archive_sec"]),
                master5_refresh_interval_sec=int(rt["master5_refresh_interval_sec"]),
                master1_refresh_interval_sec=int(rt["master1_refresh_interval_sec"]),
                global_public_bot_min_tokens=int(rt["global_public_bot_min_tokens"]),
                bot_enabled_structures=tuple(rt["bot_enabled_structures"]),
                human_enabled_structures=tuple(rt["human_enabled_structures"]),
                max_entries_per_mint=int(rt["max_entries_per_mint"]),
                human_s1_branches=tuple(rt.get("human_s1_branches", ["S1_B_CLEAN_WASHOUT"])),
                grad_watch_enabled=bool(rt.get("grad_watch_enabled", True)),
                grad_watch_curve_min=float(rt.get("grad_watch_curve_min", 92.0)),
                grad_watch_curve_max=float(rt.get("grad_watch_curve_max", 96.0)),
                copycat_cooldown_sec=int(rt.get("copycat_cooldown_sec", 1800)),
            ),
            gates=GatesConfig(**raw["gates"]),
            s1=S1Config(**raw["structures"]["S1"]),
            s2=S2Config(**raw["structures"]["S2"]),
            s3=S3Config(**raw["structures"]["S3"]),
            exit=exit_cfg,
            master5_graph=Master5GraphConfig(**raw["graph"]["master5"]),
            master1_graph=Master1GraphConfig(**raw["graph"]["master1"]),
            denylist=denylist,
        )


class HotReloadConfigManager:
    """Zero-downtime configuration hot-reloader watching strategy TOML and denylist JSON mtimes."""

    def __init__(
        self,
        strategy_toml_path: str | Path | None = None,
        denylist_json_path: str | Path | None = None,
    ) -> None:
        repo_root = Path(__file__).resolve().parents[2]
        self.toml_path = Path(strategy_toml_path) if strategy_toml_path else repo_root / "config" / "strategy_v2_1.toml"
        self.denylist_path = Path(denylist_json_path) if denylist_json_path else repo_root / "config" / "mev_and_router_denylist.json"
        self._toml_mtime_ns: int = 0
        self._deny_mtime_ns: int = 0
        self._config: StrategyConfig = self._load_fresh()

    def _load_fresh(self) -> StrategyConfig:
        self._toml_mtime_ns = self.toml_path.stat().st_mtime_ns if self.toml_path.exists() else 0
        self._deny_mtime_ns = self.denylist_path.stat().st_mtime_ns if self.denylist_path.exists() else 0
        return StrategyConfig.load(self.toml_path, self.denylist_path)

    @property
    def current(self) -> StrategyConfig:
        return self._config

    def maybe_reload(self) -> bool:
        """Check file mtimes in O(1) and atomically swap StrategyConfig if modified."""
        t_ns = self.toml_path.stat().st_mtime_ns if self.toml_path.exists() else 0
        d_ns = self.denylist_path.stat().st_mtime_ns if self.denylist_path.exists() else 0
        if t_ns != self._toml_mtime_ns or d_ns != self._deny_mtime_ns:
            self._config = self._load_fresh()
            return True
        return False
