"""Live trading configuration (`config/live.toml`): RPC / stream / sender endpoints, wallet, risk & execution.

* Any value may reference environment variables as ``${VAR}`` (a local ``.env`` file is auto-loaded).
* Endpoints are plain lists, so any RPC provider combination works (Helius, Triton, QuickNode, Alchemy, ...).
"""

from __future__ import annotations

from dataclasses import dataclass, field
import os
from pathlib import Path
import re
import tomllib
from typing import Any, Dict, List, Optional, Tuple

from pump_aegis.chain.constants import DEFAULT_HELIUS_TIP_ACCOUNTS, DEFAULT_JITO_TIP_ACCOUNTS

_ENV_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
VALID_MODES = ("shadow", "dryrun", "canary", "live")


def load_dotenv(path: str | Path = ".env") -> None:
    p = Path(path)
    if not p.exists():
        return
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip().removeprefix("export ").strip()
        v = v.strip().strip('"').strip("'")
        os.environ.setdefault(k, v)


def _interp(obj: Any) -> Any:
    if isinstance(obj, str):
        if _ENV_RE.search(obj):
            missing = False

            def _sub(m: re.Match[str]) -> str:
                nonlocal missing
                val = os.environ.get(m.group(1), "")
                if not val:
                    missing = True
                return val

            res = _ENV_RE.sub(_sub, obj)
            return "" if missing else res
        return obj
    if isinstance(obj, list):
        return [_interp(x) for x in obj]
    if isinstance(obj, dict):
        return {k: _interp(v) for k, v in obj.items()}
    return obj


def _unresolved(url: str) -> bool:
    """True when env interpolation left an empty/malformed url (e.g. `...api-key=`)."""
    return (not url) or url.endswith("=") or "//:" in url


@dataclass
class RpcEndpointCfg:
    name: str
    http_url: str
    read: bool = True
    send: bool = True
    enabled: bool = True


@dataclass
class StreamSourceCfg:
    name: str
    kind: str  # ws_logs | helius_tx | yellowstone
    url: str
    x_token: str = ""
    enabled: bool = True
    commitment: str = ""


@dataclass
class SenderCfg:
    name: str
    kind: str  # rpc | jito | helius_sender | custom
    url: str
    enabled: bool = True
    requires_tip: bool = False


@dataclass
class StreamCfg:
    commitment: str = "processed"
    dedup_capacity: int = 50_000
    stall_gap_sec: float = 2.0
    require_observed_create: bool = True
    block_entries_after_gap: bool = True


@dataclass
class SenderSettings:
    tip_accounts: Tuple[str, ...] = DEFAULT_JITO_TIP_ACCOUNTS
    helius_tip_accounts: Tuple[str, ...] = DEFAULT_HELIUS_TIP_ACCOUNTS
    buy_tip_lamports: int = 100_000
    sell_tip_lamports: int = 100_000
    min_tip_per_sender_lamports: int = 100_000
    urgent_tip_multiplier: float = 5.0
    max_tip_bps_of_order: int = 0
    private_sender_only: bool = False
    rebroadcast_interval_ms: int = 400
    buy_confirm_timeout_sec: float = 2.0
    buy_max_rebroadcasts: int = 1
    confirm_timeout_sec: float = 30.0
    confirm_poll_ms: int = 150
    confirm_commitment: str = "confirmed"


@dataclass
class ExecutionCfg:
    buy_compute_unit_limit: int = 140_000
    sell_compute_unit_limit: int = 120_000
    amm_sell_compute_unit_limit: int = 220_000
    buy_priority_fee_lamports: int = 100_000
    default_total_fee_bps: int = 125
    max_allowed_fee_bps: int = 250
    reject_cashback_coins: bool = True
    reject_mayhem_coins: bool = True
    unwrap_wsol_after_amm_sell: bool = True
    allow_gpa_pool_fallback: bool = False
    moonbag_poll_sec: float = 1.0
    max_sell_attempts: int = 6
    wallet_balance_refresh_sec: float = 10.0
    ghost_reconcile_interval_sec: float = 15.0
    ghost_auto_flatten: bool = True
    ghost_post_expire_check_sec: float = 8.0
    pre_buy_holder_check: bool = True
    pre_buy_max_top10_pct: float = 45.0
    pre_buy_stealth_min_pct: float = 4.0
    pre_buy_holder_check_timeout_sec: float = 1.0
    # Live/Shadow execution alpha guards calibrated on real VPS stream forensics:
    # - Abort pending buys if price already broke down > 1.2% below signal price (0% win rate falling-knife filter)
    # - Cap positive chase slippage override (0.0 = use strategy profile default; e.g. 0.05 = +5% max chase)
    # - Optional inner-curve sweet-spot band for S1/S2 entries (0..100 = disabled by default for unit tests)
    max_negative_buy_slippage_pct: float = 0.0
    max_entry_chase_pct: float = 0.0
    live_s1_s2_curve_min_pct: float = 0.0
    live_s1_s2_curve_max_pct: float = 100.0
    # 47k-token empirically validated Cohort-Driven Inner->Outer Pipeline:
    allowed_branches: Tuple[str, ...] = ()
    cohort_exit_enabled: bool = False
    cohort_min_whale_sol: float = 1.0
    cohort_offload_exit_ratio: float = 0.20
    cohort_outer_offload_exit_ratio: float = 0.25
    cohort_derisk_gain_pct: float = 0.60
    cohort_derisk_sell_fraction: float = 0.60
    cohort_catastrophe_sl_pct: float = 0.18


@dataclass
class RiskCfg:
    order_sol: float = 0.1
    structure_size_multipliers: Dict[str, float] = field(default_factory=lambda: {"S1": 0.8, "S2": 1.2, "S3": 0.6})
    allowed_structures: Tuple[str, ...] = ("S1", "S2")
    canary_max_order_sol: float = 0.2
    max_order_sol: float = 1.0
    max_concurrent_positions: int = 3
    max_total_exposure_sol: float = 1.0
    daily_loss_limit_sol: float = 1.0
    max_consecutive_losses: int = 5
    consecutive_loss_cooldown_sec: int = 1800
    min_wallet_reserve_sol: float = 0.05
    max_entries_per_hour: int = 30
    kill_switch_file: str = "runtime_data/KILL_SWITCH"


@dataclass
class AlertsCfg:
    telegram_enabled: bool = False
    notify_fills: bool = True
    notify_errors: bool = True
    notify_risk: bool = True


@dataclass
class LiveConfig:
    run_mode: str = "shadow"
    keypair_path: str = ""
    private_key_env: str = "PUMP_AEGIS_PRIVATE_KEY"
    sqlite_path: str = "runtime_data/pump_aegis.db"
    rpc_endpoints: List[RpcEndpointCfg] = field(default_factory=list)
    stream_sources: List[StreamSourceCfg] = field(default_factory=list)
    senders: List[SenderCfg] = field(default_factory=list)
    stream: StreamCfg = field(default_factory=StreamCfg)
    sender: SenderSettings = field(default_factory=SenderSettings)
    execution: ExecutionCfg = field(default_factory=ExecutionCfg)
    risk: RiskCfg = field(default_factory=RiskCfg)
    alerts: AlertsCfg = field(default_factory=AlertsCfg)
    source_path: str = ""

    # ------------------------------------------------------------------
    @property
    def active_rpc_endpoints(self) -> List[RpcEndpointCfg]:
        return [e for e in self.rpc_endpoints if e.enabled and not _unresolved(e.http_url)]

    @property
    def active_stream_sources(self) -> List[StreamSourceCfg]:
        return [s for s in self.stream_sources if s.enabled and not _unresolved(s.url)]

    @property
    def active_senders(self) -> List[SenderCfg]:
        return [s for s in self.senders if s.enabled and not _unresolved(s.url)]

    def validate(self) -> List[str]:
        problems: List[str] = []
        if self.run_mode not in VALID_MODES:
            problems.append(f"run_mode must be one of {VALID_MODES}")
        if not self.active_stream_sources:
            problems.append("no enabled stream source with a resolved url")
        if self.run_mode != "shadow":
            if not self.active_rpc_endpoints:
                problems.append("no enabled rpc endpoint with a resolved http_url")
            if self.run_mode in ("canary", "live") and not (
                self.active_senders or any(e.send for e in self.active_rpc_endpoints)
            ):
                problems.append("no sender / send-capable rpc endpoint configured")
            if not (self.keypair_path or os.environ.get(self.private_key_env, "")):
                problems.append("wallet not configured (wallet.keypair_path or private key env)")
        r = self.risk
        if r.order_sol <= 0 or r.order_sol > r.max_order_sol:
            problems.append("risk.order_sol must be in (0, risk.max_order_sol]")
        return problems


def _sec(raw: Dict[str, Any], key: str) -> Dict[str, Any]:
    v = raw.get(key, {})
    return v if isinstance(v, dict) else {}


def _fill(cls: Any, data: Dict[str, Any]) -> Any:
    known = set(cls.__dataclass_fields__.keys())
    kwargs = {}
    for k, v in data.items():
        if k not in known:
            continue
        if isinstance(v, list) and k in ("tip_accounts", "helius_tip_accounts", "allowed_structures", "allowed_branches"):
            v = tuple(v)
        kwargs[k] = v
    return cls(**kwargs)


def load_live_config(path: str | Path | None = None, dotenv_path: str | Path = ".env") -> LiveConfig:
    load_dotenv(dotenv_path)
    repo_root = Path(__file__).resolve().parents[2]
    candidates = [Path(path)] if path else [repo_root / "config" / "live.toml", repo_root / "config" / "live.example.toml"]
    cfg_path = next((p for p in candidates if p.exists()), None)
    if cfg_path is None:
        raise FileNotFoundError(f"live config not found: {[str(c) for c in candidates]}")
    raw = _interp(tomllib.loads(cfg_path.read_text(encoding="utf-8")))

    mode = _sec(raw, "mode")
    wallet = _sec(raw, "wallet")
    persist = _sec(raw, "persistence")
    cfg = LiveConfig(
        run_mode=str(os.environ.get("PUMP_AEGIS_MODE") or mode.get("run_mode", "shadow")).lower(),
        keypair_path=str(wallet.get("keypair_path", "")),
        private_key_env=str(wallet.get("private_key_env", "PUMP_AEGIS_PRIVATE_KEY")),
        sqlite_path=str(persist.get("sqlite_path", "runtime_data/pump_aegis.db")),
        rpc_endpoints=[_fill(RpcEndpointCfg, e) for e in raw.get("rpc_endpoints", [])],
        stream_sources=[_fill(StreamSourceCfg, e) for e in raw.get("stream_sources", [])],
        senders=[_fill(SenderCfg, e) for e in raw.get("senders", [])],
        stream=_fill(StreamCfg, _sec(raw, "stream")),
        sender=_fill(SenderSettings, _sec(raw, "sender")),
        execution=_fill(ExecutionCfg, _sec(raw, "execution")),
        risk=_fill(RiskCfg, _sec(raw, "risk")),
        alerts=_fill(AlertsCfg, _sec(raw, "alerts")),
        source_path=str(cfg_path),
    )
    if not cfg.sender.tip_accounts:
        cfg.sender.tip_accounts = DEFAULT_JITO_TIP_ACCOUNTS
    if not cfg.sender.helius_tip_accounts:
        cfg.sender.helius_tip_accounts = DEFAULT_HELIUS_TIP_ACCOUNTS
    return cfg


def redact_url(url: str) -> str:
    """Hide api keys / tokens when printing endpoint info or error messages."""
    url = re.sub(r"(api[-_]?key=)[^&\s\"')]+", r"\1***", url, flags=re.I)
    url = re.sub(r"(token=)[^&\s\"')]+", r"\1***", url, flags=re.I)
    return re.sub(r"/([A-Za-z0-9_\-]{24,})(?=/|\?|\s|\"|'|\)|$)", "/***", url)


def find_sender_tip_requirement(cfg: LiveConfig) -> bool:
    return any(s.requires_tip or s.kind in ("jito", "helius_sender") for s in cfg.active_senders)


def optional_str(v: Optional[str]) -> str:
    return v or ""
