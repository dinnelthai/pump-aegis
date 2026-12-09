"""Live trading configuration (`config/live.toml`) with `${ENV}` interpolation and endpoint validation."""
from __future__ import annotations
from dataclasses import dataclass, field, make_dataclass
import os
from pathlib import Path
import re
import tomllib
from typing import Any, Dict, List, Optional, Tuple
from pump_aegis.chain.constants import DEFAULT_HELIUS_TIP_ACCOUNTS, DEFAULT_JITO_TIP_ACCOUNTS
_ENV_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
VALID_MODES = ("shadow", "dryrun", "canary", "live")
DEFAULT_JITO_TIP_FLOOR_URL = "https://bundles.jito.wtf/api/v1/bundles/tip_floor"

def load_dotenv(path: str | Path = ".env") -> None:
    if (p := Path(path)).exists():
        for raw in p.read_text(encoding="utf-8").splitlines():
            if (line := raw.strip()) and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip().removeprefix("export ").strip(), v.strip().strip('"').strip("'"))

def _interp(obj: Any) -> Any:
    if isinstance(obj, str) and _ENV_RE.search(obj):
        vals = [os.environ.get(m.group(1), "") for m in _ENV_RE.finditer(obj)]
        return "" if not all(vals) else _ENV_RE.sub(lambda m: os.environ.get(m.group(1), ""), obj)
    return [_interp(x) for x in obj] if isinstance(obj, list) else ({k: _interp(v) for k, v in obj.items()} if isinstance(obj, dict) else obj)

def _unresolved(url: str) -> bool: return (not url) or url.endswith("=") or "//:" in url or "{key}" in url

def _expand_key_urls(base_url: str, extra_urls: Any, api_keys_env: str, url_template: str) -> List[str]:
    out: List[str] = []
    seen: set[str] = set()
    def _add(u: str) -> None:
        u = u.strip()
        if u and not _unresolved(u) and u not in seen:
            seen.add(u)
            out.append(u)
    if api_keys_env and url_template:
        raw_keys = os.environ.get(api_keys_env, "")
        for part in raw_keys.split(","):
            k = part.strip().strip("/")
            if k:
                _add(url_template.replace("{key}", k))
    if isinstance(extra_urls, (list, tuple)):
        for u in extra_urls:
            if isinstance(u, str):
                _add(u)
    if base_url:
        _add(base_url)
    return out

RpcEndpointCfg = make_dataclass("RpcEndpointCfg", (("name", str), ("http_url", str), ("read", bool, True), ("send", bool, True), ("enabled", bool, True), ("api_keys_env", str, ""), ("url_template", str, "")))
StreamSourceCfg = make_dataclass("StreamSourceCfg", (("name", str), ("kind", str), ("url", str), ("x_token", str, ""), ("enabled", bool, True), ("commitment", str, ""), ("urls", List[str], field(default_factory=list)), ("api_keys_env", str, ""), ("url_template", str, ""), ("rate_limit_cooldown_sec", float, 3600.0), ("max_messages_per_key", int, 0)))
SenderCfg = make_dataclass("SenderCfg", (("name", str), ("kind", str), ("url", str), ("enabled", bool, True), ("requires_tip", bool, False)))
StreamCfg = make_dataclass("StreamCfg", (("commitment", str, "processed"), ("dedup_capacity", int, 50_000), ("stall_gap_sec", float, 2.0), ("require_observed_create", bool, True), ("block_entries_after_gap", bool, True)))
SenderSettings = make_dataclass("SenderSettings", (("tip_accounts", Tuple[str, ...], DEFAULT_JITO_TIP_ACCOUNTS), ("helius_tip_accounts", Tuple[str, ...], DEFAULT_HELIUS_TIP_ACCOUNTS), ("buy_tip_lamports", int, 100_000), ("sell_tip_lamports", int, 100_000), ("min_tip_per_sender_lamports", int, 100_000), ("urgent_tip_multiplier", float, 5.0), ("max_tip_bps_of_order", int, 0), ("private_sender_only", bool, False), ("rebroadcast_interval_ms", int, 400), ("buy_confirm_timeout_sec", float, 2.0), ("buy_max_rebroadcasts", int, 1), ("confirm_timeout_sec", float, 30.0), ("confirm_poll_ms", int, 150), ("confirm_commitment", str, "confirmed"), ("dynamic_tip_enabled", bool, True), ("tip_floor_url", str, DEFAULT_JITO_TIP_FLOOR_URL), ("tip_floor_refresh_sec", float, 10.0), ("min_dynamic_tip_lamports", int, 25_000), ("keepalive_interval_sec", float, 15.0)))
<<<<<<< HEAD
ExecutionCfg = make_dataclass("ExecutionCfg", (("buy_compute_unit_limit", int, 140_000), ("sell_compute_unit_limit", int, 120_000), ("amm_sell_compute_unit_limit", int, 220_000), ("buy_priority_fee_lamports", int, 100_000), ("default_total_fee_bps", int, 125), ("max_allowed_fee_bps", int, 250), ("reject_cashback_coins", bool, True), ("reject_mayhem_coins", bool, True), ("unwrap_wsol_after_amm_sell", bool, True), ("allow_gpa_pool_fallback", bool, False), ("moonbag_poll_sec", float, 1.0), ("max_sell_attempts", int, 6), ("wallet_balance_refresh_sec", float, 10.0), ("ghost_reconcile_interval_sec", float, 15.0), ("ghost_auto_flatten", bool, True), ("ghost_post_expire_check_sec", float, 8.0), ("pre_buy_holder_check", bool, True), ("pre_buy_holder_check_async_post_fill", bool, False), ("pre_buy_closed_ledger_bypass", bool, True), ("pre_buy_ledger_tol_pct", float, 0.5), ("pre_buy_max_top10_pct", float, 45.0), ("pre_buy_stealth_min_pct", float, 4.0), ("pre_buy_holder_check_timeout_sec", float, 1.0), ("amm_prewarm_curve_pct", float, 95.0), ("blind_derive_amm_fallback", bool, True), ("max_negative_buy_slippage_pct", float, 0.0), ("max_entry_chase_pct", float, 0.0), ("live_s1_s2_curve_min_pct", float, 0.0), ("live_s1_s2_curve_max_pct", float, 100.0), ("allowed_branches", Tuple[str, ...], ()), ("cohort_exit_enabled", bool, False), ("cohort_min_whale_sol", float, 1.0), ("cohort_min_whale_supply_pct", float, 0.0), ("cohort_offload_exit_ratio", float, 0.20), ("cohort_outer_offload_exit_ratio", float, 0.25), ("cohort_derisk_gain_pct", float, 0.60), ("cohort_derisk_sell_fraction", float, 0.60), ("cohort_catastrophe_sl_pct", float, 0.18)))
=======
ExecutionCfg = make_dataclass("ExecutionCfg", (("buy_compute_unit_limit", int, 140_000), ("sell_compute_unit_limit", int, 120_000), ("amm_sell_compute_unit_limit", int, 220_000), ("buy_priority_fee_lamports", int, 100_000), ("default_total_fee_bps", int, 125), ("max_allowed_fee_bps", int, 250), ("reject_cashback_coins", bool, True), ("reject_mayhem_coins", bool, True), ("unwrap_wsol_after_amm_sell", bool, True), ("allow_gpa_pool_fallback", bool, False), ("moonbag_poll_sec", float, 1.0), ("max_sell_attempts", int, 6), ("wallet_balance_refresh_sec", float, 10.0), ("idle_wallet_balance_refresh_sec", float, 60.0), ("ghost_reconcile_interval_sec", float, 15.0), ("idle_ghost_reconcile_interval_sec", float, 600.0), ("ghost_active_window_sec", float, 120.0), ("ghost_auto_flatten", bool, True), ("ghost_post_expire_check_sec", float, 8.0), ("pre_buy_holder_check", bool, True), ("pre_buy_closed_ledger_bypass", bool, True), ("pre_buy_ledger_tol_pct", float, 0.5), ("pre_buy_max_top10_pct", float, 45.0), ("pre_buy_stealth_min_pct", float, 4.0), ("pre_buy_holder_check_timeout_sec", float, 1.0), ("amm_prewarm_curve_pct", float, 95.0), ("blind_derive_amm_fallback", bool, True), ("max_negative_buy_slippage_pct", float, 0.0), ("max_entry_chase_pct", float, 0.0), ("live_s1_s2_curve_min_pct", float, 0.0), ("live_s1_s2_curve_max_pct", float, 100.0), ("allowed_branches", Tuple[str, ...], ()), ("cohort_exit_enabled", bool, False), ("cohort_min_whale_sol", float, 1.0), ("cohort_offload_exit_ratio", float, 0.20), ("cohort_outer_offload_exit_ratio", float, 0.25), ("cohort_derisk_gain_pct", float, 0.60), ("cohort_derisk_sell_fraction", float, 0.60), ("cohort_catastrophe_sl_pct", float, 0.18)))
>>>>>>> 233a521d822082da970cdfe2ed1de79ec4bff4fa
RiskCfg = make_dataclass("RiskCfg", (("order_sol", float, 0.1), ("structure_size_multipliers", Dict[str, float], field(default_factory=lambda: {"S1": 0.8, "S2": 1.2, "S3": 0.6})), ("allowed_structures", Tuple[str, ...], ("S1", "S2")), ("canary_max_order_sol", float, 0.2), ("max_order_sol", float, 1.0), ("max_concurrent_positions", int, 3), ("max_total_exposure_sol", float, 1.0), ("daily_loss_limit_sol", float, 1.0), ("max_consecutive_losses", int, 5), ("consecutive_loss_cooldown_sec", int, 1800), ("min_wallet_reserve_sol", float, 0.05), ("max_entries_per_hour", int, 30), ("kill_switch_file", str, "runtime_data/KILL_SWITCH")))
AlertsCfg = make_dataclass("AlertsCfg", (("telegram_enabled", bool, False), ("notify_fills", bool, True), ("notify_errors", bool, True), ("notify_risk", bool, True)))

@dataclass
class LiveConfig:
    run_mode: str = "shadow"; keypair_path: str = ""; private_key_env: str = "PUMP_AEGIS_PRIVATE_KEY"; sqlite_path: str = "runtime_data/pump_aegis.db"
    rpc_endpoints: List[Any] = field(default_factory=list); stream_sources: List[Any] = field(default_factory=list); senders: List[Any] = field(default_factory=list)
    stream: Any = field(default_factory=StreamCfg); sender: Any = field(default_factory=SenderSettings); execution: Any = field(default_factory=ExecutionCfg)
    risk: Any = field(default_factory=RiskCfg); alerts: Any = field(default_factory=AlertsCfg); source_path: str = ""
    @property
    def active_rpc_endpoints(self) -> List[Any]: return [e for e in self.rpc_endpoints if e.enabled and not _unresolved(e.http_url)]
    @property
    def active_stream_sources(self) -> List[Any]:
        return [s for s in self.stream_sources if s.enabled and (not _unresolved(s.url) or any(not _unresolved(u) for u in getattr(s, "urls", ())))]
    @property
    def active_senders(self) -> List[Any]: return [s for s in self.senders if s.enabled and not _unresolved(s.url)]
    def validate(self) -> List[str]:
        p: List[str] = []
        if self.run_mode not in VALID_MODES: p.append(f"run_mode must be one of {VALID_MODES}")
        if not self.active_stream_sources: p.append("no enabled stream source with a resolved url")
        if self.run_mode != "shadow":
            if not self.active_rpc_endpoints: p.append("no enabled rpc endpoint with a resolved http_url")
            if self.run_mode in ("canary", "live") and not (self.active_senders or any(e.send for e in self.active_rpc_endpoints)): p.append("no sender / send-capable rpc endpoint configured")
            if not (self.keypair_path or os.environ.get(self.private_key_env, "")): p.append("wallet not configured (wallet.keypair_path or private key env)")
        if self.risk.order_sol <= 0 or self.risk.order_sol > self.risk.max_order_sol: p.append("risk.order_sol must be in (0, risk.max_order_sol]")
        return p
_sec = lambda raw, key: v if isinstance((v := raw.get(key, {})), dict) else {}
_fill = lambda cls, data: cls(**{k: (tuple(v) if isinstance(v, list) and k in {"tip_accounts", "helius_tip_accounts", "allowed_structures", "allowed_branches"} else v) for k, v in data.items() if k in cls.__dataclass_fields__})

def load_live_config(path: str | Path | None = None, dotenv_path: str | Path = ".env") -> LiveConfig:
    load_dotenv(dotenv_path)
    root = Path(__file__).resolve().parents[2]
    candidates = [Path(path)] if path else [root / "config" / "live.toml", root / "config" / "live.example.toml"]
    if (cfg_path := next((c for c in candidates if c.exists()), None)) is None:
        raise FileNotFoundError(f"live config not found: {[str(c) for c in candidates]}")
    raw = _interp(tomllib.loads(cfg_path.read_text(encoding="utf-8")))
    mode, wallet, persist = _sec(raw, "mode"), _sec(raw, "wallet"), _sec(raw, "persistence")
    rpc_endpoints: List[Any] = []
    for e in raw.get("rpc_endpoints", []):
        ep = _fill(RpcEndpointCfg, e)
        expanded = _expand_key_urls(ep.http_url, None, ep.api_keys_env, ep.url_template)
        if len(expanded) > 1:
            for idx, u in enumerate(expanded, 1):
                rpc_endpoints.append(RpcEndpointCfg(name=f"{ep.name}-{idx}", http_url=u, read=ep.read, send=ep.send, enabled=ep.enabled))
        else:
            if expanded:
                ep.http_url = expanded[0]
            rpc_endpoints.append(ep)
    stream_sources: List[Any] = []
    for e in raw.get("stream_sources", []):
        ss = _fill(StreamSourceCfg, e)
        expanded = _expand_key_urls(ss.url, ss.urls, ss.api_keys_env, ss.url_template)
        ss.urls = expanded
        if expanded and _unresolved(ss.url):
            ss.url = expanded[0]
        stream_sources.append(ss)
    cfg = LiveConfig(
        run_mode=str(os.environ.get("PUMP_AEGIS_MODE") or mode.get("run_mode", "shadow")).lower(),
        keypair_path=str(wallet.get("keypair_path", "")), private_key_env=str(wallet.get("private_key_env", "PUMP_AEGIS_PRIVATE_KEY")),
        sqlite_path=str(persist.get("sqlite_path", "runtime_data/pump_aegis.db")),
        rpc_endpoints=rpc_endpoints,
        stream_sources=stream_sources,
        senders=[_fill(SenderCfg, e) for e in raw.get("senders", [])],
        stream=_fill(StreamCfg, _sec(raw, "stream")), sender=_fill(SenderSettings, _sec(raw, "sender")),
        execution=_fill(ExecutionCfg, _sec(raw, "execution")), risk=_fill(RiskCfg, _sec(raw, "risk")),
        alerts=_fill(AlertsCfg, _sec(raw, "alerts")), source_path=str(cfg_path),
    )
    cfg.sender.tip_accounts = cfg.sender.tip_accounts or DEFAULT_JITO_TIP_ACCOUNTS
    cfg.sender.helius_tip_accounts = cfg.sender.helius_tip_accounts or DEFAULT_HELIUS_TIP_ACCOUNTS
    return cfg

def redact_url(url: str) -> str:
    s = re.sub(r'((?:api[-_]?key|token)=)[^&\s"\x27)]+', r'\1***', url, flags=re.I)
    s = re.sub(r'(/solana/(?:mainnet|devnet|testnet)/)[^/?\s"\x27)]+', r'\1***', s, flags=re.I)
    return re.sub(r'/([A-Za-z0-9_\-]{24,})(?=/|\?|\s|"|\x27|\)|$)', '/***', s)

def find_sender_tip_requirement(cfg: LiveConfig) -> bool: return any(s.requires_tip or s.kind in ("jito", "helius_sender") for s in cfg.active_senders)

def optional_str(v: Optional[str]) -> str: return v or ""
