"""Operational & quant funnel diagnostics logger (`runtime_data/logs/`)."""

from __future__ import annotations

from collections import Counter
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
import resource
import sys
import time
from typing import Any, Dict, List, Optional

import orjson


def current_rss_mb() -> float:
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1024.0 * 1024.0 if sys.platform == "darwin" else 1024.0), 2)


def attach_rotating_file_logger(log_dir: Path, max_bytes: int = 20 * 1024 * 1024, backups: int = 5) -> Path:
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file, root = log_dir / "pump_aegis.log", logging.getLogger()
    if not any(isinstance(h, RotatingFileHandler) and getattr(h, "baseFilename", "") == str(log_file.resolve()) for h in root.handlers):
        handler = RotatingFileHandler(log_file, maxBytes=max_bytes, backupCount=backups, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s | %(message)s"))
        root.addHandler(handler)
    return log_file


class JsonlRotatingSink:
    def __init__(self, path: Path, max_bytes: int = 25 * 1024 * 1024, backups: int = 3) -> None:
        self.path, self.max_bytes, self.backups, self._writes = path, max_bytes, backups, 0
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, event_type: str, payload: Dict[str, Any]) -> None:
        try:
            self._writes += 1
            if self._writes >= 200:
                self._writes = 0
                if self.path.exists() and self.path.stat().st_size >= self.max_bytes:
                    for idx in range(self.backups - 1, 0, -1):
                        if (src := self.path.with_suffix(f".jsonl.{idx}")).exists(): src.replace(self.path.with_suffix(f".jsonl.{idx + 1}"))
                    self.path.replace(self.path.with_suffix(".jsonl.1"))
            with self.path.open("ab") as fh:
                fh.write(orjson.dumps({"ts": int(time.time()), "event": event_type, **payload}) + b"\n")
        except Exception: pass


class DiagnosticAuditLogger:
    def __init__(self, log_dir: str | Path = "runtime_data/logs") -> None:
        self.log_dir, self.started_ts = Path(log_dir), int(time.time())
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.decisions = JsonlRotatingSink(self.log_dir / "decisions.jsonl", max_bytes=25 * 1024 * 1024)
        self.gates = JsonlRotatingSink(self.log_dir / "gate_blocks.jsonl", max_bytes=25 * 1024 * 1024)
        self.health = JsonlRotatingSink(self.log_dir / "health_60s.jsonl", max_bytes=15 * 1024 * 1024)
        self.counters: Counter[str] = Counter()

    def record_decision(self, event_type: str, **fields: Any) -> None:
        self.counters[event_type] += 1; self.decisions.write(event_type, fields)

    def record_gate_block(self, **fields: Any) -> None:
        self.counters["GATE_BLOCK"] += 1; self.gates.write("GATE_BLOCK", fields)

    def record_health(self, snapshot: Dict[str, Any]) -> None:
        self.health.write("HEALTH_60S", {"rss_mb": current_rss_mb(), **snapshot})


def build_diagnostic_report(log_dir: str | Path = "runtime_data/logs", live_status: Optional[Dict[str, Any]] = None, live_stream: Optional[Dict[str, Any]] = None, tail_decisions: int = 5000, since_ts: Optional[int] = None) -> Dict[str, Any]:
    ldir = Path(log_dir)
    dec_p, hlth_p = ldir / "decisions.jsonl", ldir / "health_60s.jsonl"
    ev_cnt, cancel_rsn, reject_rsn, exit_rsn, exit_pnl, near_miss_hints = Counter(), Counter(), Counter(), Counter(), {}, Counter()
    slips, lags, m_peak, m_end, f_pnls, maes, mfes, fees_sol = [], [], [], [], [], [], [], []
    pe_peaks, pe_ends, pe_regrets, anomalies, warnings = [], [], [], [], []
    sl_ratchet_total = sl_ratchet_shakeouts = near_miss_n = near_miss_grad_n = 0

    if dec_p.exists():
        for raw in dec_p.read_bytes().splitlines()[-tail_decisions:]:
            if not raw.strip(): continue
            try: r = orjson.loads(raw)
            except Exception: continue
            if since_ts is not None and int(r.get("ts") or 0) < since_ts: continue
            ev = str(r.get("event", "UNKNOWN"))
            ev_cnt[ev] += 1
            if ev == "BUY_CANCELLED": cancel_rsn[str(r.get("reason") or "UNKNOWN").split(" (")[0]] += 1
            elif ev in ("ENTRY_REJECTED", "SIGNAL_GUARD_BLOCKED"): reject_rsn[str(r.get("reason") or "UNKNOWN")] += 1
            elif ev == "BUY_FILLED":
                if r.get("entry_slippage_pct") is not None: slips.append(float(r["entry_slippage_pct"]))
                if r.get("slot_lag") is not None: lags.append(int(r["slot_lag"]))
            elif ev == "POSITION_CLOSED":
                er, pnl = str(r.get("exit_reason") or "UNKNOWN"), float(r.get("realized_pnl_pct") or 0.0)
                exit_rsn[er] += 1; exit_pnl.setdefault(er, []).append(pnl); f_pnls.append(pnl)
                if r.get("mae_pct") is not None: maes.append(float(r["mae_pct"]))
                if r.get("peak_gain_pct") is not None: mfes.append(float(r["peak_gain_pct"]))
                if r.get("fee_tip_sol") is not None: fees_sol.append(float(r["fee_tip_sol"]))
            elif ev == "MISSED_SIGNAL_OUTCOME":
                m_peak.append(float(r.get("peak_gain_60s_pct") or 0.0)); m_end.append(float(r.get("end_gain_60s_pct") or 0.0))
            elif ev == "POST_EXIT_OUTCOME":
                pk = float(r.get("post_exit_peak_60s_pct") or 0.0)
                pe_peaks.append(pk)
                pe_ends.append(float(r.get("post_exit_end_60s_pct") or 0.0))
                pe_regrets.append(float(r.get("shakeout_regret_pct") or 0.0))
                er_pe, pnl_pe = str(r.get("exit_reason") or ""), float(r.get("realized_pnl_pct") or 0.0)
                is_be_ratchet = "Breakeven ratchet" in str(r.get("exit_note") or "")
                if (pnl_pe <= 10.0 or is_be_ratchet) and er_pe.startswith(("EXIT_ALL_SL", "EXIT_ALL_TRAIL", "EXIT_ALL_TIMESTOP")):
                    sl_ratchet_total += 1
                    if pk >= 25.0:
                        sl_ratchet_shakeouts += 1
            elif ev == "NEAR_MISS_POOL":
                near_miss_n += 1
                if r.get("is_graduated"): near_miss_grad_n += 1
                for h in (r.get("missing_hints") or []):
                    near_miss_hints[str(h).split(":")[0]] += 1

    last_health = None
    if hlth_p.exists() and (hlines := hlth_p.read_bytes().splitlines()):
        try: last_health = orjson.loads(hlines[-1])
        except Exception: pass

    pend_n, canc_n = ev_cnt["PENDING_BUY_CREATED"], ev_cnt["BUY_CANCELLED"]
    if pend_n >= 5 and (canc_n / max(1, pend_n)) > 0.50:
        warnings.append(f"买单滑点/超时撤单率偏高: {canc_n}/{pend_n} ({canc_n / pend_n * 100:.1f}%)，说明部分信号在 1-2 Slot 内被抢买拉高")
    if len(m_end) >= 5 and len(f_pnls) >= 5 and ((me := sum(m_end) / len(m_end)) - (fe := sum(f_pnls) / len(f_pnls))) >= 10.0:
        warnings.append(f"逆向选择警报 (ADVERSE_SELECTION): 未成交信号 60s 平均涨幅 +{me:.1f}% 显著高于成交信号均值 {fe:+.1f}%，说明滑点/延迟正在漏掉最强赢家")
    if sl_ratchet_total >= 4 and (sl_ratchet_shakeouts / sl_ratchet_total) >= 0.40:
        warnings.append(f"止损/保本洗盘警报 (EXIT_SHAKEOUT): {sl_ratchet_shakeouts}/{sl_ratchet_total} 笔止损或保本单在平仓后 60s 内反抽 >= +25%，建议结合 mae_pct 校准止损或保本阈值")
    if ev_cnt["GHOST_POSITION_DETECTED"] > 0:
        warnings.append(f"检测到 {ev_cnt['GHOST_POSITION_DETECTED']} 次幽灵/孤儿仓位 (已自动强平 {ev_cnt['GHOST_POSITION_FLATTENED']} 次)")
    s_info = live_stream or (last_health or {}).get("stream") or {}
    if int(s_info.get("gaps") or 0) > 0:
        warnings.append(f"检测到 WebSocket 断流缺口 gaps={s_info.get('gaps')}，断流期间活跃池已自动禁买保护")
    for src in s_info.get("sources") or []:
        if not src.get("connected", True) or src.get("last_error"):
            anomalies.append({"source": src.get("name"), "connected": src.get("connected"), "reconnects": src.get("reconnects"), "last_error": src.get("last_error")})

    avg = lambda xs: round(sum(xs) / len(xs), 2) if xs else 0.0
    return {"generated_ts": int(time.time()), "session_since_ts": since_ts, "rss_mb": current_rss_mb(), "log_dir": str(ldir.resolve()), "log_files": {p.name: {"size_kb": round(p.stat().st_size / 1024.0, 1)} for p in sorted(ldir.glob("*")) if p.is_file()}, "funnel_counts": dict(ev_cnt), "reject_reasons": dict(reject_rsn), "cancel_reasons": dict(cancel_rsn), "exit_breakdown": {k: {"count": exit_rsn[k], "mean_pnl_pct": avg(v)} for k, v in exit_pnl.items()}, "execution_quality": {"filled_count": len(slips), "mean_entry_slippage_pct": avg(slips), "max_entry_slippage_pct": round(max(slips), 2) if slips else 0.0, "mean_fill_slot_lag": avg(lags), "mean_mae_pct": avg(maes), "worst_mae_pct": round(min(maes), 2) if maes else 0.0, "mean_mfe_pct": avg(mfes), "total_fee_tip_sol": round(sum(fees_sol), 6)}, "adverse_selection": {"missed_tracked": len(m_peak), "missed_mean_peak_60s_pct": avg(m_peak), "missed_mean_end_60s_pct": avg(m_end), "filled_mean_ev_pct": avg(f_pnls)}, "post_exit_60s": {"tracked_count": len(pe_peaks), "mean_post_exit_peak_60s_pct": avg(pe_peaks), "mean_post_exit_end_60s_pct": avg(pe_ends), "mean_shakeout_regret_pct": avg(pe_regrets), "sl_ratchet_total": sl_ratchet_total, "sl_ratchet_shakeout_count": sl_ratchet_shakeouts}, "near_miss_pools": {"count": near_miss_n, "graduated_count": near_miss_grad_n, "hint_breakdown": dict(near_miss_hints)}, "ghost_reconciler": {"detected": ev_cnt["GHOST_POSITION_DETECTED"], "flattened": ev_cnt["GHOST_POSITION_FLATTENED"]}, "stream_anomalies": anomalies, "warnings": warnings, "live_status": live_status, "live_stream": s_info}
