"""Comprehensive 24-hour operational & quant funnel diagnostics logger (`runtime_data/logs/`).

Captures every signal, guard/risk rejection, slippage/timeout buy cancellation, fill latency,
exit reason, peak giveback, lethal gate block, and 60s stream/RPC/memory health snapshot into
size-capped rotating JSONL files + rotating text log, and computes instant diagnostic reports.
"""

from __future__ import annotations

from collections import Counter
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import resource
import sys
import time
from typing import Any, Dict, List, Optional

import orjson


def current_rss_mb() -> float:
    """Return current process resident memory in MB (macOS ru_maxrss is bytes; Linux is KiB)."""
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform == "darwin":
        return round(rss / (1024.0 * 1024.0), 2)
    return round(rss / 1024.0, 2)


def attach_rotating_file_logger(log_dir: Path, max_bytes: int = 20 * 1024 * 1024, backups: int = 5) -> Path:
    """Attach a RotatingFileHandler (`pump_aegis.log`) to the root logger idempotently."""
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / "pump_aegis.log"
    root = logging.getLogger()
    for h in root.handlers:
        if isinstance(h, RotatingFileHandler) and getattr(h, "baseFilename", "") == str(log_file.resolve()):
            return log_file
    handler = RotatingFileHandler(log_file, maxBytes=max_bytes, backupCount=backups, encoding="utf-8")
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s | %(message)s"))
    root.addHandler(handler)
    return log_file


class JsonlRotatingSink:
    """Fast append-only JSONL writer with automatic file rotation so overnight runs never fill disk."""

    def __init__(self, path: Path, max_bytes: int = 25 * 1024 * 1024, backups: int = 3) -> None:
        self.path = path
        self.max_bytes = max_bytes
        self.backups = backups
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._writes_since_check = 0

    def write(self, event_type: str, payload: Dict[str, Any]) -> None:
        try:
            self._writes_since_check += 1
            if self._writes_since_check >= 200:
                self._writes_since_check = 0
                self._maybe_rotate()
            row = {"ts": int(time.time()), "event": event_type, **payload}
            with self.path.open("ab") as fh:
                fh.write(orjson.dumps(row) + b"\n")
        except Exception:  # noqa: BLE001
            pass

    def _maybe_rotate(self) -> None:
        if not self.path.exists() or self.path.stat().st_size < self.max_bytes:
            return
        for idx in range(self.backups - 1, 0, -1):
            src = self.path.with_suffix(f".jsonl.{idx}")
            dst = self.path.with_suffix(f".jsonl.{idx + 1}")
            if src.exists():
                src.replace(dst)
        self.path.replace(self.path.with_suffix(".jsonl.1"))


class DiagnosticAuditLogger:
    """Structured audit trail for signals, entry funnel, exits, gate blocks, and 60s health."""

    def __init__(self, log_dir: str | Path = "runtime_data/logs") -> None:
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.started_ts = int(time.time())
        self.decisions = JsonlRotatingSink(self.log_dir / "decisions.jsonl", max_bytes=25 * 1024 * 1024)
        self.gates = JsonlRotatingSink(self.log_dir / "gate_blocks.jsonl", max_bytes=25 * 1024 * 1024)
        self.health = JsonlRotatingSink(self.log_dir / "health_60s.jsonl", max_bytes=15 * 1024 * 1024)
        self.counters: Counter[str] = Counter()

    def record_decision(self, event_type: str, **fields: Any) -> None:
        self.counters[event_type] += 1
        self.decisions.write(event_type, fields)

    def record_gate_block(self, **fields: Any) -> None:
        self.counters["GATE_BLOCK"] += 1
        self.gates.write("GATE_BLOCK", fields)

    def record_health(self, snapshot: Dict[str, Any]) -> None:
        self.health.write("HEALTH_60S", {"rss_mb": current_rss_mb(), **snapshot})


def build_diagnostic_report(
    log_dir: str | Path = "runtime_data/logs",
    live_status: Optional[Dict[str, Any]] = None,
    live_stream: Optional[Dict[str, Any]] = None,
    tail_decisions: int = 5000,
    since_ts: Optional[int] = None,
) -> Dict[str, Any]:
    """Summarize `decisions.jsonl` + `health_60s.jsonl` to diagnose bot performance & anomalies."""
    ldir = Path(log_dir)
    dec_path = ldir / "decisions.jsonl"
    hlth_path = ldir / "health_60s.jsonl"

    event_counts: Counter[str] = Counter()
    cancel_reasons: Counter[str] = Counter()
    reject_reasons: Counter[str] = Counter()
    exit_reasons: Counter[str] = Counter()
    exit_pnl_by_reason: Dict[str, List[float]] = {}
    entry_slippages_pct: List[float] = []
    fill_slot_lags: List[int] = []
    missed_peak_60s: List[float] = []
    missed_end_60s: List[float] = []
    filled_pnl_pcts: List[float] = []
    recent_anomalies: List[Dict[str, Any]] = []

    if dec_path.exists():
        lines = dec_path.read_bytes().splitlines()[-tail_decisions:]
        for raw in lines:
            if not raw.strip():
                continue
            try:
                r = orjson.loads(raw)
            except Exception:  # noqa: BLE001
                continue
            if since_ts is not None and int(r.get("ts") or 0) < since_ts:
                continue
            ev = str(r.get("event", "UNKNOWN"))
            event_counts[ev] += 1
            if ev == "BUY_CANCELLED":
                reason = str(r.get("reason") or "UNKNOWN").split(" (")[0]
                cancel_reasons[reason] += 1
            elif ev in ("ENTRY_REJECTED", "SIGNAL_GUARD_BLOCKED"):
                reject_reasons[str(r.get("reason") or "UNKNOWN")] += 1
            elif ev == "BUY_FILLED":
                if r.get("entry_slippage_pct") is not None:
                    entry_slippages_pct.append(float(r["entry_slippage_pct"]))
                if r.get("slot_lag") is not None:
                    fill_slot_lags.append(int(r["slot_lag"]))
            elif ev == "POSITION_CLOSED":
                er = str(r.get("exit_reason") or "UNKNOWN")
                exit_reasons[er] += 1
                pnl = float(r.get("realized_pnl_pct") or 0.0)
                exit_pnl_by_reason.setdefault(er, []).append(pnl)
                filled_pnl_pcts.append(pnl)
            elif ev == "MISSED_SIGNAL_OUTCOME":
                missed_peak_60s.append(float(r.get("peak_gain_60s_pct") or 0.0))
                missed_end_60s.append(float(r.get("end_gain_60s_pct") or 0.0))

    last_health: Optional[Dict[str, Any]] = None
    if hlth_path.exists():
        hlines = hlth_path.read_bytes().splitlines()
        if hlines:
            try:
                last_health = orjson.loads(hlines[-1])
            except Exception:  # noqa: BLE001
                last_health = None

    warnings: List[str] = []
    pending_n = event_counts["PENDING_BUY_CREATED"]
    cancel_n = event_counts["BUY_CANCELLED"]
    if pending_n >= 5 and (cancel_n / max(1, pending_n)) > 0.50:
        warnings.append(
            f"买单滑点/超时撤单率偏高: {cancel_n}/{pending_n} ({cancel_n / pending_n * 100:.1f}%)，说明部分信号在 1-2 Slot 内被抢买拉高"
        )
    if len(missed_end_60s) >= 5 and len(filled_pnl_pcts) >= 5:
        m_end = sum(missed_end_60s) / len(missed_end_60s)
        f_ev = sum(filled_pnl_pcts) / len(filled_pnl_pcts)
        if m_end - f_ev >= 10.0:
            warnings.append(
                f"逆向选择警报 (ADVERSE_SELECTION): 未成交信号 60s 平均涨幅 +{m_end:.1f}% 显著高于成交信号均值 {f_ev:+.1f}%，说明滑点/延迟正在漏掉最强赢家"
            )
    if event_counts["GHOST_POSITION_DETECTED"] > 0:
        warnings.append(
            f"检测到 {event_counts['GHOST_POSITION_DETECTED']} 次幽灵/孤儿仓位 (已自动强平 {event_counts['GHOST_POSITION_FLATTENED']} 次)"
        )
    stream_info = live_stream or (last_health or {}).get("stream") or {}
    if int(stream_info.get("gaps") or 0) > 0:
        warnings.append(f"检测到 WebSocket 断流缺口 gaps={stream_info.get('gaps')}，断流期间活跃池已自动禁买保护")
    for src in stream_info.get("sources") or []:
        if not src.get("connected", True) or src.get("last_error"):
            recent_anomalies.append(
                {
                    "source": src.get("name"),
                    "connected": src.get("connected"),
                    "reconnects": src.get("reconnects"),
                    "last_error": src.get("last_error"),
                }
            )

    exit_breakdown = {
        k: {
            "count": exit_reasons[k],
            "mean_pnl_pct": round(sum(v) / len(v), 2) if v else 0.0,
        }
        for k, v in exit_pnl_by_reason.items()
    }

    return {
        "generated_ts": int(time.time()),
        "session_since_ts": since_ts,
        "rss_mb": current_rss_mb(),
        "log_dir": str(ldir.resolve()),
        "log_files": {
            p.name: {"size_kb": round(p.stat().st_size / 1024.0, 1)}
            for p in sorted(ldir.glob("*"))
            if p.is_file()
        },
        "funnel_counts": dict(event_counts),
        "reject_reasons": dict(reject_reasons),
        "cancel_reasons": dict(cancel_reasons),
        "exit_breakdown": exit_breakdown,
        "execution_quality": {
            "filled_count": len(entry_slippages_pct),
            "mean_entry_slippage_pct": round(sum(entry_slippages_pct) / len(entry_slippages_pct), 2)
            if entry_slippages_pct
            else 0.0,
            "max_entry_slippage_pct": round(max(entry_slippages_pct), 2) if entry_slippages_pct else 0.0,
            "mean_fill_slot_lag": round(sum(fill_slot_lags) / len(fill_slot_lags), 2) if fill_slot_lags else 0.0,
        },
        "adverse_selection": {
            "missed_tracked": len(missed_peak_60s),
            "missed_mean_peak_60s_pct": round(sum(missed_peak_60s) / len(missed_peak_60s), 2) if missed_peak_60s else 0.0,
            "missed_mean_end_60s_pct": round(sum(missed_end_60s) / len(missed_end_60s), 2) if missed_end_60s else 0.0,
            "filled_mean_ev_pct": round(sum(filled_pnl_pcts) / len(filled_pnl_pcts), 2) if filled_pnl_pcts else 0.0,
        },
        "ghost_reconciler": {
            "detected": event_counts["GHOST_POSITION_DETECTED"],
            "flattened": event_counts["GHOST_POSITION_FLATTENED"],
        },
        "stream_anomalies": recent_anomalies,
        "warnings": warnings,
        "live_status": live_status,
        "live_stream": stream_info,
    }
