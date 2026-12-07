"""SQLite persistence for live positions, fills, risk events and daily PnL (survives restarts)."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Dict, List, Optional

from pump_aegis.models import PositionLifecycleState, PositionRecord

_SCHEMA = """
CREATE TABLE IF NOT EXISTS positions (
    mint TEXT NOT NULL,
    opened_ts INTEGER NOT NULL,
    mode TEXT NOT NULL,
    state TEXT NOT NULL,
    structure TEXT,
    data TEXT NOT NULL,
    updated_ts INTEGER NOT NULL,
    PRIMARY KEY (mint, opened_ts)
);
CREATE INDEX IF NOT EXISTS idx_positions_state ON positions(state);
CREATE TABLE IF NOT EXISTS fills (
    sig TEXT PRIMARY KEY,
    mint TEXT NOT NULL,
    side TEXT NOT NULL,
    venue TEXT NOT NULL,
    status TEXT NOT NULL,
    lamports_delta INTEGER NOT NULL DEFAULT 0,
    token_delta_raw INTEGER NOT NULL DEFAULT 0,
    price_sol_per_m REAL NOT NULL DEFAULT 0,
    slot INTEGER NOT NULL DEFAULT 0,
    attempt INTEGER NOT NULL DEFAULT 1,
    mode TEXT NOT NULL,
    error TEXT,
    ts INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fills_mint ON fills(mint);
CREATE TABLE IF NOT EXISTS closed_trades (
    mint TEXT NOT NULL,
    opened_ts INTEGER NOT NULL,
    closed_ts INTEGER NOT NULL,
    utc_date TEXT NOT NULL,
    mode TEXT NOT NULL,
    structure TEXT,
    net_sol REAL NOT NULL,
    pnl_pct REAL NOT NULL,
    exit_reason TEXT,
    PRIMARY KEY (mint, opened_ts)
);
CREATE INDEX IF NOT EXISTS idx_closed_date ON closed_trades(utc_date, mode);
CREATE TABLE IF NOT EXISTS risk_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    kind TEXT NOT NULL,
    mint TEXT,
    detail TEXT
);
CREATE TABLE IF NOT EXISTS kv (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS reputation_snapshots (
    key TEXT PRIMARY KEY,
    updated_ts INTEGER NOT NULL,
    payload TEXT NOT NULL
);
"""

_OPEN_STATES = tuple(
    s.value
    for s in PositionLifecycleState
    if s not in (PositionLifecycleState.CLOSED, PositionLifecycleState.IDLE)
)


def utc_date(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else time.time(), tz=timezone.utc).strftime("%Y-%m-%d")


class TradeStore:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self.path, check_same_thread=False, isolation_level=None)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(_SCHEMA)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _exec(self, sql: str, params: tuple = ()) -> sqlite3.Cursor:
        with self._lock:
            return self._conn.execute(sql, params)

    # ------------------------------------------------------------------ positions
    @staticmethod
    def _opened_ts(pos: PositionRecord) -> int:
        return int(pos.signal_ts or 0)

    def upsert_position(self, pos: PositionRecord) -> None:
        self._exec(
            "INSERT INTO positions(mint, opened_ts, mode, state, structure, data, updated_ts) VALUES(?,?,?,?,?,?,?) "
            "ON CONFLICT(mint, opened_ts) DO UPDATE SET state=excluded.state, data=excluded.data, updated_ts=excluded.updated_ts",
            (
                pos.mint,
                self._opened_ts(pos),
                pos.mode,
                pos.state.value,
                pos.structure,
                json.dumps(pos.to_dict(), default=str),
                int(time.time()),
            ),
        )

    def load_open_positions(self, mode: Optional[str] = None) -> List[PositionRecord]:
        q = f"SELECT data FROM positions WHERE state IN ({','.join('?' * len(_OPEN_STATES))})"
        params: tuple = _OPEN_STATES
        if mode:
            q += " AND mode=?"
            params = params + (mode,)
        rows = self._exec(q, params).fetchall()
        return [PositionRecord.from_dict(json.loads(r[0])) for r in rows]

    def list_positions(self, limit: int = 100) -> List[Dict[str, Any]]:
        rows = self._exec("SELECT data FROM positions ORDER BY updated_ts DESC LIMIT ?", (limit,)).fetchall()
        return [json.loads(r[0]) for r in rows]

    # ------------------------------------------------------------------ fills & closed trades
    def record_fill(
        self,
        sig: str,
        mint: str,
        side: str,
        venue: str,
        status: str,
        mode: str,
        lamports_delta: int = 0,
        token_delta_raw: int = 0,
        price_sol_per_m: float = 0.0,
        slot: int = 0,
        attempt: int = 1,
        error: str = "",
    ) -> None:
        self._exec(
            "INSERT INTO fills(sig, mint, side, venue, status, lamports_delta, token_delta_raw, price_sol_per_m, slot, attempt, mode, error, ts) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(sig) DO UPDATE SET status=excluded.status, "
            "lamports_delta=excluded.lamports_delta, token_delta_raw=excluded.token_delta_raw, "
            "price_sol_per_m=excluded.price_sol_per_m, slot=excluded.slot, error=excluded.error",
            (sig, mint, side, venue, status, int(lamports_delta), int(token_delta_raw), float(price_sol_per_m), int(slot), int(attempt), mode, error, int(time.time())),
        )

    def record_closed_trade(self, pos: PositionRecord, closed_ts: Optional[int] = None) -> None:
        cts = int(closed_ts or time.time())
        self._exec(
            "INSERT OR REPLACE INTO closed_trades(mint, opened_ts, closed_ts, utc_date, mode, structure, net_sol, pnl_pct, exit_reason) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            (pos.mint, self._opened_ts(pos), cts, utc_date(cts), pos.mode, pos.structure, float(pos.realized_net_sol), float(pos.realized_pnl_pct), pos.exit_reason),
        )

    def daily_realized_net_sol(self, date: Optional[str] = None, modes: tuple = ("canary", "live")) -> float:
        d = date or utc_date()
        q = f"SELECT COALESCE(SUM(net_sol), 0) FROM closed_trades WHERE utc_date=? AND mode IN ({','.join('?' * len(modes))})"
        return float(self._exec(q, (d,) + tuple(modes)).fetchone()[0])

    def recent_closed(self, limit: int = 50, modes: tuple = ("canary", "live")) -> List[Dict[str, Any]]:
        q = f"SELECT mint, closed_ts, mode, structure, net_sol, pnl_pct, exit_reason FROM closed_trades WHERE mode IN ({','.join('?' * len(modes))}) ORDER BY closed_ts DESC LIMIT ?"
        rows = self._exec(q, tuple(modes) + (limit,)).fetchall()
        keys = ("mint", "closed_ts", "mode", "structure", "net_sol", "pnl_pct", "exit_reason")
        return [dict(zip(keys, r)) for r in rows]

    # ------------------------------------------------------------------ events & kv
    def record_risk_event(self, kind: str, detail: str = "", mint: str = "") -> None:
        self._exec("INSERT INTO risk_events(ts, kind, mint, detail) VALUES(?,?,?,?)", (int(time.time()), kind, mint, detail[:2000]))

    def recent_risk_events(self, limit: int = 50) -> List[Dict[str, Any]]:
        rows = self._exec("SELECT ts, kind, mint, detail FROM risk_events ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [dict(zip(("ts", "kind", "mint", "detail"), r)) for r in rows]

    def set_kv(self, key: str, value: Any) -> None:
        self._exec("INSERT OR REPLACE INTO kv(key, value) VALUES(?,?)", (key, json.dumps(value)))

    def get_kv(self, key: str, default: Any = None) -> Any:
        row = self._exec("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else default

    # ------------------------------------------------------------------ reputation snapshots
    def checkpoint_wal(self) -> None:
        try:
            with self._lock:
                self._conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        except Exception:  # noqa: BLE001
            pass

    def save_reputation_snapshot(self, snapshot: Dict[str, Any], key: str = "runtime_delta") -> None:
        self._exec(
            "INSERT OR REPLACE INTO reputation_snapshots(key, updated_ts, payload) VALUES(?,?,?)",
            (key, int(time.time()), json.dumps(snapshot)),
        )
        self.checkpoint_wal()

    def load_reputation_snapshot(self, key: str = "runtime_delta") -> Optional[Dict[str, Any]]:
        row = self._exec("SELECT payload FROM reputation_snapshots WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else None
