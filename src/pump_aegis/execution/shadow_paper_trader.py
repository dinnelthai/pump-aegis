"""Zero-Capital Shadow Paper Trader with Realistic 1-2 Slot Fill & JSONL Audit Ledger."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

import numpy as np
import orjson

from pump_aegis.config import StrategyConfig
from pump_aegis.models import (
    PositionLifecycleState,
    PositionRecord,
    SignalCard,
)
from pump_aegis.state.token_live_state import TickUpdateResult, TokenLiveState
from pump_aegis.strategy.exit_state_machine import ExitStateMachine


@dataclass(slots=True)
class _PendingFillTracker:
    pos: PositionRecord
    swaps_seen_after_signal: int = 0
    accum_prices: List[float] = field(default_factory=list)


class ShadowPaperTrader:
    """Simulates realistic live Auto-Bot execution (1-2 slots OR +3 swaps fill, 2% round-trip fee)."""

    def __init__(
        self,
        cfg: StrategyConfig,
        exit_machine: ExitStateMachine,
        order_sol: float = 0.25,
        ledger_path: str | Path | None = None,
        enforce_buy_slippage_guard: bool = True,
    ) -> None:
        self.cfg = cfg
        self.exit_machine = exit_machine
        self.order_sol = order_sol
        self.enforce_buy_slippage_guard = enforce_buy_slippage_guard
        self.ledger_path = Path(ledger_path) if ledger_path else None
        if self.ledger_path is not None:
            self.ledger_path.parent.mkdir(parents=True, exist_ok=True)

        self._pending_buys: Dict[str, _PendingFillTracker] = {}
        self.active_positions: Dict[str, PositionRecord] = {}
        self.closed_positions: List[PositionRecord] = []
        self.cancelled_buys: List[PositionRecord] = []
        self._closed_grad_flags: Dict[str, bool] = {}
        if self.ledger_path is not None and self.ledger_path.exists():
            try:
                for raw_line in self.ledger_path.read_bytes().splitlines()[-500:]:
                    if not raw_line.strip():
                        continue
                    obj = orjson.loads(raw_line)
                    rec = PositionRecord.from_dict(obj)
                    self.closed_positions.append(rec)
                    self._closed_grad_flags[rec.mint] = bool(obj.get("is_graduated", False))
            except Exception:
                pass

    def on_bot_signal(self, card: SignalCard, state: Optional[TokenLiveState] = None) -> Optional[PositionRecord]:
        if card.mint in self._pending_buys or card.mint in self.active_positions:
            return None
        pos = self.exit_machine.create_pending_position(card, order_sol=self.order_sol)
        self._pending_buys[card.mint] = _PendingFillTracker(pos=pos)
        return pos

    def on_tick(
        self,
        state: TokenLiveState,
        tick_res: TickUpdateResult,
        slot: int,
        block_time: int,
    ) -> Optional[PositionRecord]:
        """Advance pending buy fills and active position exits causally on every tick."""
        mint = state.mint

        # 1. Advance PENDING_BUY realistic 1-2 slot / +3 trade fill
        tracker = self._pending_buys.get(mint)
        if tracker is not None and tick_res.is_valid_inner_swap and state.last_price_sol_per_m > 0:
            pos = tracker.pos
            tracker.swaps_seen_after_signal += 1
            slot_diff = slot - pos.signal_slot

            if slot_diff >= 1 or tracker.swaps_seen_after_signal >= 3:
                fill_p = state.last_price_sol_per_m
                if self.enforce_buy_slippage_guard:
                    if not self.exit_machine.check_pending_buy(pos, slot, fill_p):
                        del self._pending_buys[mint]
                        self.cancelled_buys.append(pos)
                        return pos
                self.exit_machine.confirm_buy_fill(pos, fill_slot=slot, fill_ts=block_time, fill_price_sol_per_m=fill_p)
                del self._pending_buys[mint]
                self.active_positions[mint] = pos
                return None

        # 2. Manage active position & settle pending exit on the NEXT tradeable tick (zero lookahead!)
        pos_active = self.active_positions.get(mint)
        if pos_active is None:
            return None

        if pos_active.pending_exit is not None:
            can_fill_inner = (not state.is_outer_pool) and tick_res.is_valid_inner_swap and state.last_price_sol_per_m > 0
            can_fill_outer = state.is_outer_pool and tick_res.is_outer_pool_swap and state.outer_last_price_sol_per_m > 0
            if can_fill_inner or can_fill_outer:
                fill_exit_p = state.outer_last_price_sol_per_m if can_fill_outer else state.last_price_sol_per_m
                self.exit_machine.confirm_exit_fill(pos_active, exit_slot=slot, exit_ts=block_time, exit_price_sol_per_m=fill_exit_p)
                if pos_active.state == PositionLifecycleState.CLOSED:
                    del self.active_positions[mint]
                    self.closed_positions.append(pos_active)
                    self._closed_grad_flags[mint] = state.is_graduated
                    self._append_ledger(pos_active, state.is_graduated)
                    return pos_active
            else:
                self.exit_machine.escalate_if_stuck(pos_active, slot)
            return None

        self.exit_machine.evaluate_tick(pos_active, state, tick_res, slot, block_time)
        return None

    def force_settle_dormant_pool(self, state: TokenLiveState) -> Optional[PositionRecord]:
        """Settle any remaining open position at final pool price when a pool archives."""
        mint = state.mint
        if mint in self._pending_buys:
            p = self._pending_buys.pop(mint).pos
            p.state = PositionLifecycleState.IDLE
            p.exit_reason = "POOL_DORMANT_UNFILLED"
            self.cancelled_buys.append(p)

        pos = self.active_positions.pop(mint, None)
        if pos is None:
            return None

        last_p = (
            state.outer_last_price_sol_per_m
            if (state.is_outer_pool and state.outer_last_price_sol_per_m > 0)
            else state.last_price_sol_per_m
        )
        if pos.pending_exit is None:
            pos.state = PositionLifecycleState.EXIT_ALL_TIMESTOP
        self.exit_machine.confirm_exit_fill(
            pos,
            exit_slot=state.last_event_slot,
            exit_ts=state.last_event_ts,
            exit_price_sol_per_m=max(1e-9, last_p),
        )
        self.closed_positions.append(pos)
        self._closed_grad_flags[mint] = state.is_graduated
        self._append_ledger(pos, state.is_graduated)
        return pos

    def update_graduation_flag(self, mint: str, is_graduated: bool) -> None:
        if is_graduated and mint in self._closed_grad_flags:
            self._closed_grad_flags[mint] = True

    def _append_ledger(self, pos: PositionRecord, is_graduated: bool) -> None:
        if self.ledger_path is None:
            return
        rec = pos.to_dict()
        rec["is_graduated"] = is_graduated
        with self.ledger_path.open("ab") as fh:
            fh.write(orjson.dumps(rec) + b"\n")

    def summary(self) -> Dict[str, Any]:
        n = len(self.closed_positions)
        if n == 0:
            return {
                "closed_trades": 0,
                "active_positions": len(self.active_positions),
                "cancelled_buys": len(self.cancelled_buys),
                "win_rate_pct": 0.0,
                "grad_rate_pct": 0.0,
                "mean_ev_pct": 0.0,
                "median_ev_pct": 0.0,
                "profit_factor": 0.0,
                "total_net_sol": 0.0,
            }
        arr = np.array([p.realized_pnl_pct for p in self.closed_positions], dtype=np.float64)
        grads = [1 if self._closed_grad_flags.get(p.mint, False) else 0 for p in self.closed_positions]
        wins = arr[arr > 0]
        losses = arr[arr <= 0]
        pf = float(wins.sum() / max(1e-6, abs(losses.sum()))) if len(wins) > 0 else 0.0
        net_sol = sum(p.realized_net_sol for p in self.closed_positions)
        return {
            "closed_trades": n,
            "active_positions": len(self.active_positions),
            "cancelled_buys": len(self.cancelled_buys),
            "win_rate_pct": round(float((arr > 0).mean() * 100.0), 2),
            "grad_rate_pct": round(float(np.mean(grads) * 100.0), 2),
            "mean_ev_pct": round(float(arr.mean()), 3),
            "median_ev_pct": round(float(np.median(arr)), 3),
            "profit_factor": round(min(99.9, pf), 3),
            "total_net_sol": round(net_sol, 4),
        }
