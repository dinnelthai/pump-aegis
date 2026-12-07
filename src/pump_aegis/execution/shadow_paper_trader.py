"""Zero-Capital Shadow Paper Trader with Realistic 1-2 Slot Fill & JSONL Audit Ledger."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import time
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Optional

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
    created_mono: float = field(default_factory=time.monotonic)


class ShadowPaperTrader:
    """Simulates realistic live Auto-Bot execution (1-2 slots OR +3 swaps fill, 2% round-trip fee)."""

    _MAX_CLOSED_MEM = 1000
    _MAX_CANCELLED_MEM = 500

    def __init__(
        self,
        cfg: StrategyConfig,
        exit_machine: ExitStateMachine,
        order_sol: float = 0.25,
        ledger_path: str | Path | None = None,
        enforce_buy_slippage_guard: bool = True,
        initial_balance_sol: Optional[float] = None,
        risk: Optional[Any] = None,
        audit: Optional[Any] = None,
        live_pending_timeout_slots: Optional[int] = None,
        active_fill_after_sec: float = 1.2,
    ) -> None:
        self.cfg = cfg
        self.exit_machine = exit_machine
        self.order_sol = order_sol
        self.enforce_buy_slippage_guard = enforce_buy_slippage_guard
        self.initial_balance_sol = initial_balance_sol
        self.risk = risk
        self.audit = audit
        self.live_pending_timeout_slots = live_pending_timeout_slots
        self.active_fill_after_sec = max(0.4, float(active_fill_after_sec))
        self._last_amm_poll_mono: float = 0.0
        self._last_prices: Dict[str, float] = {}
        self._pending_emergency_notes: Dict[str, str] = {}
        self._cum_realized_net_sol: float = 0.0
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
                all_lines = self.ledger_path.read_bytes().splitlines()
                for raw_line in all_lines:
                    if not raw_line.strip():
                        continue
                    obj = orjson.loads(raw_line)
                    self._cum_realized_net_sol += float(obj.get("realized_net_sol") or 0.0)
                for raw_line in all_lines[-self._MAX_CLOSED_MEM :]:
                    if not raw_line.strip():
                        continue
                    obj = orjson.loads(raw_line)
                    rec = PositionRecord.from_dict(obj)
                    self.closed_positions.append(rec)
                    self._closed_grad_flags[rec.mint] = bool(obj.get("is_graduated", False))
            except Exception:
                pass

    def open_exposure_sol(self) -> float:
        act = sum(p.order_sol * p.remaining_fraction for p in self.active_positions.values())
        pend = sum(t.pos.order_sol for t in self._pending_buys.values())
        return round(act + pend, 6)

    @property
    def wallet_balance_sol(self) -> Optional[float]:
        if self.initial_balance_sol is None:
            return None
        return round(max(0.0, self.initial_balance_sol + self._cum_realized_net_sol - self.open_exposure_sol()), 6)

    def _trim_cancelled(self) -> None:
        if len(self.cancelled_buys) > self._MAX_CANCELLED_MEM:
            del self.cancelled_buys[: len(self.cancelled_buys) - self._MAX_CANCELLED_MEM]

    def _on_closed(self, pos: PositionRecord, is_graduated: bool) -> None:
        self._last_prices.pop(pos.mint, None)
        self._pending_emergency_notes.pop(pos.mint, None)
        self._cum_realized_net_sol += float(pos.realized_net_sol)
        self.closed_positions.append(pos)
        self._closed_grad_flags[pos.mint] = is_graduated
        if len(self.closed_positions) > self._MAX_CLOSED_MEM:
            evicted = self.closed_positions[: len(self.closed_positions) - self._MAX_CLOSED_MEM]
            del self.closed_positions[: len(self.closed_positions) - self._MAX_CLOSED_MEM]
            for old_p in evicted:
                if old_p.mint not in self.active_positions:
                    self._closed_grad_flags.pop(old_p.mint, None)
        self._append_ledger(pos, is_graduated)
        if self.risk is not None:
            self.risk.record_trade_result(pos.realized_net_sol)
        if self.audit is not None:
            hold_sec = max(0, int(pos.exit_ts - pos.fill_ts)) if (pos.exit_ts and pos.fill_ts) else 0
            peak_gain_pct = (
                round(((pos.peak_price_sol_per_m / pos.fill_price_sol_per_m) - 1.0) * 100.0, 2)
                if pos.fill_price_sol_per_m > 0 and pos.peak_price_sol_per_m > 0
                else 0.0
            )
            outer_peak_mult = (
                round(pos.outer_peak_price / pos.outer_open_price, 3)
                if pos.outer_open_price > 0 and pos.outer_peak_price > 0
                else 0.0
            )
            self.audit.record_decision(
                "POSITION_CLOSED",
                mint=pos.mint,
                symbol=pos.token_symbol,
                structure=pos.structure,
                branch=pos.branch,
                order_sol=pos.order_sol,
                fill_price=pos.fill_price_sol_per_m,
                peak_price=pos.peak_price_sol_per_m,
                peak_gain_pct=peak_gain_pct,
                outer_peak_mult=outer_peak_mult,
                exit_price=pos.exit_price_sol_per_m,
                exit_reason=pos.exit_reason or pos.state.value,
                hold_sec=hold_sec,
                realized_pnl_pct=round(pos.realized_pnl_pct, 3),
                realized_net_sol=round(pos.realized_net_sol, 6),
                is_graduated=is_graduated,
                wallet_balance_sol=self.wallet_balance_sol,
            )

    def on_bot_signal(self, card: SignalCard, state: Optional[TokenLiveState] = None) -> Optional[PositionRecord]:
        if card.mint in self._pending_buys or card.mint in self.active_positions:
            return None
        order_size = self.order_sol
        if self.risk is not None:
            dec = self.risk.check_entry(
                card=card,
                open_positions=len(self.active_positions) + len(self._pending_buys),
                open_exposure_sol=self.open_exposure_sol(),
                wallet_balance_sol=self.wallet_balance_sol,
            )
            if not dec.ok:
                if self.audit is not None:
                    self.audit.record_decision(
                        "ENTRY_REJECTED",
                        mint=card.mint,
                        symbol=card.token_symbol,
                        structure=card.structure,
                        branch=card.branch,
                        reason=dec.reason,
                        wallet_balance_sol=self.wallet_balance_sol,
                        open_exposure_sol=self.open_exposure_sol(),
                    )
                return None
            order_size = dec.order_sol
            self.risk.record_entry()
        pos = self.exit_machine.create_pending_position(card, order_sol=order_size)
        self._pending_buys[card.mint] = _PendingFillTracker(pos=pos)
        self._pending_emergency_notes.pop(card.mint, None)
        if state is not None and state.last_price_sol_per_m > 0:
            self._last_prices[card.mint] = state.last_price_sol_per_m
        if self.audit is not None:
            self.audit.record_decision(
                "PENDING_BUY_CREATED",
                mint=card.mint,
                symbol=card.token_symbol,
                structure=card.structure,
                branch=card.branch,
                order_sol=order_size,
                signal_slot=card.slot,
                signal_price=card.signal_price_sol_per_m,
                max_buy_slippage_pct=pos.max_buy_slippage_pct,
            )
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
        tracker = self._pending_buys.get(mint)
        pos_active = self.active_positions.get(mint)
        if tracker is None and pos_active is None:
            return None
        if state.last_price_sol_per_m > 0:
            self._last_prices[mint] = state.last_price_sol_per_m

        # Latch 0ms insider sell / zero-buy dump while buy is still pending confirmation!
        if tracker is not None and self.cfg.exit.insider_emergency_exit_on_first_sell and (
            tick_res.insider_sell_just_fired or tick_res.zero_buy_dump_just_fired
        ):
            self._pending_emergency_notes[mint] = "0ms insider sell / zero-buy dump during pending buy"

        # 1. Advance PENDING_BUY realistic 1-2 slot / +3 trade fill (or live_pending_timeout_slots = 5 ~ 2.0s on live stream)
        if tracker is not None and tick_res.is_valid_inner_swap and state.last_price_sol_per_m > 0:
            pos = tracker.pos
            tracker.swaps_seen_after_signal += 1
            slot_diff = slot - pos.signal_slot

            if slot_diff >= 1 or tracker.swaps_seen_after_signal >= 3:
                fill_p = state.last_price_sol_per_m
                slip_pct = ((fill_p / pos.signal_price_sol_per_m) - 1.0) * 100.0 if pos.signal_price_sol_per_m > 0 else 0.0
                if self.enforce_buy_slippage_guard:
                    timeout_slots = (
                        self.live_pending_timeout_slots
                        if self.live_pending_timeout_slots is not None
                        else self.cfg.exit.pending_buy_timeout_slots
                    )
                    max_p = pos.signal_price_sol_per_m * (1.0 + pos.max_buy_slippage_pct)
                    timed_out = slot_diff > timeout_slots
                    slipped = fill_p > max_p
                    if timed_out or slipped:
                        pos.state = PositionLifecycleState.IDLE
                        pos.exit_reason = (
                            f"BUY_CANCELLED_TIMEOUT_{timeout_slots}_SLOTS"
                            if timed_out
                            else f"BUY_CANCELLED_SLIPPAGE_EXCEEDED ({fill_p:.5f} > {max_p:.5f})"
                        )
                        del self._pending_buys[mint]
                        self._last_prices.pop(mint, None)
                        self._pending_emergency_notes.pop(mint, None)
                        self.cancelled_buys.append(pos)
                        self._trim_cancelled()
                        if self.audit is not None:
                            self.audit.record_decision(
                                "BUY_CANCELLED",
                                mint=mint,
                                symbol=pos.token_symbol,
                                structure=pos.structure,
                                branch=pos.branch,
                                slot_lag=slot_diff,
                                signal_price=pos.signal_price_sol_per_m,
                                candidate_price=fill_p,
                                slippage_pct=round(slip_pct, 2),
                                reason=pos.exit_reason,
                            )
                        return pos
                self.exit_machine.confirm_buy_fill(pos, fill_slot=slot, fill_ts=block_time, fill_price_sol_per_m=fill_p)
                del self._pending_buys[mint]
                self.active_positions[mint] = pos
                latched = self._pending_emergency_notes.pop(mint, None)
                if latched is not None:
                    self.exit_machine._issue_exit(
                        pos=pos,
                        reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                        sell_fraction=pos.remaining_fraction,
                        slot=slot,
                        ts=block_time,
                        price=fill_p,
                        urgent=True,
                        note=latched,
                    )
                if self.audit is not None:
                    self.audit.record_decision(
                        "BUY_FILLED",
                        mint=mint,
                        symbol=pos.token_symbol,
                        structure=pos.structure,
                        branch=pos.branch,
                        order_sol=pos.order_sol,
                        fill_slot=slot,
                        slot_lag=slot_diff,
                        signal_price=pos.signal_price_sol_per_m,
                        fill_price=fill_p,
                        entry_slippage_pct=round(slip_pct, 2),
                    )
                return None

        # 2. Manage active position & settle pending exit on the NEXT tradeable tick (zero lookahead!)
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
                    self._on_closed(pos_active, state.is_graduated)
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
            self._last_prices.pop(mint, None)
            self._pending_emergency_notes.pop(mint, None)
            p.state = PositionLifecycleState.IDLE
            p.exit_reason = "POOL_DORMANT_UNFILLED"
            self.cancelled_buys.append(p)
            self._trim_cancelled()
            if self.audit is not None:
                self.audit.record_decision(
                    "BUY_CANCELLED",
                    mint=mint,
                    symbol=p.token_symbol,
                    structure=p.structure,
                    branch=p.branch,
                    reason="POOL_DORMANT_UNFILLED",
                )

        existing = self.active_positions.get(mint)
        if existing is None:
            return None
        # In live shadow mode (`initial_balance_sol` set), NEVER prematurely close an outer 40% moonbag when the
        # inner bonding curve archives after 15m of silence — outer trades happen on PumpSwap AMM (`maintenance_once`)!
        if self.initial_balance_sol is not None and existing.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG:
            return None

        pos = self.active_positions.pop(mint)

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
        self._on_closed(pos, state.is_graduated)
        return pos

    async def maintenance_once(
        self,
        engine_pools: Dict[str, TokenLiveState],
        amm_price_fn: Optional[Callable[[str], Any]] = None,
        amm_poll_interval_sec: float = 0.0,
    ) -> List[PositionRecord]:
        """Actively settle quiet-pool pending buys, poll PumpSwap AMM moonbags, and enforce stale time-stops."""
        now = int(time.time())
        now_mono = time.monotonic()
        updated_out: List[PositionRecord] = []

        # 1. Active curve-impact buy fill in live shadow mode when a pool goes quiet >= active_fill_after_sec (~3 slots):
        #    mirrors real Jito/RPC order submission instead of waiting passively for another trader and timing out.
        if self.initial_balance_sol is not None and self._pending_buys:
            for mint, tracker in list(self._pending_buys.items()):
                if (now_mono - tracker.created_mono) < self.active_fill_after_sec:
                    continue
                pos = tracker.pos
                st = engine_pools.get(mint)
                if st is None or st.is_outer_pool:
                    pos.state = PositionLifecycleState.IDLE
                    pos.exit_reason = "BUY_CANCELLED_POOL_GRADUATED_OR_MISSING"
                    self._pending_buys.pop(mint, None)
                    self._last_prices.pop(mint, None)
                    self._pending_emergency_notes.pop(mint, None)
                    self.cancelled_buys.append(pos)
                    self._trim_cancelled()
                    if self.audit is not None:
                        self.audit.record_decision(
                            "BUY_CANCELLED",
                            mint=mint,
                            symbol=pos.token_symbol,
                            structure=pos.structure,
                            branch=pos.branch,
                            slot_lag=0,
                            signal_price=pos.signal_price_sol_per_m,
                            candidate_price=0.0,
                            slippage_pct=0.0,
                            reason=pos.exit_reason,
                        )
                    updated_out.append(pos)
                    continue

                base_p = st.last_price_sol_per_m if st.last_price_sol_per_m > 0 else pos.signal_price_sol_per_m
                v_sol_ui = (st.last_v_sol_lamports / 1_000_000_000.0) if st.last_v_sol_lamports > 0 else 38.0
                fill_p = base_p * (1.0 + (pos.order_sol / max(30.0, v_sol_ui)))
                slip_pct = ((fill_p / pos.signal_price_sol_per_m) - 1.0) * 100.0 if pos.signal_price_sol_per_m > 0 else 0.0
                max_p = pos.signal_price_sol_per_m * (1.0 + pos.max_buy_slippage_pct)
                if self.enforce_buy_slippage_guard and fill_p > max_p:
                    pos.state = PositionLifecycleState.IDLE
                    pos.exit_reason = f"BUY_CANCELLED_SLIPPAGE_EXCEEDED ({fill_p:.5f} > {max_p:.5f})"
                    self._pending_buys.pop(mint, None)
                    self._last_prices.pop(mint, None)
                    self._pending_emergency_notes.pop(mint, None)
                    self.cancelled_buys.append(pos)
                    self._trim_cancelled()
                    if self.audit is not None:
                        self.audit.record_decision(
                            "BUY_CANCELLED",
                            mint=mint,
                            symbol=pos.token_symbol,
                            structure=pos.structure,
                            branch=pos.branch,
                            slot_lag=max(2, st.last_event_slot - pos.signal_slot),
                            signal_price=pos.signal_price_sol_per_m,
                            candidate_price=fill_p,
                            slippage_pct=round(slip_pct, 2),
                            reason=pos.exit_reason,
                        )
                    updated_out.append(pos)
                    continue

                fill_slot = max(pos.signal_slot + 2, st.last_event_slot)
                self.exit_machine.confirm_buy_fill(pos, fill_slot=fill_slot, fill_ts=now, fill_price_sol_per_m=fill_p)
                self._pending_buys.pop(mint, None)
                self.active_positions[mint] = pos
                self._last_prices[mint] = fill_p
                latched = self._pending_emergency_notes.pop(mint, None)
                if latched is not None:
                    self.exit_machine._issue_exit(
                        pos=pos,
                        reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                        sell_fraction=pos.remaining_fraction,
                        slot=fill_slot,
                        ts=now,
                        price=fill_p,
                        urgent=True,
                        note=latched,
                    )
                if self.audit is not None:
                    self.audit.record_decision(
                        "BUY_FILLED",
                        mint=mint,
                        symbol=pos.token_symbol,
                        structure=pos.structure,
                        branch=pos.branch,
                        order_sol=pos.order_sol,
                        fill_slot=fill_slot,
                        slot_lag=fill_slot - pos.signal_slot,
                        signal_price=pos.signal_price_sol_per_m,
                        fill_price=fill_p,
                        entry_slippage_pct=round(slip_pct, 2),
                        fill_source="ACTIVE_CURVE_QUOTE",
                    )
                updated_out.append(pos)

        should_poll_amm = amm_price_fn is not None and (
            amm_poll_interval_sec <= 0.0 or (now_mono - self._last_amm_poll_mono) >= (amm_poll_interval_sec - 0.05)
        )
        if should_poll_amm:
            self._last_amm_poll_mono = now_mono

        for mint, pos in list(self.active_positions.items()):
            st = engine_pools.get(mint)
            if pos.state == PositionLifecycleState.HOLDING_OUTER_MOONBAG and should_poll_amm and amm_price_fn is not None:
                try:
                    price = await amm_price_fn(mint)
                except Exception:  # noqa: BLE001
                    price = 0.0
                if price > 0:
                    self._last_prices[mint] = price
                    if st is not None:
                        st.is_outer_pool = True
                        st.outer_last_price_sol_per_m = price
                        if st.outer_open_price_sol_per_m <= 0:
                            st.outer_open_price_sol_per_m = pos.outer_open_price or price
                    fake = SimpleNamespace(
                        outer_last_price_sol_per_m=price,
                        outer_open_price_sol_per_m=pos.outer_open_price or price,
                    )
                    if pos.pending_exit is None:
                        self.exit_machine.evaluate_tick(pos, fake, TickUpdateResult(is_outer_pool_swap=True), 0, now)  # type: ignore[arg-type]
                    if pos.pending_exit is not None:
                        self.exit_machine.confirm_exit_fill(pos, exit_slot=0, exit_ts=now, exit_price_sol_per_m=price)
                        if pos.state == PositionLifecycleState.CLOSED:
                            self.active_positions.pop(mint, None)
                            self._on_closed(pos, True)
                            updated_out.append(pos)
            elif pos.state == PositionLifecycleState.HOLDING_INNER:
                hold_elapsed = (now - pos.fill_ts) if pos.fill_ts > 0 else 0
                if pos.fill_ts > 0 and hold_elapsed > pos.max_hold_sec + 30:
                    ref_p = (st.last_price_sol_per_m if st is not None and st.last_price_sol_per_m > 0 else self._last_prices.get(mint)) or pos.fill_price_sol_per_m
                    if pos.pending_exit is None:
                        self.exit_machine._issue_exit(
                            pos=pos,
                            reason=PositionLifecycleState.EXIT_ALL_TIMESTOP,
                            sell_fraction=pos.remaining_fraction,
                            slot=st.last_event_slot if st is not None else 0,
                            ts=now,
                            price=ref_p,
                            urgent=False,
                            note="Shadow maintenance stale-pool time-stop",
                        )
                    self.exit_machine.confirm_exit_fill(pos, exit_slot=st.last_event_slot if st is not None else 0, exit_ts=now, exit_price_sol_per_m=max(1e-9, ref_p))
                    self.active_positions.pop(mint, None)
                    self._on_closed(pos, st.is_graduated if st is not None else False)
                    updated_out.append(pos)
        return updated_out

    async def close_position(self, mint: str, reason: str = "API_SINGLE_CLOSE") -> bool:
        pos = self.active_positions.pop(mint, None)
        if pos is None:
            return False
        now = int(time.time())
        ref_p = self._last_prices.get(mint) or pos.outer_peak_price or pos.fill_price_sol_per_m or pos.signal_price_sol_per_m
        if pos.pending_exit is None:
            self.exit_machine._issue_exit(
                pos=pos,
                reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                sell_fraction=pos.remaining_fraction,
                slot=0,
                ts=now,
                price=max(1e-9, ref_p),
                urgent=True,
                note=reason,
            )
        self.exit_machine.confirm_exit_fill(pos, exit_slot=0, exit_ts=now, exit_price_sol_per_m=max(1e-9, ref_p))
        self._on_closed(pos, pos.outer_open_price > 0)
        return True

    async def flatten_all(self, reason: str = "API_FLATTEN") -> int:
        now = int(time.time())
        n = 0
        for mint, pos in list(self.active_positions.items()):
            ref_p = self._last_prices.get(mint) or pos.fill_price_sol_per_m or pos.signal_price_sol_per_m
            if pos.pending_exit is None:
                self.exit_machine._issue_exit(
                    pos=pos,
                    reason=PositionLifecycleState.EXIT_ALL_EMERGENCY,
                    sell_fraction=pos.remaining_fraction,
                    slot=0,
                    ts=now,
                    price=max(1e-9, ref_p),
                    urgent=True,
                    note=reason,
                )
            self.exit_machine.confirm_exit_fill(pos, exit_slot=0, exit_ts=now, exit_price_sol_per_m=max(1e-9, ref_p))
            self.active_positions.pop(mint, None)
            self._on_closed(pos, pos.outer_open_price > 0)
            n += 1
        return n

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
        extra: Dict[str, Any] = {
            "pending_buys": len(self._pending_buys),
            "open_exposure_sol": self.open_exposure_sol(),
        }
        if self.initial_balance_sol is not None:
            extra["initial_balance_sol"] = self.initial_balance_sol
            extra["wallet_balance_sol"] = self.wallet_balance_sol
        if self.risk is not None:
            extra["risk"] = self.risk.snapshot()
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
                **extra,
            }
        arr = np.array([p.realized_pnl_pct for p in self.closed_positions], dtype=np.float64)
        grads = [1 if self._closed_grad_flags.get(p.mint, False) else 0 for p in self.closed_positions]
        wins = arr[arr > 0]
        losses = arr[arr <= 0]
        pf = float(wins.sum() / max(1e-6, abs(losses.sum()))) if len(wins) > 0 else 0.0
        net_sol = self._cum_realized_net_sol if self.initial_balance_sol is not None else sum(p.realized_net_sol for p in self.closed_positions)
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
            **extra,
        }
