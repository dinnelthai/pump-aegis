"""Pre-trade capital risk manager: sizing, exposure caps, daily loss breaker, loss streak cooldown, kill switch."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from pathlib import Path
import time
from typing import Any, Callable, Deque, Dict, Optional

from pump_aegis.live_config import RiskCfg
from pump_aegis.models import SignalCard
from pump_aegis.state.persistence import TradeStore, utc_date


@dataclass(frozen=True, slots=True)
class RiskDecision:
    ok: bool
    reason: str = ""
    order_sol: float = 0.0


class RiskManager:
    def __init__(
        self,
        cfg: RiskCfg,
        mode: str,
        store: Optional[TradeStore] = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.cfg = cfg
        self.mode = mode
        self.store = store
        self._clock = clock
        self._kill_switch_mem = False
        self._entries: Deque[float] = deque()
        self.consecutive_losses = 0
        self.cooldown_until = 0.0
        self.daily_date = utc_date(clock())
        self.daily_net_sol = 0.0
        self.rejections: Dict[str, int] = {}
        if store is not None:
            self.daily_net_sol = store.daily_realized_net_sol(self.daily_date, modes=(mode,))
            self.consecutive_losses = int(store.get_kv(f"risk.{mode}.consecutive_losses", 0) or 0)
            self.cooldown_until = float(store.get_kv(f"risk.{mode}.cooldown_until", 0.0) or 0.0)
            self._kill_switch_mem = bool(store.get_kv("risk.kill_switch", False))

    # ------------------------------------------------------------------ kill switch
    @property
    def kill_switch_path(self) -> Path:
        return Path(self.cfg.kill_switch_file)

    def kill_switch_active(self) -> bool:
        return self._kill_switch_mem or self.kill_switch_path.exists()

    def set_kill_switch(self, on: bool, reason: str = "manual") -> None:
        self._kill_switch_mem = on
        p = self.kill_switch_path
        if on:
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(f"{int(self._clock())} {reason}\n", encoding="utf-8")
        elif p.exists():
            p.unlink()
        if self.store is not None:
            self.store.set_kv("risk.kill_switch", on)
            self.store.record_risk_event("KILL_SWITCH_ON" if on else "KILL_SWITCH_OFF", reason)

    # ------------------------------------------------------------------ checks
    def _roll_day(self) -> None:
        today = utc_date(self._clock())
        if today != self.daily_date:
            self.daily_date = today
            self.daily_net_sol = 0.0

    def size_for(self, card: SignalCard) -> float:
        mult = float(self.cfg.structure_size_multipliers.get(card.structure, 1.0))
        size = self.cfg.order_sol * mult
        if self.mode == "canary":
            size = min(size, self.cfg.canary_max_order_sol)
        return round(max(0.0, min(size, self.cfg.max_order_sol)), 6)

    def _reject(self, reason: str, mint: str = "") -> RiskDecision:
        key = reason.split(":")[0]
        self.rejections[key] = self.rejections.get(key, 0) + 1
        if self.store is not None:
            self.store.record_risk_event("ENTRY_REJECTED", reason, mint)
        return RiskDecision(False, reason)

    def check_entry(
        self,
        card: SignalCard,
        open_positions: int,
        open_exposure_sol: float,
        wallet_balance_sol: Optional[float],
    ) -> RiskDecision:
        self._roll_day()
        now = self._clock()
        c = self.cfg
        if self.kill_switch_active():
            return self._reject("KILL_SWITCH", card.mint)
        if card.structure not in c.allowed_structures:
            return self._reject(f"STRUCTURE_NOT_ALLOWED:{card.structure}", card.mint)
        if -self.daily_net_sol >= c.daily_loss_limit_sol:
            return self._reject(f"DAILY_LOSS_LIMIT:{self.daily_net_sol:.4f}", card.mint)
        if now < self.cooldown_until:
            return self._reject(f"LOSS_STREAK_COOLDOWN:{int(self.cooldown_until - now)}s", card.mint)
        if open_positions >= c.max_concurrent_positions:
            return self._reject(f"MAX_CONCURRENT:{open_positions}", card.mint)
        while self._entries and now - self._entries[0] > 3600:
            self._entries.popleft()
        if len(self._entries) >= c.max_entries_per_hour:
            return self._reject("MAX_ENTRIES_PER_HOUR", card.mint)
        size = self.size_for(card)
        if size <= 0:
            return self._reject("ZERO_SIZE", card.mint)
        if open_exposure_sol + size > c.max_total_exposure_sol + 1e-9:
            return self._reject(f"MAX_EXPOSURE:{open_exposure_sol + size:.3f}", card.mint)
        if wallet_balance_sol is not None and wallet_balance_sol - size < c.min_wallet_reserve_sol:
            return self._reject(f"INSUFFICIENT_BALANCE:{wallet_balance_sol:.4f}", card.mint)
        return RiskDecision(True, "", size)

    def record_entry(self) -> None:
        self._entries.append(self._clock())

    def record_trade_result(self, net_sol: float) -> None:
        self._roll_day()
        self.daily_net_sol += net_sol
        if net_sol < 0:
            self.consecutive_losses += 1
            if self.consecutive_losses >= self.cfg.max_consecutive_losses:
                self.cooldown_until = self._clock() + self.cfg.consecutive_loss_cooldown_sec
                self.consecutive_losses = 0
                if self.store is not None:
                    self.store.record_risk_event("LOSS_STREAK_COOLDOWN", f"until={int(self.cooldown_until)}")
        else:
            self.consecutive_losses = 0
        if self.store is not None:
            self.store.set_kv(f"risk.{self.mode}.consecutive_losses", self.consecutive_losses)
            self.store.set_kv(f"risk.{self.mode}.cooldown_until", self.cooldown_until)
            if -self.daily_net_sol >= self.cfg.daily_loss_limit_sol:
                self.store.record_risk_event("DAILY_LOSS_LIMIT_HIT", f"{self.daily_net_sol:.4f}")

    def snapshot(self) -> Dict[str, Any]:
        self._roll_day()
        now = self._clock()
        return {
            "mode": self.mode,
            "kill_switch": self.kill_switch_active(),
            "daily_date": self.daily_date,
            "daily_net_sol": round(self.daily_net_sol, 6),
            "daily_loss_limit_sol": self.cfg.daily_loss_limit_sol,
            "consecutive_losses": self.consecutive_losses,
            "cooldown_remaining_sec": max(0, int(self.cooldown_until - now)),
            "entries_last_hour": sum(1 for t in self._entries if now - t <= 3600),
            "rejections": dict(self.rejections),
            "limits": {
                "order_sol": self.cfg.order_sol,
                "max_concurrent_positions": self.cfg.max_concurrent_positions,
                "max_total_exposure_sol": self.cfg.max_total_exposure_sol,
                "min_wallet_reserve_sol": self.cfg.min_wallet_reserve_sol,
            },
        }
