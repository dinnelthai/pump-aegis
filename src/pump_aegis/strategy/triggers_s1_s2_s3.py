"""Chapter 5.3 Event-Driven Special Structures (S1 / S2 / S3) & Single-Mint Dedup Arbiter."""

from __future__ import annotations

from collections import OrderedDict
import re
from typing import List, Tuple

from pump_aegis.config import StrategyConfig
from pump_aegis.ingest.stream_supervisor import StreamCircuitBreaker
from pump_aegis.models import ChainEvent, EventKind, SignalCard
from pump_aegis.state.token_live_state import TokenLiveState
from pump_aegis.strategy.lethal_gates import GateTelemetry, evaluate_lethal_gates

_NORM_SYM_RE = re.compile(r"[^A-Z0-9\u4e00-\u9fff]+")


class SpecialStructureEvaluator:
    def __init__(self, cfg: StrategyConfig, circuit_breaker: StreamCircuitBreaker | None = None, telemetry: GateTelemetry | None = None, max_tracked_mints: int = 30_000, live_s1_s2_curve_min_pct: float = 0.0, live_s1_s2_curve_max_pct: float = 100.0) -> None:
        self.cfg, self.circuit_breaker, self.telemetry = cfg, circuit_breaker, (telemetry or GateTelemetry())
        self.max_tracked_mints = max(1_000, int(max_tracked_mints))
        self.live_s1_s2_curve_min_pct = float(live_s1_s2_curve_min_pct)
        self.live_s1_s2_curve_max_pct = float(live_s1_s2_curve_max_pct)
        self._bot_entered_mints: "OrderedDict[str, None]" = OrderedDict()
        self._recent_bot_symbols: "OrderedDict[str, Tuple[str, int]]" = OrderedDict()
        self._s2_v_mints: "OrderedDict[str, None]" = OrderedDict()
        self._s2_b_mints: "OrderedDict[str, None]" = OrderedDict()
        self._signal_seq = 0

    def _mark_s2_branch(self, store: "OrderedDict[str, None]", mint: str) -> None:
        store[mint] = None
        store.move_to_end(mint)
        while len(store) > self.max_tracked_mints:
            store.popitem(last=False)

    def has_bot_entered(self, mint: str) -> bool: return mint in self._bot_entered_mints

    def mark_bot_entered(self, state: TokenLiveState) -> bool:
        if state.mint in self._bot_entered_mints or state.entry_count >= self.cfg.runtime.max_entries_per_mint:
            return False
        self._bot_entered_mints[state.mint] = None
        self._bot_entered_mints.move_to_end(state.mint)
        while len(self._bot_entered_mints) > self.max_tracked_mints:
            self._bot_entered_mints.popitem(last=False)
        state.entry_count += 1
        state.entry_triggered = True
        return True

    def release_copycat_symbol(self, symbol: str, mint: str) -> None:
        if symbol and (cur := self._recent_bot_symbols.get(norm := _NORM_SYM_RE.sub("", symbol.upper()))) is not None and cur[0] == mint:
            del self._recent_bot_symbols[norm]

    def evaluate_on_buy_swap(self, state: TokenLiveState, ev: ChainEvent, now_mono_ms: float | None = None) -> List[SignalCard]:
        if ev.kind != EventKind.BUY or state.is_outer_pool or (self.circuit_breaker is not None and not self.circuit_breaker.can_open_new_positions(now_mono_ms)):
            return []
        emitted: List[SignalCard] = []
        cp, price, vwap, elapsed, swap_idx = state.curve_pct, state.last_price_sol_per_m, state.live_vwap_sol_per_m, state.elapsed_sec(ev.block_time), max(0, state.valid_swap_count - 1)
        eff_cmin, eff_cmax = self.live_s1_s2_curve_min_pct, self.live_s1_s2_curve_max_pct

        s1 = self.cfg.s1
        s1_cmin, s1_cmax = max(s1.curve_pct_min, eff_cmin), min(s1.curve_pct_max, eff_cmax)
        if s1.enabled and "S1" not in state.triggered_structures and state.valid_swap_count >= s1.min_valid_swaps and s1_cmin <= cp <= s1_cmax and (not s1.require_above_vwap or price >= vwap):
            v1 = evaluate_lethal_gates(state, self.cfg, s1.min_buyer_dispersion, None if state.triggered_structures else self.telemetry)
            if v1.passed and state.u10s_buyers >= s1.min_u10s_buyers and state.net10s_sol >= s1.min_net10s_sol and state.buy_sell_ratio_10s >= s1.min_buy_sell_ratio_10s:
                ba = state.has_genesis_mint and (s1.branch_a_wait_sec_min <= elapsed <= s1.branch_a_wait_sec_max) and len(state.s01_holdings) >= s1.branch_a_min_s01_wallets and (s1.branch_a_supply_pct_min <= state.s01_supply_pct <= s1.branch_a_supply_pct_max) and (cp < s1.branch_a_high_curve_pct or state.s01_supply_pct <= s1.branch_a_high_curve_max_supply_pct) and state.s01_offload_ratio <= s1.branch_a_max_offload_ratio
                bb = state.s01_offload_ratio >= s1.branch_b_min_offload_ratio and state.s01_unexited_pct <= s1.branch_b_max_unexited_pct and state.consec_inflow_slots >= s1.branch_b_min_consec_inflow_slots
                if ba or bb:
                    state.triggered_structures.add("S1")
                    emitted.append(self._build_card(state, ev, "S1", "S1_A_LOCKED_BUNDLE" if ba else "S1_B_CLEAN_WASHOUT", v1.mm_syndicate_badge, swap_idx))

        s2 = self.cfg.s2
        s2_cmin, s2_cmax = max(s2.curve_pct_min, eff_cmin), min(s2.curve_pct_max, eff_cmax)
        s2_v_done = state.mint in self._s2_v_mints
        s2_b_done = state.mint in self._s2_b_mints
        if s2.enabled and "S2" not in state.triggered_structures and not (s2_v_done and s2_b_done) and state.valid_swap_count >= s2.min_valid_swaps and s2_cmin <= cp <= s2_cmax and not (state.has_genesis_mint and elapsed > s2.zombie_max_elapsed_sec and cp < s2.zombie_min_curve_pct) and (not s2.require_above_vwap or price >= vwap):
            v2 = evaluate_lethal_gates(state, self.cfg, s2.min_buyer_dispersion, None if state.triggered_structures else self.telemetry)
            if v2.passed and state.s01_unexited_pct <= s2.max_s01_unexited_pct and (cp < s2.high_curve_pct or state.s01_unexited_pct <= s2.high_curve_max_s01_unexited_pct) and len(state.organic_buyers_seen) >= s2.min_organic_buyers:
                req_n, ssp = (s2.low_curve_min_net10s_sol if cp < s2.low_curve_pct else s2.min_net10s_sol), state.sec_since_peak(ev.block_time)
                b2a = (not s2_v_done) and state.u10s_buyers >= s2.min_u10s_buyers and state.net10s_sol >= req_n and state.buy_sell_ratio_10s >= s2.min_buy_sell_ratio_10s and cp >= state.peak_curve_pct * s2.near_peak_curve_ratio
                clean_washout = state.s01_offload_ratio >= s1.branch_b_min_offload_ratio and state.s01_unexited_pct <= s1.branch_b_max_unexited_pct
                b2b = (not s2_b_done) and s2.branch_b_enabled and vwap > 0.0 and price >= vwap * s2.branch_b_min_vwap_ratio and state.peak_ts > 0 and (s2.branch_b_min_sec_since_peak <= ssp <= s2.branch_b_max_sec_since_peak) and (not s2.branch_b_require_zero_insider_sell or (not state.s01_first_sell_fired) or clean_washout) and state.u10s_buyers >= s2.branch_b_min_u10s_buyers and state.net10s_sol >= s2.branch_b_min_net10s_sol
                if b2b:
                    self._mark_s2_branch(self._s2_b_mints, state.mint)
                    state.triggered_structures.add("S2")
                    emitted.append(self._build_card(state, ev, "S2", "S2_B_VWAP_CONSOLIDATION", v2.mm_syndicate_badge, swap_idx))
                elif b2a:
                    self._mark_s2_branch(self._s2_v_mints, state.mint)
                    if not s2.branch_b_enabled:
                        state.triggered_structures.add("S2")
                    emitted.append(self._build_card(state, ev, "S2", "S2_VELOCITY_SURGE", v2.mm_syndicate_badge, swap_idx))

        s3 = self.cfg.s3
        if s3.enabled and "S3" not in state.triggered_structures and state.valid_swap_count >= s3.min_valid_swaps and s3.curve_pct_min <= cp <= s3.curve_pct_max and not (state.has_genesis_mint and elapsed > s3.max_elapsed_sec) and (not s3.require_above_vwap or price >= vwap):
            v3 = evaluate_lethal_gates(state, self.cfg, s3.min_buyer_dispersion, None if state.triggered_structures else self.telemetry)
            if v3.passed and state.s01_unexited_pct <= s3.max_s01_unexited_pct and state.live_purity_score >= s3.min_live_purity_score and state.u10s_buyers >= s3.min_u10s_buyers and state.net10s_sol >= s3.min_net10s_sol and cp >= state.peak_curve_pct * s3.near_peak_curve_ratio:
                state.triggered_structures.add("S3")
                emitted.append(self._build_card(state, ev, "S3", "S3_FAST_SPRINT", v3.mm_syndicate_badge, swap_idx))

        rt = self.cfg.runtime
        if rt.grad_watch_enabled and "GRAD_WATCH" not in state.triggered_structures and state.valid_swap_count >= s3.min_valid_swaps and rt.grad_watch_curve_min <= cp <= rt.grad_watch_curve_max:
            if bool(state.triggered_structures.intersection(("S1", "S2", "S3"))) or state.mint in self._s2_v_mints or (state.dev_prior_launches <= self.cfg.gates.l1_max_prior_launches and not state.seen_burner_empire_bridge and not state.seen_serial_rugger and len(state.organic_buyers_seen) >= self.cfg.s2.min_organic_buyers):
                ex = self.cfg.exit
                danger = state.cabal_hold_pct > ex.danger_max_cabal_hold_pct or state.s01_unexited_pct > ex.danger_max_cabal_hold_pct or state.live_purity_score < ex.danger_min_purity_score or state.spl_transfer_count > 0 or state.zero_buy_dump_seen or state.seen_burner_empire_bridge or state.seen_serial_rugger
                to, pur = state.early_float_turnover, state.live_purity_score
                healthy = not danger and state.dev_prior_launches <= self.cfg.gates.l1_max_prior_launches and ((to >= ex.healthy_RuleA_min_turnover and pur >= ex.healthy_RuleA_min_purity) or (to >= ex.healthy_RuleB_min_turnover and pur >= ex.healthy_RuleB_min_purity))
                br = "GRAD_94_DANGER_EXIT_100" if danger else ("GRAD_94_HEALTHY_60_40" if healthy else "GRAD_94_NEUTRAL_LOCK_100")
                badge = f"🌟 强庄做市桥接组在场 ({state.seen_mm_whitelist_syndicate.syndicate_id})" if state.seen_mm_whitelist_syndicate is not None else None
                state.triggered_structures.add("GRAD_WATCH")
                emitted.append(self._build_card(state, ev, "GRAD_WATCH", br, badge, swap_idx))
        return emitted

    def _is_copycat_bot_blocked(self, state: TokenLiveState, block_time: int) -> bool:
        cd = self.cfg.runtime.copycat_cooldown_sec
        if cd <= 0 or not state.token_symbol or len(norm := _NORM_SYM_RE.sub("", state.token_symbol.upper())) < 2:
            return False
        if (prev := self._recent_bot_symbols.get(norm)) is not None and prev[0] != state.mint and 0 <= (block_time - prev[1]) <= cd and not (state.u10s_buyers >= 35 and state.s01_unexited_pct <= 5.0):
            return True
        self._recent_bot_symbols[norm] = (state.mint, block_time)
        self._recent_bot_symbols.move_to_end(norm)
        while len(self._recent_bot_symbols) > 2_000:
            self._recent_bot_symbols.popitem(last=False)
        return False

    def _resolve_channels(self, structure: str, branch: str, mint: str, state: TokenLiveState | None = None, block_time: int = 0) -> Tuple[str, ...]:
        if structure == "GRAD_WATCH":
            return ("HUMAN",) if self.cfg.runtime.grad_watch_enabled else ()
        ch: List[str] = []
        if structure in self.cfg.runtime.bot_enabled_structures and not self.has_bot_entered(mint) and (state is None or not self._is_copycat_bot_blocked(state, block_time)):
            ch.append("BOT")
        if structure in self.cfg.runtime.human_enabled_structures and not (structure == "S1" and self.cfg.runtime.human_s1_branches and branch not in self.cfg.runtime.human_s1_branches):
            ch.append("HUMAN")
        return tuple(ch)

    def _build_card(self, state: TokenLiveState, ev: ChainEvent, structure: str, branch: str, mm_badge: str | None, swap_idx: int) -> SignalCard:
        self._signal_seq += 1
        prof = self.cfg.exit.profiles.get(structure)
        return SignalCard(
            signal_id=f"SIG_{self._signal_seq:06d}_{structure}", mint=state.mint, structure=structure, branch=branch,
            slot=ev.slot, block_time=ev.block_time, elapsed_sec=state.elapsed_sec(ev.block_time), dev_wallet=state.dev_wallet,
            has_genesis_mint=state.has_genesis_mint, curve_pct=round(state.curve_pct, 2), peak_curve_pct=round(state.peak_curve_pct, 2),
            signal_price_sol_per_m=state.last_price_sol_per_m, live_vwap_sol_per_m=state.live_vwap_sol_per_m,
            u10s_buyers=state.u10s_buyers, net10s_sol=round(state.net10s_sol, 3), buyer_dispersion=round(state.buyer_dispersion, 4),
            organic_buyers_count=len(state.organic_buyers_seen), s01_supply_pct=round(state.s01_supply_pct, 2),
            s01_offload_ratio=round(state.s01_offload_ratio, 4), s01_unexited_pct=round(state.s01_unexited_pct, 2),
            live_purity_score=round(state.live_purity_score, 2), cabal_hold_pct=round(state.cabal_hold_pct, 2),
            early_float_turnover=round(state.early_float_turnover, 4), max_buy_slippage_pct=prof.max_buy_slippage_pct if prof else 0.0,
            mm_syndicate_badge=mm_badge, target_channels=self._resolve_channels(structure, branch, state.mint, state, ev.block_time),
            swap_idx=swap_idx, token_name=state.token_name, token_symbol=state.token_symbol,
        )
