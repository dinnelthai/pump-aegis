"""Chapter 4 TokenLiveState O(1) Incremental Microstructure State Machine (~4-8 KB/token)."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
import math
from typing import Deque, Dict, Optional, Set, Tuple

from pump_aegis.config import StrategyConfig
from pump_aegis.models import ChainEvent, CompletedPoolSummary, EventKind, SyndicateMatch
from pump_aegis.state.reputation_store import ReputationStore


@dataclass(slots=True)
class TickUpdateResult:
    """Immediate causal reaction flags produced by applying one ChainEvent to TokenLiveState."""

    is_valid_inner_swap: bool = False
    is_outer_pool_swap: bool = False
    migration_just_triggered: bool = False
    insider_sell_just_fired: bool = False
    zero_buy_dump_just_fired: bool = False


class TokenLiveState:
    """Lightweight O(1) incremental state per `...pump` token."""

    def __init__(
        self,
        mint: str,
        cfg: StrategyConfig,
        reputation: ReputationStore,
        self_wallet: str = "",
    ) -> None:
        self.mint: str = mint
        self._cfg: StrategyConfig = cfg
        self._rep: ReputationStore = reputation
        self.self_wallet: str = self_wallet

        # 1. Anchor & lifecycle flags
        self.dev_wallet: str = "UNKNOWN_DEV"
        self.dev_prior_launches: int = 0
        self._dev_registered: bool = False
        self.has_genesis_mint: bool = False
        self.minted_supply_ui: float = 0.0
        self.genesis_slot: int = 0
        self.genesis_ts: int = 0
        self.last_event_slot: int = 0
        self.last_event_ts: int = 0
        self.is_graduated: bool = False
        self.is_outer_pool: bool = False

        # 2. Price, curve progress & VWAP
        self.valid_swap_count: int = 0
        self.cum_net_sol: float = 0.0
        self._opening_offset_applied: bool = False
        self.curve_pct: float = 0.0
        self.last_price_sol_per_m: float = 0.0
        self.cum_vwap_sol: float = 0.0
        self.cum_vwap_tokens_m: float = 0.0
        self.live_vwap_sol_per_m: float = 0.0
        self.peak_curve_pct: float = 0.0
        self.peak_ts: int = 0
        self.prior_peak_gap_sec: int = 0
        self._last_consol_break_ts: int = 0
        self._last_consol_dur_sec: int = 0

        # Outer-pool AMM tracking (for 40% moonbag exit after 94% bifurcation)
        self.outer_open_price_sol_per_m: float = 0.0
        self.outer_last_price_sol_per_m: float = 0.0
        self.outer_peak_price_sol_per_m: float = 0.0

        # 3. Slot 0..2 full-stack insider/bundler holdings
        self.s01_holdings: Dict[str, float] = {}
        self.s01_init_tokens: float = 0.0
        self.s01_sold_tokens: float = 0.0
        self.s01_first_sell_fired: bool = False
        self.insider_buy_sol: float = 0.0
        self.insider_sell_sol: float = 0.0

        # 4. Stealth SPL dispersion & zero-buy white-wallet dump detector + Wave Whale ledger
        self.spl_transfer_count: int = 0
        self.zero_buy_dump_seen: bool = False
        self.wallet_cum_bought_tokens: Dict[str, float] = {}
        self.wallet_cum_sold_tokens: Dict[str, float] = {}
        self.wallet_cum_buy_sol: Dict[str, float] = {}
        self.wallet_net_tokens: Dict[str, float] = {}

        # 5. Organic buyer dispersion, consecutive inflow slots & 10s pulse deque
        self.organic_buyers_seen: Set[str] = set()
        self.organic_buy_tx_count: int = 0
        # (ts, wallet, kind_int, sol, is_mev)
        self.window_10s: Deque[Tuple[int, str, int, float, bool]] = deque()
        self.u10s_buyers: int = 0
        self.net10s_sol: float = 0.0
        self.buy10s_sol: float = 0.0
        self.sell10s_sol: float = 0.0

        self.cur_slot: int = 0
        self.cur_slot_buy_sol: float = 0.0
        self.cur_slot_sell_sol: float = 0.0
        self._streak_pos_slots: int = 0
        self.consec_inflow_slots: int = 0

        # 6. 94% graduation bifurcation purity & bottom-30% float turnover ledger
        self.bottom30_holdings: Dict[str, float] = {}
        self.bottom30_init_tokens: float = 0.0
        self.bottom30_sold_tokens: float = 0.0
        self.cum_total_sol: float = 0.0
        self.cum_buy_sol: float = 0.0
        self.cum_wash_sol: float = 0.0
        self.cum_mev_sol: float = 0.0
        self.cum_cabal_buy_sol: float = 0.0
        self.cabal_net_tokens: float = 0.0
        self.live_purity_score: float = 100.0

        # 7. Real-time reputation hits & single-entry lifetime lock
        self.seen_burner_empire_bridge: bool = False
        self.seen_burner_match: Optional[SyndicateMatch] = None
        self.seen_mm_whitelist_syndicate: Optional[SyndicateMatch] = None
        self.seen_serial_rugger: bool = False
        self.entry_count: int = 0
        self.entry_triggered: bool = False
        self.triggered_structures: Set[str] = set()

        # 8. L6 post-pool graph telemetry
        self._all_traders: Set[str] = set()
        self._bundler_bridge_candidates: Set[str] = set()
        self._spl_bridge_candidates: Set[str] = set()
        self._sync_gas_buckets: Dict[Tuple[int, int, int], Set[str]] = {}

        # 9. Live execution metadata (populated from on-chain TradeEvent / CreateEvent)
        self.last_v_sol_lamports: int = 0
        self.last_v_tok_raw: int = 0
        self.token_program: str = ""
        self.creator: str = ""
        self.fee_bps_total: int = 0
        self.is_cashback: bool = False
        self.is_mayhem: bool = False
        self.data_gap: bool = False
        self.token_name: str = ""
        self.token_symbol: str = ""

    # ------------------------------------------------------------------
    # Derived O(1) properties (Chapter 4 formulas)
    # ------------------------------------------------------------------
    @property
    def s01_supply_pct(self) -> float:
        return (self.s01_init_tokens / self._cfg.protocol.standard_mint_supply_ui) * 100.0

    @property
    def s01_unexited_pct(self) -> float:
        rem = max(0.0, self.s01_init_tokens - self.s01_sold_tokens)
        return (rem / self._cfg.protocol.standard_mint_supply_ui) * 100.0

    @property
    def s01_offload_ratio(self) -> float:
        if self.s01_init_tokens > 1.0:
            return self.s01_sold_tokens / self.s01_init_tokens
        return 0.85 if not self.has_genesis_mint else 1.0

    @property
    def s01_mid_bleed(self) -> bool:
        g = self._cfg.gates
        return self.s01_supply_pct >= g.l4_min_bundle_supply_pct and (
            g.l4_bleed_offload_min <= self.s01_offload_ratio <= g.l4_bleed_offload_max
        )

    @property
    def buyer_dispersion(self) -> float:
        return len(self.organic_buyers_seen) / max(1, self.organic_buy_tx_count)

    @property
    def early_float_turnover(self) -> float:
        if self.bottom30_init_tokens > 1.0:
            return self.bottom30_sold_tokens / self.bottom30_init_tokens
        return 0.0 if self.has_genesis_mint else 0.70

    @property
    def cabal_hold_pct(self) -> float:
        return (self.cabal_net_tokens / self._cfg.protocol.standard_mint_supply_ui) * 100.0

    @property
    def buy_sell_ratio_10s(self) -> float:
        return (self.buy10s_sol + 0.25) / (self.sell10s_sol + 0.25)

    def slot_offset(self, slot: int) -> int:
        if self.genesis_slot <= 0:
            return 0
        return max(0, slot - self.genesis_slot)

    def elapsed_sec(self, block_time: int) -> int:
        if self.genesis_ts <= 0:
            return 0
        return max(0, block_time - self.genesis_ts)

    def sec_since_peak(self, block_time: int) -> int:
        if self.peak_ts <= 0:
            return 0
        cur_gap = max(0, block_time - self.peak_ts)
        if self._last_consol_break_ts > 0 and 0 <= (block_time - self._last_consol_break_ts) <= 10:
            return max(cur_gap, self._last_consol_dur_sec)
        return max(cur_gap, self.prior_peak_gap_sec)

    def snapshot_anchor_cohort(self, min_whale_sol: float = 1.0, max_wallets: int = 8) -> Dict[str, float]:
        """Snapshot top active Wave Whales (>= min_whale_sol) + remaining S01 wallets at entry time."""
        cands: Dict[str, float] = {}
        for w, rem in self.s01_holdings.items():
            if rem > 1_000.0 and w != self.self_wallet:
                cands[w] = float(rem)
        for w, net_tok in self.wallet_net_tokens.items():
            if net_tok > 1_000.0 and w != self.self_wallet and self.wallet_cum_buy_sol.get(w, 0.0) >= min_whale_sol:
                cands[w] = max(cands.get(w, 0.0), float(net_tok))
        top = sorted(cands.items(), key=lambda kv: kv[1], reverse=True)[: max(1, max_wallets)]
        return {w: round(tok, 2) for w, tok in top}

    def compute_cohort_offload_ratio(self, cohort_init: Dict[str, float]) -> float:
        """Compute fraction of `cohort_init` tokens offloaded according to observed inner+outer swaps."""
        if not cohort_init:
            return 0.0
        init_tot = sum(cohort_init.values())
        if init_tot <= 0:
            return 0.0
        rem_tot = 0.0
        for w, init_tok in cohort_init.items():
            cur_tok = self.wallet_net_tokens.get(w, 0.0)
            rem_tot += min(init_tok, max(0.0, cur_tok))
        return round(max(0.0, min(1.0, 1.0 - (rem_tot / init_tot))), 4)

    def wave_whale_metrics(self, min_whale_sol: float = 1.0) -> Dict[str, float]:
        """Return causal Wave Whale (>= min_whale_sol) accumulation/offload & top holder concentration."""
        supply = self._cfg.protocol.standard_mint_supply_ui
        whale_init = 0.0
        whale_rem = 0.0
        whale_cnt = 0
        for w, b_sol in self.wallet_cum_buy_sol.items():
            if b_sol >= min_whale_sol and w not in self.s01_holdings:
                b_tok = self.wallet_cum_bought_tokens.get(w, 0.0)
                r_tok = self.wallet_net_tokens.get(w, 0.0)
                if b_tok > 0:
                    whale_cnt += 1
                    whale_init += b_tok
                    whale_rem += min(b_tok, max(0.0, r_tok))
        holds = sorted((v for v in self.wallet_net_tokens.values() if v > 0), reverse=True)
        return {
            "whale_count": float(whale_cnt),
            "whale_supply_pct": round((whale_rem / supply) * 100.0, 2),
            "whale_offload_ratio": round(((whale_init - whale_rem) / whale_init) if whale_init > 0 else 0.0, 4),
            "top5_observed_hold_pct": round((sum(holds[:5]) / supply) * 100.0, 2),
            "top10_observed_hold_pct": round((sum(holds[:10]) / supply) * 100.0, 2),
        }

    def _check_syndicate_wallet(self, wallet: str) -> None:
        match = self._rep.lookup_syndicate(wallet)
        if match is None:
            return
        if match.tag == "BLACKLIST_BURNER_RUG_EMPIRE":
            self.seen_burner_empire_bridge = True
            if self.seen_burner_match is None:
                self.seen_burner_match = match
        elif match.tag == "CONDITIONAL_WHITELIST_MM_SYNDICATE":
            if self.seen_mm_whitelist_syndicate is None:
                self.seen_mm_whitelist_syndicate = match

    # ------------------------------------------------------------------
    # Main O(1) Tick State Transition
    # ------------------------------------------------------------------
    def apply_event(self, ev: ChainEvent) -> TickUpdateResult:
        res = TickUpdateResult()
        proto = self._cfg.protocol
        gates = self._cfg.gates
        deny = self._cfg.denylist

        if self.genesis_slot == 0 and ev.slot > 0:
            self.genesis_slot = ev.slot
        elif ev.slot > 0 and ev.slot < self.genesis_slot and self.valid_swap_count == 0:
            self.genesis_slot = ev.slot

        if self.genesis_ts == 0 and ev.block_time > 0:
            self.genesis_ts = ev.block_time
        elif ev.block_time > 0 and ev.block_time < self.genesis_ts and self.valid_swap_count == 0:
            self.genesis_ts = ev.block_time

        if ev.slot > 0:
            self.last_event_slot = max(self.last_event_slot, ev.slot)
        if ev.block_time > 0:
            self.last_event_ts = max(self.last_event_ts, ev.block_time)

        if ev.virtual_sol_reserves_lamports > 0 and ev.virtual_token_reserves_raw > 0:
            self.last_v_sol_lamports = ev.virtual_sol_reserves_lamports
            self.last_v_tok_raw = ev.virtual_token_reserves_raw
        if ev.token_program:
            self.token_program = ev.token_program
        if ev.creator:
            self.creator = ev.creator
        if ev.fee_bps_total > 0:
            self.fee_bps_total = ev.fee_bps_total
        if ev.is_cashback:
            self.is_cashback = True
        if ev.is_mayhem:
            self.is_mayhem = True
        if ev.token_name and not self.token_name:
            self.token_name = ev.token_name
        if ev.token_symbol and not self.token_symbol:
            self.token_symbol = ev.token_symbol

        # 1. Genesis Mint Event (trade_type == 8)
        if ev.kind == EventKind.MINT:
            if not self.has_genesis_mint:
                self.has_genesis_mint = True
                self.minted_supply_ui = max(self.minted_supply_ui, ev.token_amount_ui)
                dev = ev.ori_sender if ev.ori_sender and ev.ori_sender != "0x0" else ev.trader_wallet
                if dev and dev != "UNKNOWN_DEV":
                    self.dev_wallet = dev
                    if not self._dev_registered:
                        self.dev_prior_launches = self._rep.register_new_genesis_dev(dev)
                        self._dev_registered = True
                    self._check_syndicate_wallet(dev)
                    if self._rep.is_serial_rugger(dev):
                        self.seen_serial_rugger = True
            return res

        # 2. Direct BondingCurve PDA Account Sync (optional 100% curve accuracy event)
        if ev.kind == EventKind.CURVE_ACCOUNT_SYNC:
            if ev.real_token_reserves_ui is not None and not self.is_outer_pool:
                pct = (1.0 - ev.real_token_reserves_ui / proto.real_curve_tokens_init_ui) * 100.0
                self.curve_pct = min(100.0, max(0.0, pct))
                if self.curve_pct >= self.peak_curve_pct:
                    self.peak_curve_pct = self.curve_pct
                    self.peak_ts = ev.block_time
            return res

        # 3. SPL Transfer vs Official Liquidity Migration (Spec 3.3)
        if ev.kind == EventKind.TRANSFER_OR_MIGRATION:
            sender = ev.ori_sender if ev.ori_sender and ev.ori_sender != "0x0" else ev.trader_wallet
            rcv = ev.receiver
            mig_floor = (
                max(proto.migration_min_tokens_ui, 0.08 * self.minted_supply_ui)
                if self.minted_supply_ui > 0
                else proto.migration_min_tokens_ui
            )
            is_known_mig = (sender in deny.known_migration_authorities) or (
                ev.trader_wallet in deny.known_migration_authorities
            )
            is_pda_mig = (
                ev.caller != sender
                and rcv not in deny.ignored_burn_and_fee_receivers
                and ev.token_amount_ui >= mig_floor
            )
            is_curve_vault_mig = (
                ev.token_amount_ui >= proto.migration_min_tokens_ui
                and rcv not in deny.ignored_burn_and_fee_receivers
                and (self.curve_pct >= 80.0 or ev.is_outer_pool_hint)
            )
            is_synthetic_mig = (
                ev.sol_amount == 0.0
                and ev.caller in ("0x0", "BONDING_CURVE_PDA", "MIGRATION_PDA")
                and rcv not in deny.ignored_burn_and_fee_receivers
            )

            if is_known_mig or is_pda_mig or is_curve_vault_mig or is_synthetic_mig:
                if not self.is_graduated:
                    self.is_graduated = True
                    res.migration_just_triggered = True
                self.is_outer_pool = True
                self.curve_pct = 100.0
                return res

            # Mid-curve dangerous wallet-to-wallet SPL transfer (>= 1,000,000 UI tokens)
            if (
                not self.is_outer_pool
                and not ev.is_outer_pool_hint
                and rcv not in deny.ignored_burn_and_fee_receivers
                and ev.token_amount_ui >= proto.spl_stealth_transfer_min_tokens_ui
            ):
                if self.self_wallet and (sender == self.self_wallet or rcv == self.self_wallet):
                    return res
                self.spl_transfer_count += 1
                if sender and sender != "0x0":
                    self._check_syndicate_wallet(sender)
                if rcv and rcv != "0x0":
                    self._check_syndicate_wallet(rcv)
                if (
                    (sender == self.dev_wallet or sender in self.s01_holdings)
                    and rcv
                    and rcv != "0x0"
                    and rcv != self.dev_wallet
                    and not deny.is_mev_bot(rcv)
                    and self._rep.get_wallet_96h_token_count(rcv) <= self._cfg.master5_graph.max_public_bot_tokens_96h
                ):
                    self._spl_bridge_candidates.add(rcv)
            return res

        # 4. Swap Events (BUY == 1, SELL == 2)
        if ev.kind not in (EventKind.BUY, EventKind.SELL):
            return res

        if ev.is_outer_pool_hint:
            self.is_outer_pool = True
            self.is_graduated = True

        # Outer-pool AMM price updates (strictly isolated from inner-pool state, while tracking cohort wallet sells!)
        if self.is_outer_pool:
            w_out = ev.trader_wallet or ev.ori_sender or ev.caller
            if w_out and w_out != self.self_wallet and ev.token_amount_ui > 0:
                if ev.kind == EventKind.BUY:
                    self.wallet_net_tokens[w_out] = self.wallet_net_tokens.get(w_out, 0.0) + ev.token_amount_ui
                elif ev.kind == EventKind.SELL:
                    self.wallet_cum_sold_tokens[w_out] = self.wallet_cum_sold_tokens.get(w_out, 0.0) + ev.token_amount_ui
                    self.wallet_net_tokens[w_out] = max(0.0, self.wallet_net_tokens.get(w_out, 0.0) - ev.token_amount_ui)
            if ev.sol_amount >= 0.01 and ev.token_amount_ui >= 500.0:
                p_out = ev.sol_amount / (ev.token_amount_ui / 1_000_000.0)
                if self.outer_open_price_sol_per_m <= 0.0:
                    self.outer_open_price_sol_per_m = p_out
                    self.outer_last_price_sol_per_m = p_out
                    self.outer_peak_price_sol_per_m = p_out
                    res.is_outer_pool_swap = True
                elif self.outer_open_price_sol_per_m * 0.01 <= p_out <= max(
                    self.outer_open_price_sol_per_m * 50.0,
                    self.outer_last_price_sol_per_m * 20.0,
                ):
                    self.outer_last_price_sol_per_m = p_out
                    self.outer_peak_price_sol_per_m = max(self.outer_peak_price_sol_per_m, p_out)
                    res.is_outer_pool_swap = True
            return res

        # Dust filter & >20x router partial-fill glitch guard (Acceptance Redline #2!)
        sol = ev.sol_amount
        tok = ev.token_amount_ui
        tok_m = tok / 1_000_000.0

        is_non_dust = (sol >= proto.min_price_update_sol) and (tok >= proto.min_price_update_tokens_ui)
        is_valid_swap = is_non_dust

        if is_non_dust:
            raw_price = sol / tok_m
            if self.last_price_sol_per_m > 0.0:
                jump_lim = proto.max_inner_single_tick_jump_ratio
                if raw_price > self.last_price_sol_per_m * jump_lim or raw_price < self.last_price_sol_per_m / jump_lim:
                    is_valid_swap = False

        if ev.precomputed_is_valid_swap is not None and not ev.precomputed_is_valid_swap:
            is_valid_swap = False

        # Even non-valid dust swaps still contribute to raw curve SOL inflow, NOT price/VWAP/swap triggers
        if not self._opening_offset_applied and not self.has_genesis_mint and is_valid_swap:
            first_p = ev.precomputed_price_sol_per_m if ev.precomputed_price_sol_per_m else (sol / tok_m)
            if 0.02 < first_p < 2.0:
                implied_v_sol = math.sqrt(proto.virtual_sol_init * proto.virtual_tokens_init_m * first_p)
                self.cum_net_sol = max(
                    0.0, min(proto.graduation_sol_benchmark * 0.92, implied_v_sol - proto.virtual_sol_init)
                )
            self._opening_offset_applied = True

        if ev.kind == EventKind.BUY:
            self.cum_net_sol = max(0.0, self.cum_net_sol + sol * (1.0 - proto.swap_fee_rate))
        else:
            self.cum_net_sol = max(0.0, self.cum_net_sol - sol / (1.0 - proto.swap_fee_rate))

        if not is_valid_swap:
            return res

        # Valid inner-pool swap confirmed!
        if ev.precomputed_price_sol_per_m is not None and ev.precomputed_price_sol_per_m > 0:
            self.last_price_sol_per_m = ev.precomputed_price_sol_per_m
        else:
            self.last_price_sol_per_m = sol / tok_m

        if self.last_price_sol_per_m <= 0.0:
            return res

        res.is_valid_inner_swap = True
        self.valid_swap_count += 1

        # Curve progress: prefer exact BondingCurve PDA reserves if attached, else trade-flow benchmark
        if ev.real_token_reserves_ui is not None:
            self.curve_pct = min(
                100.0,
                max(0.0, (1.0 - ev.real_token_reserves_ui / proto.real_curve_tokens_init_ui) * 100.0),
            )
        elif ev.precomputed_curve_pct is not None:
            self.curve_pct = ev.precomputed_curve_pct
        else:
            self.curve_pct = min(100.0, max(0.0, (self.cum_net_sol / proto.graduation_sol_benchmark) * 100.0))

        # Live VWAP update (non-dust swaps only)
        if ev.precomputed_vwap_sol_per_m is not None and ev.precomputed_vwap_sol_per_m > 0:
            self.live_vwap_sol_per_m = ev.precomputed_vwap_sol_per_m
            if ev.kind == EventKind.BUY:
                self.cum_vwap_sol += sol
                self.cum_vwap_tokens_m += tok_m
        else:
            self.cum_vwap_sol += sol
            self.cum_vwap_tokens_m += tok_m
            self.live_vwap_sol_per_m = (
                self.cum_vwap_sol / self.cum_vwap_tokens_m
                if self.cum_vwap_tokens_m > 1e-9
                else self.last_price_sol_per_m
            )

        wallet = ev.trader_wallet or ev.ori_sender or ev.caller
        # Self-trading wallet events update objective price/reserves above, but must NEVER pollute
        # organic buyer dispersion, insider/zero-buy dump alarms, or syndicate bridge attribution.
        if self.self_wallet and wallet == self.self_wallet:
            self.prior_peak_gap_sec = 0
            if self.curve_pct >= self.peak_curve_pct:
                if self.peak_ts > 0:
                    self.prior_peak_gap_sec = max(0, ev.block_time - self.peak_ts)
                self.peak_curve_pct = self.curve_pct
                self.peak_ts = ev.block_time
            return res

        is_mev = deny.is_mev_bot(wallet) or deny.is_mev_bot(ev.caller)
        is_pub_bot = self._rep.is_global_public_bot(wallet)
        s_off = self.slot_offset(ev.slot)

        if wallet:
            self._all_traders.add(wallet)

        # Record non-MEV, non-default-gas tuple for L6 Master 1 synchronous gas clustering
        if (
            wallet
            and wallet != "0x0"
            and not is_mev
            and not is_pub_bot
            and ev.gas_lamports > self._cfg.master1_graph.min_gas_lamports
            and not deny.is_default_or_preset_gas(ev.gas_lamports)
        ):
            self._sync_gas_buckets.setdefault((ev.slot, int(ev.kind), ev.gas_lamports), set()).add(wallet)

        # Cumulative wallet buy/sell & Zero-Buy White-Wallet Dump check (L2 & Priority-1 0ms Exit)
        if ev.kind == EventKind.BUY and wallet:
            self.wallet_cum_bought_tokens[wallet] = self.wallet_cum_bought_tokens.get(wallet, 0.0) + tok
            self.wallet_net_tokens[wallet] = self.wallet_net_tokens.get(wallet, 0.0) + tok
            if not is_mev:
                self.wallet_cum_buy_sol[wallet] = self.wallet_cum_buy_sol.get(wallet, 0.0) + sol
        elif ev.kind == EventKind.SELL and wallet:
            self.wallet_cum_sold_tokens[wallet] = self.wallet_cum_sold_tokens.get(wallet, 0.0) + tok
            self.wallet_net_tokens[wallet] = max(0.0, self.wallet_net_tokens.get(wallet, 0.0) - tok)
            bought_prev = self.wallet_cum_bought_tokens.get(wallet, 0.0)
            if (
                self.wallet_cum_sold_tokens[wallet]
                > bought_prev * gates.l2_zero_buy_overage_mult + gates.l2_zero_buy_overage_tokens_ui
                and sol >= gates.l2_zero_buy_min_sell_sol
            ):
                if not self.zero_buy_dump_seen:
                    res.zero_buy_dump_just_fired = True
                self.zero_buy_dump_seen = True
                if not self.s01_first_sell_fired:
                    self.s01_first_sell_fired = True
                    res.insider_sell_just_fired = True
                if self.has_genesis_mint and wallet != self.dev_wallet:
                    if self._rep.get_wallet_96h_token_count(wallet) <= self._cfg.master5_graph.max_public_bot_tokens_96h:
                        self._spl_bridge_candidates.add(wallet)
                self._check_syndicate_wallet(wallet)

        # Gate L1b: Slot 0..2 Burner Syndicate Bridge scan (catches known blacklist bridges even on mid-stream pools!)
        if (
            ev.kind == EventKind.BUY
            and s_off <= gates.l1b_max_slot_offset
            and not is_mev
            and sol >= gates.l1b_min_buy_sol
            and wallet
        ):
            self._check_syndicate_wallet(wallet)

        # Gate L3: Master 1 SERIAL_RUGGER early buyer scan
        if (
            ev.kind == EventKind.BUY
            and wallet
            and not is_pub_bot
            and (s_off <= gates.l3_max_slot_offset or self.curve_pct < gates.l3_max_early_curve_pct)
            and sol >= gates.l3_min_buy_sol
            and self._rep.is_serial_rugger(wallet)
        ):
            self.seen_serial_rugger = True

        # Slot boundary transition: roll consecutive inflow streak & same-slot wash volume
        if self.cur_slot == 0:
            self.cur_slot = ev.slot
        elif ev.slot != self.cur_slot:
            slot_net = self.cur_slot_buy_sol - self.cur_slot_sell_sol
            if slot_net > 0:
                self._streak_pos_slots += 1
            elif slot_net < 0:
                self._streak_pos_slots = 0
            self.cum_wash_sol += 2.0 * min(self.cur_slot_buy_sol, self.cur_slot_sell_sol)
            self.cur_slot = ev.slot
            self.cur_slot_buy_sol = 0.0
            self.cur_slot_sell_sol = 0.0

        is_cabal = self._rep.is_cabal_wallet(wallet)
        if ev.kind == EventKind.BUY:
            self.cur_slot_buy_sol += sol
            self.cum_buy_sol += sol
            if is_cabal:
                self.cum_cabal_buy_sol += sol
                self.cabal_net_tokens += tok
            if not is_mev and wallet:
                self.organic_buyers_seen.add(wallet)
                self.organic_buy_tx_count += 1
        else:
            self.cur_slot_sell_sol += sol
            if is_cabal:
                self.cabal_net_tokens = max(0.0, self.cabal_net_tokens - tok)

        self.cum_total_sol += sol
        if is_mev:
            self.cum_mev_sol += sol

        cur_slot_net = self.cur_slot_buy_sol - self.cur_slot_sell_sol
        self.consec_inflow_slots = self._streak_pos_slots + (1 if cur_slot_net > 0 else 0)

        # Slot 0..2 Full-Stack Insider / Bundler Ledger
        is_s01_insider = self.has_genesis_mint and (
            (wallet == self.dev_wallet)
            or (
                s_off <= gates.s01_max_slot_offset
                and not is_mev
                and not is_pub_bot
                and sol >= gates.s01_min_insider_buy_sol
            )
        )
        if ev.kind == EventKind.BUY and is_s01_insider and s_off <= gates.s01_max_slot_offset and wallet:
            self.s01_holdings[wallet] = self.s01_holdings.get(wallet, 0.0) + tok
            self.s01_init_tokens += tok
            self.insider_buy_sol += sol
            if (
                wallet != self.dev_wallet
                and sol >= gates.l1b_min_buy_sol
                and self._rep.get_wallet_96h_token_count(wallet) <= self._cfg.master5_graph.max_public_bot_tokens_96h
            ):
                self._bundler_bridge_candidates.add(wallet)
        elif ev.kind == EventKind.SELL and wallet in self.s01_holdings and self.s01_holdings[wallet] > 0:
            sold_d = min(self.s01_holdings[wallet], tok)
            self.s01_holdings[wallet] -= sold_d
            self.s01_sold_tokens += sold_d
            self.insider_sell_sol += sol
            if not self.s01_first_sell_fired and sol >= gates.s01_first_sell_min_sol:
                self.s01_first_sell_fired = True
                res.insider_sell_just_fired = True

        # Peak curve progress (record >=15s consolidation breakout window across the 10s pulse)
        self.prior_peak_gap_sec = 0
        if self.curve_pct >= self.peak_curve_pct:
            if self.peak_ts > 0:
                gap = max(0, ev.block_time - self.peak_ts)
                self.prior_peak_gap_sec = gap
                if gap >= self._cfg.s2.branch_b_min_sec_since_peak:
                    self._last_consol_break_ts = ev.block_time
                    self._last_consol_dur_sec = gap
            self.peak_curve_pct = self.curve_pct
            self.peak_ts = ev.block_time

        # Bottom-30% curve float turnover ledger (for 94% graduation bifurcation)
        if self.curve_pct < 30.0:
            if ev.kind == EventKind.BUY and not is_mev and wallet:
                self.bottom30_holdings[wallet] = self.bottom30_holdings.get(wallet, 0.0) + tok
                self.bottom30_init_tokens += tok
            elif ev.kind == EventKind.SELL and wallet in self.bottom30_holdings and self.bottom30_holdings[wallet] > 0:
                sb = min(self.bottom30_holdings[wallet], tok)
                self.bottom30_holdings[wallet] -= sb
                self.bottom30_sold_tokens += sb
        else:
            if ev.kind == EventKind.SELL and wallet in self.bottom30_holdings and self.bottom30_holdings[wallet] > 0:
                sb = min(self.bottom30_holdings[wallet], tok)
                self.bottom30_holdings[wallet] -= sb
                self.bottom30_sold_tokens += sb

        # 10-second sliding window update
        self.window_10s.append((ev.block_time, wallet, int(ev.kind), sol, is_mev))
        while self.window_10s and (ev.block_time - self.window_10s[0][0]) > 10:
            self.window_10s.popleft()

        u10_wallets: Set[str] = set()
        n10_sol = 0.0
        b10_sol = 0.0
        s10_sol_sum = 0.0
        for _, w10, k10, s10, mev10 in self.window_10s:
            if k10 == int(EventKind.BUY) and not mev10:
                if w10:
                    u10_wallets.add(w10)
                n10_sol += s10
                b10_sol += s10
            elif k10 == int(EventKind.SELL):
                n10_sol -= s10
                s10_sol_sum += s10
        self.u10s_buyers = len(u10_wallets)
        self.net10s_sol = n10_sol
        self.buy10s_sol = b10_sol
        self.sell10s_sol = s10_sol_sum

        # Live Purity Score (0..100)
        wash_cur = self.cum_wash_sol + 2.0 * min(self.cur_slot_buy_sol, self.cur_slot_sell_sol)
        wash_ratio = min(1.0, wash_cur / max(1e-6, self.cum_total_sol))
        cabal_share = min(1.0, self.cum_cabal_buy_sol / max(1e-6, self.cum_buy_sol))
        mev_share = min(1.0, self.cum_mev_sol / max(1e-6, self.cum_total_sol))
        disp = self.buyer_dispersion
        raw_purity = 100.0 * (
            1.0 - (0.40 * wash_ratio + 0.30 * cabal_share + 0.20 * (1.0 - disp) + 0.10 * mev_share)
        )
        self.live_purity_score = min(100.0, max(0.0, raw_purity))

        return res

    def record_late_tx_fee(self, slot: int, kind: EventKind, wallet: str, gas_lamports: int) -> None:
        """Backfill non-default tx fee into Master 1 sync-gas bucket when `ws_logs` beat `yellowstone`/`helius_tx`."""
        if not wallet or wallet == "0x0" or (self.self_wallet and wallet == self.self_wallet) or kind not in (EventKind.BUY, EventKind.SELL):
            return
        deny = self._cfg.denylist
        if deny.is_mev_bot(wallet) or self._rep.is_global_public_bot(wallet):
            return
        if gas_lamports > self._cfg.master1_graph.min_gas_lamports and not deny.is_default_or_preset_gas(gas_lamports):
            self._sync_gas_buckets.setdefault((slot, int(kind), gas_lamports), set()).add(wallet)

    def to_completed_summary(self) -> CompletedPoolSummary:
        """Export lightweight forensic summary for L6 GraphUpdater before freeing RAM."""
        return CompletedPoolSummary(
            mint=self.mint,
            dev_wallet=self.dev_wallet,
            has_genesis_mint=self.has_genesis_mint,
            is_graduated=self.is_graduated,
            genesis_slot=self.genesis_slot,
            genesis_ts=self.genesis_ts,
            end_ts=self.last_event_ts,
            all_traders=set(self._all_traders),
            bundler_bridge_candidates=set(self._bundler_bridge_candidates),
            spl_bridge_candidates=set(self._spl_bridge_candidates),
            insider_net_sol=self.insider_sell_sol - self.insider_buy_sol,
            has_spl_dispersion=(self.spl_transfer_count > 0 or self.zero_buy_dump_seen),
            sync_gas_buckets={k: set(v) for k, v in self._sync_gas_buckets.items() if len(v) >= 2},
            wallet_buy_tokens=dict(self.wallet_cum_bought_tokens),
            wallet_sell_tokens=dict(self.wallet_cum_sold_tokens),
        )
