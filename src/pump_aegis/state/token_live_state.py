"""Chapter 4 TokenLiveState O(1) Incremental Microstructure State Machine (C99-backed)."""
from __future__ import annotations
from collections import deque
from typing import Deque, Dict, Tuple
from pump_aegis._accel_loader import accel as _accel
from pump_aegis.models import CompletedPoolSummary, EventKind

TickUpdateResult = _accel.TickUpdateResult


class TokenLiveState(_accel.TokenStateBase):
    @property
    def s01_supply_pct(self) -> float: return (self.s01_init_tokens / self._cfg.protocol.standard_mint_supply_ui) * 100.0
    @property
    def s01_unexited_pct(self) -> float: return (max(0.0, self.s01_init_tokens - self.s01_sold_tokens) / self._cfg.protocol.standard_mint_supply_ui) * 100.0
    @property
    def s01_offload_ratio(self) -> float: return (self.s01_sold_tokens / self.s01_init_tokens) if self.s01_init_tokens > 1.0 else (0.85 if not self.has_genesis_mint else 1.0)
    @property
    def s01_mid_bleed(self) -> bool:
        g = self._cfg.gates
        return self.s01_supply_pct >= g.l4_min_bundle_supply_pct and (g.l4_bleed_offload_min <= self.s01_offload_ratio <= g.l4_bleed_offload_max)
    @property
    def buyer_dispersion(self) -> float: return len(self.organic_buyers_seen) / max(1, self.organic_buy_tx_count)
    @property
    def early_float_turnover(self) -> float: return (self.bottom30_sold_tokens / self.bottom30_init_tokens) if self.bottom30_init_tokens > 1.0 else (0.0 if self.has_genesis_mint else 0.70)
    @property
    def cabal_hold_pct(self) -> float: return (self.cabal_net_tokens / self._cfg.protocol.standard_mint_supply_ui) * 100.0
    @property
    def buy_sell_ratio_10s(self) -> float: return (self.buy10s_sol + 0.25) / (self.sell10s_sol + 0.25)
    @property
    def window_10s(self) -> Deque[Tuple[int, str, int, float, bool]]: return deque()

    def is_mev_wallet(self, wallet: str) -> bool:
        return bool(wallet) and ((wallet in self.behavioral_mev_wallets) or self._cfg.denylist.is_mev_bot(wallet))

    def slot_offset(self, slot: int) -> int: return max(0, slot - self.genesis_slot) if self.genesis_slot > 0 else 0
    def elapsed_sec(self, block_time: int) -> int: return max(0, block_time - self.genesis_ts) if self.genesis_ts > 0 else 0

    def is_ledger_closed(self, tol_pct: float = 0.5) -> bool:
        if not self.has_genesis_mint or self.data_gap or self.is_outer_pool or self.spl_transfer_count > 0 or self.zero_buy_dump_seen:
            return False
        p = self._cfg.protocol
        sold = max(0.0, p.virtual_tokens_init_m * 1e6 - self.last_v_tok_raw / 1e6) if self.last_v_tok_raw > 0 else (self.curve_pct / 100.0) * p.real_curve_tokens_init_ui
        obs = sum(v for v in self.wallet_net_tokens.values() if v > 0.0)
        return sold > 0.0 and abs(sold - obs) <= p.standard_mint_supply_ui * (max(0.01, tol_pct) / 100.0)

    def sec_since_peak(self, block_time: int) -> int:
        if self.peak_ts <= 0: return 0
        cur_gap = max(0, block_time - self.peak_ts)
        return max(cur_gap, self._last_consol_dur_sec) if (self._last_consol_break_ts > 0 and 0 <= (block_time - self._last_consol_break_ts) <= 10) else max(cur_gap, self.prior_peak_gap_sec)

    def snapshot_anchor_cohort(self, min_whale_sol: float = 1.0, max_wallets: int = 8, min_supply_pct: float = 0.0) -> Dict[str, float]:
        supply = self._cfg.protocol.standard_mint_supply_ui
        min_whale_tok = max(1_000.0, supply * (max(0.0, min_supply_pct) / 100.0))
        min_s01_tok = max(1_000.0, supply * (min(0.5, max(0.0, min_supply_pct)) / 100.0)) if min_supply_pct > 0.0 else 1_000.0
        cands = {w: float(rem) for w, rem in self.s01_holdings.items() if rem >= min_s01_tok and w != self.self_wallet}
        for w, net_tok in self.wallet_net_tokens.items():
            if net_tok >= min_whale_tok and w != self.self_wallet and self.wallet_cum_buy_sol.get(w, 0.0) >= min_whale_sol and net_tok > cands.get(w, 0.0):
                cands[w] = float(net_tok)
        return {w: round(tok, 2) for w, tok in sorted(cands.items(), key=lambda kv: kv[1], reverse=True)[: max(1, max_wallets)]}

    def compute_cohort_offload_ratio(self, cohort_init: Dict[str, float]) -> float:
        if not cohort_init or (init_tot := sum(cohort_init.values())) <= 0: return 0.0
        rem_tot = sum(min(init_tok, max(0.0, self.wallet_net_tokens.get(w, 0.0))) for w, init_tok in cohort_init.items())
        return round(max(0.0, min(1.0, 1.0 - (rem_tot / init_tot))), 4)

    def wave_whale_metrics(self, min_whale_sol: float = 1.0) -> Dict[str, float]:
        supply, whale_init, whale_rem, whale_cnt = self._cfg.protocol.standard_mint_supply_ui, 0.0, 0.0, 0
        for w, b_sol in self.wallet_cum_buy_sol.items():
            if b_sol >= min_whale_sol and w not in self.s01_holdings and (b_tok := self.wallet_cum_bought_tokens.get(w, 0.0)) > 0:
                whale_cnt += 1; whale_init += b_tok; whale_rem += min(b_tok, max(0.0, self.wallet_net_tokens.get(w, 0.0)))
        holds = sorted((v for v in self.wallet_net_tokens.values() if v > 0), reverse=True)
        return {"whale_count": float(whale_cnt), "whale_supply_pct": round((whale_rem / supply) * 100.0, 2), "whale_offload_ratio": round(((whale_init - whale_rem) / whale_init) if whale_init > 0 else 0.0, 4), "top5_observed_hold_pct": round((sum(holds[:5]) / supply) * 100.0, 2), "top10_observed_hold_pct": round((sum(holds[:10]) / supply) * 100.0, 2)}

    def _check_syndicate_wallet(self, wallet: str) -> None:
        if (match := self._rep.lookup_syndicate(wallet)) is not None:
            if match.tag == "BLACKLIST_BURNER_RUG_EMPIRE":
                self.seen_burner_empire_bridge = True
                if self.seen_burner_match is None: self.seen_burner_match = match
            elif match.tag == "CONDITIONAL_WHITELIST_MM_SYNDICATE" and self.seen_mm_whitelist_syndicate is None:
                self.seen_mm_whitelist_syndicate = match

    def record_late_tx_fee(self, slot: int, kind: EventKind, wallet: str, gas_lamports: int) -> None:
        deny = self._cfg.denylist
        if wallet and wallet != "0x0" and (not self.self_wallet or wallet != self.self_wallet) and kind in (EventKind.BUY, EventKind.SELL) and not self.is_mev_wallet(wallet) and not self._rep.is_global_public_bot(wallet) and gas_lamports > self._cfg.master1_graph.min_gas_lamports and not deny.is_default_or_preset_gas(gas_lamports):
            self._sync_gas_buckets.setdefault((slot, int(kind), gas_lamports), set()).add(wallet)

    def to_completed_summary(self) -> CompletedPoolSummary:
        return CompletedPoolSummary(mint=self.mint, dev_wallet=self.dev_wallet, has_genesis_mint=self.has_genesis_mint, is_graduated=self.is_graduated, genesis_slot=self.genesis_slot, genesis_ts=self.genesis_ts, end_ts=self.last_event_ts, all_traders=set(self._all_traders), bundler_bridge_candidates=set(self._bundler_bridge_candidates), spl_bridge_candidates=set(self._spl_bridge_candidates), insider_net_sol=self.insider_sell_sol - self.insider_buy_sol, has_spl_dispersion=(self.spl_transfer_count > 0 or self.zero_buy_dump_seen), sync_gas_buckets={k: set(v) for k, v in self._sync_gas_buckets.items() if len(v) >= 2}, wallet_buy_tokens=dict(self.wallet_cum_bought_tokens), wallet_sell_tokens=dict(self.wallet_cum_sold_tokens), genesis_cobuy_wallets=set(self._genesis_cobuy_wallets))
