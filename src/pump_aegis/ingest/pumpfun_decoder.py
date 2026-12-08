"""Pure Pump.fun Inner-Pool 4-Fold ScopeGuard, C99-Accelerated Anchor Decoder & Replay Normalizer."""

from __future__ import annotations

from collections import OrderedDict
import hashlib
import struct
from typing import Any, Dict, Iterable, List, Optional, Set

from pump_aegis._accel_loader import accel as _accel
from pump_aegis.config import StrategyConfig
from pump_aegis.models import ChainEvent, EventKind

DEFAULT_PUMPFUN_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
_SOL_QUOTE_STRS = frozenset({"", "11111111111111111111111111111111", "So11111111111111111111111111111111111111112"})
_disc = lambda s: hashlib.sha256(s).digest()[:8]
ANCHOR_DISC_CREATE, ANCHOR_DISC_BUY, ANCHOR_DISC_SELL = _disc(b"global:create"), _disc(b"global:buy"), _disc(b"global:sell")
ANCHOR_DISC_TRADE_EVENT, ANCHOR_DISC_CREATE_EVENT = _disc(b"event:TradeEvent"), _disc(b"event:CreateEvent")
ANCHOR_DISC_COMPLETE_EVENT, ANCHOR_DISC_COMPLETE_MIGRATION_EVENT = _disc(b"event:CompleteEvent"), _disc(b"event:CompletePumpAmmMigrationEvent")

b58encode_32, b58decode = _accel.b58encode_32, _accel.b58decode
decode_pumpfun_anchor_log_data, decode_program_logs = _accel.decode_anchor_log, _accel.decode_program_logs


def decode_bonding_curve_pda_account(data: bytes, token_decimals_factor: float = 1_000_000.0) -> Optional[Dict[str, Any]]:
    if len(data) < 49:
        return None
    v_tok, v_sol, r_tok, r_sol, supply, complete = struct.unpack_from("<5QB", data, 8)
    return {"virtual_token_reserves_ui": v_tok / token_decimals_factor, "virtual_sol_reserves": v_sol / 1e9, "real_token_reserves_ui": r_tok / token_decimals_factor, "real_sol_reserves": r_sol / 1e9, "token_total_supply_ui": supply / token_decimals_factor, "complete": bool(complete)}


class PurePumpScopeGuard:
    def __init__(self, cfg: StrategyConfig, max_tracked_mints: int = 30_000) -> None:
        self.cfg, self.max_tracked_mints = cfg, max(1_000, int(max_tracked_mints))
        self._rejected_mints: "OrderedDict[str, None]" = OrderedDict()
        self._verified_opening_mints: "OrderedDict[str, None]" = OrderedDict()
        self._minted_supply_by_mint: "OrderedDict[str, float]" = OrderedDict()
        self._rejected_set, self._verified_set, self.protected_mints = set(), set(), set()
        self.rejected_non_pump_count = self.rejected_supply_count = self.rejected_opening_price_count = 0
        self.rejected_oversize_sol_count = self.rejected_non_sol_quote_count = self.rejected_mayhem_count = 0

    def protect_mint(self, mint: str) -> None:
        if mint:
            self.protected_mints.add(mint)
            self._mark_verified_opening(mint)
            self._rejected_mints.pop(mint, None)
            self._rejected_set.discard(mint)

    def _mark_rejected(self, mint: str) -> None:
        if mint in self.protected_mints:
            return
        self._rejected_mints[mint] = None
        self._rejected_mints.move_to_end(mint)
        self._rejected_set.add(mint)
        while len(self._rejected_mints) > self.max_tracked_mints:
            self._rejected_set.discard(self._rejected_mints.popitem(last=False)[0])

    def _mark_verified_opening(self, mint: str) -> None:
        self._verified_opening_mints[mint] = None
        self._verified_opening_mints.move_to_end(mint)
        self._verified_set.add(mint)
        while len(self._verified_opening_mints) > self.max_tracked_mints:
            if (old := self._verified_opening_mints.popitem(last=False)[0]) not in self.protected_mints:
                self._verified_set.discard(old)

    def _record_minted_supply(self, mint: str, add_ui: float) -> float:
        acc = self._minted_supply_by_mint[mint] = self._minted_supply_by_mint.get(mint, 0.0) + add_ui
        self._minted_supply_by_mint.move_to_end(mint)
        while len(self._minted_supply_by_mint) > self.max_tracked_mints:
            self._minted_supply_by_mint.popitem(last=False)
        return acc

    def allow_event(self, ev: ChainEvent, program_id: Optional[str] = None) -> bool:
        proto = self.cfg.protocol
        if (program_id is not None and program_id != proto.pumpfun_program_id) or not ev.mint or not ev.mint.endswith(proto.address_suffix):
            self.rejected_non_pump_count += 1
            return False
        if ev.mint in self._rejected_set:
            return False
        if ev.quote_mint and ev.quote_mint not in _SOL_QUOTE_STRS:
            self._mark_rejected(ev.mint); self.rejected_non_sol_quote_count += 1; return False
        if proto.reject_mayhem_coins and ev.is_mayhem:
            self._mark_rejected(ev.mint); self.rejected_mayhem_count += 1; return False
        if ev.kind == EventKind.MINT:
            if ev.token_amount_ui > 0:
                acc = self._record_minted_supply(ev.mint, ev.token_amount_ui)
                if acc > proto.max_mint_supply_ui:
                    self._mark_rejected(ev.mint); self.rejected_supply_count += 1; return False
                if proto.min_mint_supply_ui <= acc <= proto.max_mint_supply_ui:
                    self._mark_verified_opening(ev.mint)
            return True
        if ev.mint in self._minted_supply_by_mint:
            if not (proto.min_mint_supply_ui <= self._minted_supply_by_mint[ev.mint] <= proto.max_mint_supply_ui):
                self._mark_rejected(ev.mint); self.rejected_supply_count += 1; return False
            self._minted_supply_by_mint.pop(ev.mint, None)
            self._mark_verified_opening(ev.mint)
        if ev.kind in (EventKind.BUY, EventKind.SELL):
            if ev.sol_amount > proto.max_single_swap_sol:
                self.rejected_oversize_sol_count += 1
                return False
            if ev.mint not in self._verified_set and not ev.is_outer_pool_hint and ev.sol_amount >= proto.min_price_update_sol and ev.token_amount_ui >= proto.min_price_update_tokens_ui:
                if not (proto.inner_min_price_sol_per_m <= (ev.sol_amount / (ev.token_amount_ui * 1e-6)) <= proto.inner_max_price_sol_per_m):
                    self._mark_rejected(ev.mint); self.rejected_opening_price_count += 1; return False
                self._mark_verified_opening(ev.mint)
        return True


def parquet_row_to_chain_event(row: Dict[str, Any]) -> ChainEvent:
    sol, tok, tt = float(row["sol_amount"]), float(row["token_amount"]), int(row["trade_type"])
    return ChainEvent(
        mint=str(row["token_id"]), kind=EventKind(tt) if tt in (1, 2, 3, 8) else EventKind.TRANSFER_OR_MIGRATION,
        slot=int(row["block_id"]), block_time=int(row["block_time"]), seq_order=int(row.get("seq_order", row.get("tx_idx", 0))),
        sol_amount=sol, token_amount_ui=tok, raw_lamports=int(round(sol * 1e9)), raw_token_units=int(round(tok * 1e6)),
        trader_wallet=str(row.get("trader_wallet") or ""), caller=str(row.get("caller") or ""), receiver=str(row.get("receiver") or ""),
        ori_sender=str(row.get("ori_sender") or ""), gas_lamports=int(row.get("gas_lamports", 5000)), is_outer_pool_hint=bool(row.get("is_outer_pool", False)),
        precomputed_price_sol_per_m=float(row["price_sol_per_m"]) if "price_sol_per_m" in row else None,
        precomputed_vwap_sol_per_m=float(row["live_vwap_sol_per_m"]) if "live_vwap_sol_per_m" in row else None,
        precomputed_curve_pct=float(row["curve_pct"]) if "curve_pct" in row else None,
        precomputed_is_valid_swap=bool(row["is_valid_swap"]) if "is_valid_swap" in row else None,
    )


def raw_json_records_to_events(records: Iterable[Dict[str, Any]], fallback_mint: str = "") -> List[ChainEvent]:
    rec_list, events, inferred_mint = list(records), [], fallback_mint
    num = lambda v, d=0: int(float(str(v or d).replace(",", "") or d))
    for idx, r in enumerate(rec_list):
        if (tt := num(r.get("trade_type"))) not in (1, 2, 3, 8):
            continue
        lam, tok = num(r.get("amount_coin")), num(r.get("amount_token"))
        caller, rcv, ori, tid = str(r.get("caller") or "").strip(), str(r.get("receiver") or "").strip(), str(r.get("ori_sender") or "").strip(), str(r.get("token_address") or "").strip()
        if tt == 8 and rcv and rcv != "0x0" and not tid:
            inferred_mint = rcv
        events.append(ChainEvent(mint=tid or inferred_mint, kind=EventKind(tt), slot=num(r.get("block_id")), block_time=num(r.get("block_time")), seq_order=len(rec_list) - 1 - idx, sol_amount=lam / 1e9, token_amount_ui=tok / 1e6, raw_lamports=lam, raw_token_units=tok, trader_wallet=ori if (ori and ori != "0x0") else caller, caller=caller, receiver=rcv, ori_sender=ori, gas_lamports=num(r.get("gas"), 5000)))
    for ev in events:
        if not ev.mint and inferred_mint:
            ev.mint = inferred_mint
    events.sort(key=lambda e: (0 if e.kind == EventKind.MINT else 1, e.slot, e.seq_order))
    return events
