"""Pure Pump.fun Inner-Pool 4-Fold ScopeGuard, Anchor Event Decoder & Replay Normalizer."""

from __future__ import annotations

import base64
import hashlib
import struct
from typing import Any, Dict, Iterable, List, Optional, Set

from pump_aegis.config import StrategyConfig
from pump_aegis.models import ChainEvent, EventKind

# Standard Base58 alphabet for encoding 32-byte Solana Pubkeys from raw Borsh logs/accounts
_B58_ALPHABET = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"

# Anchor 8-byte discriminators for Pump.fun instructions & events
ANCHOR_DISC_CREATE = hashlib.sha256(b"global:create").digest()[:8]
ANCHOR_DISC_BUY = hashlib.sha256(b"global:buy").digest()[:8]
ANCHOR_DISC_SELL = hashlib.sha256(b"global:sell").digest()[:8]
ANCHOR_DISC_TRADE_EVENT = hashlib.sha256(b"event:TradeEvent").digest()[:8]
ANCHOR_DISC_CREATE_EVENT = hashlib.sha256(b"event:CreateEvent").digest()[:8]
ANCHOR_DISC_COMPLETE_EVENT = hashlib.sha256(b"event:CompleteEvent").digest()[:8]


def b58encode_32(raw32: bytes) -> str:
    """Encode a 32-byte Solana public key into canonical Base58 string."""
    n = int.from_bytes(raw32, "big")
    chars = bytearray()
    while n > 0:
        n, rem = divmod(n, 58)
        chars.append(_B58_ALPHABET[rem])
    leading_zeros = len(raw32) - len(raw32.lstrip(b"\x00"))
    return (b"1" * leading_zeros + chars[::-1]).decode("ascii")


def b58decode(addr: str) -> bytes:
    """Decode a Base58 Solana public key or signature into raw bytes."""
    n = 0
    for ch in addr.encode("ascii"):
        idx = _B58_ALPHABET.find(ch)
        if idx < 0:
            raise ValueError(f"Invalid base58 char in {addr!r}")
        n = n * 58 + idx
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big") if n > 0 else b""
    leading_ones = len(addr) - len(addr.lstrip("1"))
    return b"\x00" * leading_ones + raw


def decode_bonding_curve_pda_account(data: bytes, token_decimals_factor: float = 1_000_000.0) -> Optional[Dict[str, Any]]:
    """Decode Pump.fun BondingCurve PDA account state (49 bytes: 8B disc + 5 * u64 + 1B complete).

    Enables 100%-precision curve_pct formula (Spec 3.2.4):
      curve_pct = clamp((1.0 - real_token_reserves_ui / 793_100_000.0) * 100.0, 0.0, 100.0)
    """
    if len(data) < 49:
        return None
    v_tok, v_sol, r_tok, r_sol, supply, complete = struct.unpack_from("<5QB", data, 8)
    return {
        "virtual_token_reserves_ui": v_tok / token_decimals_factor,
        "virtual_sol_reserves": v_sol / 1_000_000_000.0,
        "real_token_reserves_ui": r_tok / token_decimals_factor,
        "real_sol_reserves": r_sol / 1_000_000_000.0,
        "token_total_supply_ui": supply / token_decimals_factor,
        "complete": bool(complete),
    }


def decode_pumpfun_anchor_log_data(
    b64_payload: str,
    slot: int,
    block_time: int,
    tx_sig: str = "",
    gas_lamports: int = 5000,
    seq_order: int = 0,
) -> Optional[ChainEvent]:
    """Decode `Program data: <base64>` emitted by `6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P`."""
    try:
        raw = base64.b64decode(b64_payload)
    except Exception:
        return None
    if len(raw) < 16:
        return None
    disc = raw[:8]

    # TradeEvent layout: 8B disc | 32B mint | 8B solAmount | 8B tokenAmount | 1B isBuy | 32B user | 8B ts
    # Optional trailing reserves: 8B vSol | 8B vTok | 8B rSol | 8B rTok (total 121 or 129 bytes)
    if disc == ANCHOR_DISC_TRADE_EVENT and len(raw) >= 97:
        mint = b58encode_32(raw[8:40])
        sol_lamports, tok_raw, is_buy = struct.unpack_from("<QQB", raw, 40)
        user = b58encode_32(raw[57:89])
        ev_ts = struct.unpack_from("<q", raw, 89)[0]
        r_tok_ui: Optional[float] = None
        if len(raw) >= 129:
            _, _, _, r_tok_raw = struct.unpack_from("<4Q", raw, 97)
            r_tok_ui = float(r_tok_raw) / 1_000_000.0
        return ChainEvent(
            mint=mint,
            kind=EventKind.BUY if is_buy else EventKind.SELL,
            slot=slot,
            block_time=int(ev_ts) if ev_ts > 0 else block_time,
            seq_order=seq_order,
            tx_sig=tx_sig,
            sol_amount=float(sol_lamports) / 1_000_000_000.0,
            token_amount_ui=float(tok_raw) / 1_000_000.0,
            raw_lamports=int(sol_lamports),
            raw_token_units=int(tok_raw),
            trader_wallet=user,
            caller=user,
            ori_sender=user,
            gas_lamports=gas_lamports,
            real_token_reserves_ui=r_tok_ui,
        )

    # CompleteEvent layout: 8B disc | 32B user | 32B mint | 32B bondingCurve | 8B ts
    if disc == ANCHOR_DISC_COMPLETE_EVENT and len(raw) >= 112:
        user = b58encode_32(raw[8:40])
        mint = b58encode_32(raw[40:72])
        ev_ts = struct.unpack_from("<q", raw, 104)[0]
        return ChainEvent(
            mint=mint,
            kind=EventKind.TRANSFER_OR_MIGRATION,
            slot=slot,
            block_time=int(ev_ts) if ev_ts > 0 else block_time,
            seq_order=seq_order,
            tx_sig=tx_sig,
            token_amount_ui=206_900_000.0,
            trader_wallet="39azUYFWPz3VHgKCf3VChUwbpURdCHRxjWVowf5jUJjg",
            caller="BONDING_CURVE_PDA",
            receiver=user,
            ori_sender="39azUYFWPz3VHgKCf3VChUwbpURdCHRxjWVowf5jUJjg",
            gas_lamports=gas_lamports,
        )

    return None


class PurePumpScopeGuard:
    """Chapter 3.2 Pure Pump.fun Inner-Pool 4-Fold Ingestion Guard.

    Filters out:
      1. Non-Pump.fun mints (not targeting PUMPFUN_PROGRAM_ID or not ending with 'pump')
      2. Custom non-standard supply mints outside [900M, 1,100M] UI tokens
      3. Old already-graduated outer-pool AMM tokens whose opening swap price falls outside [0.020, 0.550] SOL/M
         or anomalous non-SOL quote rows (> 120.0 SOL single swap)
    """

    def __init__(self, cfg: StrategyConfig) -> None:
        self.cfg = cfg
        self._rejected_mints: Set[str] = set()
        self._verified_opening_mints: Set[str] = set()
        self._minted_supply_by_mint: Dict[str, float] = {}
        self.rejected_non_pump_count: int = 0
        self.rejected_supply_count: int = 0
        self.rejected_opening_price_count: int = 0
        self.rejected_oversize_sol_count: int = 0

    def allow_event(self, ev: ChainEvent, program_id: Optional[str] = None) -> bool:
        proto = self.cfg.protocol
        if program_id is not None and program_id != proto.pumpfun_program_id:
            self.rejected_non_pump_count += 1
            return False

        if not ev.mint or not ev.mint.endswith(proto.address_suffix):
            self.rejected_non_pump_count += 1
            return False

        if ev.mint in self._rejected_mints:
            return False

        if ev.kind == EventKind.MINT:
            if ev.token_amount_ui > 0:
                acc = self._minted_supply_by_mint.get(ev.mint, 0.0) + ev.token_amount_ui
                self._minted_supply_by_mint[ev.mint] = acc
                if acc > proto.max_mint_supply_ui:
                    self._rejected_mints.add(ev.mint)
                    self.rejected_supply_count += 1
                    return False
            return True

        # Enforce total genesis minted supply in [900M, 1,100M] once swaps/transfers begin
        if ev.mint in self._minted_supply_by_mint:
            acc_supply = self._minted_supply_by_mint[ev.mint]
            if not (proto.min_mint_supply_ui <= acc_supply <= proto.max_mint_supply_ui):
                self._rejected_mints.add(ev.mint)
                self.rejected_supply_count += 1
                return False

        if ev.kind in (EventKind.BUY, EventKind.SELL):
            if ev.sol_amount > proto.max_single_swap_sol:
                self.rejected_oversize_sol_count += 1
                return False

            # Validate opening non-dust swap price lies on the inner bonding curve [0.020, 0.550] SOL/M
            if (
                ev.mint not in self._verified_opening_mints
                and not ev.is_outer_pool_hint
                and ev.sol_amount >= proto.min_price_update_sol
                and ev.token_amount_ui >= proto.min_price_update_tokens_ui
            ):
                price_sol_per_m = ev.sol_amount / (ev.token_amount_ui / 1_000_000.0)
                if not (proto.inner_min_price_sol_per_m <= price_sol_per_m <= proto.inner_max_price_sol_per_m):
                    self._rejected_mints.add(ev.mint)
                    self.rejected_opening_price_count += 1
                    return False
                self._verified_opening_mints.add(ev.mint)

        return True


def parquet_row_to_chain_event(row: Dict[str, Any]) -> ChainEvent:
    """Convert an ETL ZSTD Parquet row into a normalized ChainEvent (strictly stripping audit labels)."""
    sol = float(row["sol_amount"])
    tok = float(row["token_amount"])
    tt = int(row["trade_type"])
    kind = EventKind(tt) if tt in (1, 2, 3, 8) else EventKind.TRANSFER_OR_MIGRATION
    return ChainEvent(
        mint=str(row["token_id"]),
        kind=kind,
        slot=int(row["block_id"]),
        block_time=int(row["block_time"]),
        seq_order=int(row.get("seq_order", row.get("tx_idx", 0))),
        sol_amount=sol,
        token_amount_ui=tok,
        raw_lamports=int(round(sol * 1_000_000_000.0)),
        raw_token_units=int(round(tok * 1_000_000.0)),
        trader_wallet=str(row.get("trader_wallet") or ""),
        caller=str(row.get("caller") or ""),
        receiver=str(row.get("receiver") or ""),
        ori_sender=str(row.get("ori_sender") or ""),
        gas_lamports=int(row.get("gas_lamports", 5000)),
        is_outer_pool_hint=bool(row.get("is_outer_pool", False)),
        precomputed_price_sol_per_m=float(row["price_sol_per_m"]) if "price_sol_per_m" in row else None,
        precomputed_vwap_sol_per_m=float(row["live_vwap_sol_per_m"]) if "live_vwap_sol_per_m" in row else None,
        precomputed_curve_pct=float(row["curve_pct"]) if "curve_pct" in row else None,
        precomputed_is_valid_swap=bool(row["is_valid_swap"]) if "is_valid_swap" in row else None,
    )


def raw_json_records_to_events(records: Iterable[Dict[str, Any]], fallback_mint: str = "") -> List[ChainEvent]:
    """Convert raw Pump.fun transaction JSON records into chronologically sorted ChainEvents."""
    rec_list = list(records)
    n_rows = len(rec_list)
    events: List[ChainEvent] = []
    inferred_mint = fallback_mint

    for idx, r in enumerate(rec_list):
        tt = int(str(r.get("trade_type") or 0).replace(",", "") or 0)
        if tt not in (1, 2, 3, 8):
            continue
        lamports = int(float(str(r.get("amount_coin") or 0).replace(",", "") or 0))
        tok_raw = int(float(str(r.get("amount_token") or 0).replace(",", "") or 0))
        slot = int(float(str(r.get("block_id") or 0).replace(",", "") or 0))
        btime = int(float(str(r.get("block_time") or 0).replace(",", "") or 0))
        gas = int(float(str(r.get("gas") or 5000).replace(",", "") or 5000))
        caller = str(r.get("caller") or "").strip()
        receiver = str(r.get("receiver") or "").strip()
        ori_sender = str(r.get("ori_sender") or "").strip()
        tid = str(r.get("token_address") or "").strip()
        if tt == 8 and receiver and receiver != "0x0" and not tid:
            inferred_mint = receiver
        mint = tid or inferred_mint
        trader = ori_sender if ori_sender and ori_sender != "0x0" else caller
        events.append(
            ChainEvent(
                mint=mint,
                kind=EventKind(tt),
                slot=slot,
                block_time=btime,
                seq_order=n_rows - 1 - idx,
                sol_amount=lamports / 1_000_000_000.0,
                token_amount_ui=tok_raw / 1_000_000.0,
                raw_lamports=lamports,
                raw_token_units=tok_raw,
                trader_wallet=trader,
                caller=caller,
                receiver=receiver,
                ori_sender=ori_sender,
                gas_lamports=gas,
            )
        )

    for ev in events:
        if not ev.mint and inferred_mint:
            ev.mint = inferred_mint

    events.sort(key=lambda e: (0 if e.kind == EventKind.MINT else 1, e.slot, e.seq_order))
    return events
