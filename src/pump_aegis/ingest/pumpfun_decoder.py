"""Pure Pump.fun Inner-Pool 4-Fold ScopeGuard, Anchor Event Decoder & Replay Normalizer."""

from __future__ import annotations

import base64
from collections import OrderedDict
import hashlib
import struct
from typing import Any, Dict, Iterable, List, Optional

from pump_aegis.config import StrategyConfig
from pump_aegis.models import ChainEvent, EventKind

# Standard Base58 alphabet for encoding 32-byte Solana Pubkeys from raw Borsh logs/accounts
_B58_ALPHABET = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
DEFAULT_PUMPFUN_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"

# Anchor 8-byte discriminators for Pump.fun instructions & events
ANCHOR_DISC_CREATE = hashlib.sha256(b"global:create").digest()[:8]
ANCHOR_DISC_BUY = hashlib.sha256(b"global:buy").digest()[:8]
ANCHOR_DISC_SELL = hashlib.sha256(b"global:sell").digest()[:8]
ANCHOR_DISC_TRADE_EVENT = hashlib.sha256(b"event:TradeEvent").digest()[:8]
ANCHOR_DISC_CREATE_EVENT = hashlib.sha256(b"event:CreateEvent").digest()[:8]
ANCHOR_DISC_COMPLETE_EVENT = hashlib.sha256(b"event:CompleteEvent").digest()[:8]
ANCHOR_DISC_COMPLETE_MIGRATION_EVENT = hashlib.sha256(b"event:CompletePumpAmmMigrationEvent").digest()[:8]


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
    """Decode `Program data: <base64>` emitted by `6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P`.

    Supports the full current IDL layouts (TradeEvent with fee/creator/quote fields, CreateEvent v2 with
    token_program / mayhem / cashback flags) while staying backward-compatible with legacy short layouts.
    """
    try:
        raw = base64.b64decode(b64_payload)
    except Exception:
        return None
    if len(raw) < 16:
        return None
    disc = raw[:8]
    if disc == ANCHOR_DISC_TRADE_EVENT and len(raw) >= 97:
        return _decode_trade_event(raw, slot, block_time, tx_sig, gas_lamports, seq_order)
    if disc == ANCHOR_DISC_CREATE_EVENT:
        return _decode_create_event(raw, slot, block_time, tx_sig, gas_lamports, seq_order)

    # CompleteEvent layout: 8B disc | 32B user | 32B mint | 32B bondingCurve | 8B ts [| 32B quote_mint]
    if disc == ANCHOR_DISC_COMPLETE_EVENT and len(raw) >= 112:
        user = b58encode_32(raw[8:40])
        mint = b58encode_32(raw[40:72])
        ev_ts = struct.unpack_from("<q", raw, 104)[0]
        quote_mint = b58encode_32(raw[112:144]) if len(raw) >= 144 else ""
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
            quote_mint=quote_mint,
        )

    # CompletePumpAmmMigrationEvent layout: 8B disc | 32B user | 32B mint | u64 mint_amt | u64 sol_amt | u64 fee | 32B curve | i64 ts
    if disc == ANCHOR_DISC_COMPLETE_MIGRATION_EVENT and len(raw) >= 136:
        user = b58encode_32(raw[8:40])
        mint = b58encode_32(raw[40:72])
        mint_amt_raw = struct.unpack_from("<Q", raw, 72)[0]
        ev_ts = struct.unpack_from("<q", raw, 128)[0]
        quote_mint = b58encode_32(raw[168:200]) if len(raw) >= 200 else ""
        return ChainEvent(
            mint=mint,
            kind=EventKind.TRANSFER_OR_MIGRATION,
            slot=slot,
            block_time=int(ev_ts) if ev_ts > 0 else block_time,
            seq_order=seq_order,
            tx_sig=tx_sig,
            token_amount_ui=float(mint_amt_raw) / 1_000_000.0 if mint_amt_raw > 0 else 206_900_000.0,
            trader_wallet="39azUYFWPz3VHgKCf3VChUwbpURdCHRxjWVowf5jUJjg",
            caller="MIGRATION_PDA",
            receiver=user,
            ori_sender="39azUYFWPz3VHgKCf3VChUwbpURdCHRxjWVowf5jUJjg",
            gas_lamports=gas_lamports,
            quote_mint=quote_mint,
        )

    return None


class _BorshReader:
    __slots__ = ("buf", "off")

    def __init__(self, buf: bytes, off: int = 8) -> None:
        self.buf = buf
        self.off = off

    def remaining(self) -> int:
        return len(self.buf) - self.off

    def u8(self) -> int:
        v = self.buf[self.off]
        self.off += 1
        return v

    def boolean(self) -> bool:
        return self.u8() != 0

    def u16(self) -> int:
        v = struct.unpack_from("<H", self.buf, self.off)[0]
        self.off += 2
        return v

    def u32(self) -> int:
        v = struct.unpack_from("<I", self.buf, self.off)[0]
        self.off += 4
        return v

    def u64(self) -> int:
        v = struct.unpack_from("<Q", self.buf, self.off)[0]
        self.off += 8
        return v

    def i64(self) -> int:
        v = struct.unpack_from("<q", self.buf, self.off)[0]
        self.off += 8
        return v

    def pubkey(self) -> str:
        if self.remaining() < 32:
            raise struct.error("short pubkey")
        v = b58encode_32(self.buf[self.off : self.off + 32])
        self.off += 32
        return v

    def string(self) -> str:
        n = self.u32()
        if n > 512 or self.remaining() < n:
            raise struct.error("bad string len")
        v = self.buf[self.off : self.off + n].decode("utf-8", errors="replace")
        self.off += n
        return v


def _decode_trade_event(
    raw: bytes, slot: int, block_time: int, tx_sig: str, gas_lamports: int, seq_order: int
) -> ChainEvent:
    # Fixed head: mint | sol_amount | token_amount | is_buy | user | timestamp  (89 bytes after disc)
    mint = b58encode_32(raw[8:40])
    sol_lamports, tok_raw, is_buy = struct.unpack_from("<QQB", raw, 40)
    user = b58encode_32(raw[57:89])
    ev_ts = struct.unpack_from("<q", raw, 89)[0]
    ev = ChainEvent(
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
    )
    if len(raw) < 129:
        return ev
    v_sol, v_tok, _r_sol, r_tok = struct.unpack_from("<4Q", raw, 97)
    ev.virtual_sol_reserves_lamports = int(v_sol)
    ev.virtual_token_reserves_raw = int(v_tok)
    ev.real_token_reserves_ui = float(r_tok) / 1_000_000.0
    rd = _BorshReader(raw, 129)
    try:
        rd.pubkey()  # fee_recipient
        fee_bps = rd.u64()
        rd.u64()  # fee
        ev.creator = rd.pubkey()
        creator_fee_bps = rd.u64()
        rd.u64()  # creator_fee
        ev.fee_bps_total = int(fee_bps + creator_fee_bps)
        rd.boolean()  # track_volume
        rd.u64()
        rd.u64()
        rd.u64()
        rd.i64()
        ev.ix_name = rd.string()
        ev.is_mayhem = rd.boolean()
        cashback_bps = rd.u64()
        rd.u64()
        buyback_bps = rd.u64()
        rd.u64()
        ev.is_cashback = cashback_bps > 0
        ev.buyback_bps = int(buyback_bps)
        # NOTE: On-chain `buyback_fee` is split out of `protocol_fee` (`fee * buyback_bps / 10_000`),
        # NOT charged on top of `fee_bps + creator_fee_bps`! Never add `buyback_bps` (e.g. 5000) to `fee_bps_total`.
        ev.fee_bps_total = int(fee_bps + creator_fee_bps)
        n_sh = rd.u32()
        if n_sh > 64:
            raise struct.error("bad shareholders len")
        rd.off += 34 * n_sh
        ev.quote_mint = rd.pubkey()
        if rd.remaining() >= 24:
            ev.quote_amount_raw = rd.u64()
            ev.virtual_quote_reserves_raw = rd.u64()
            ev.real_quote_reserves_raw = rd.u64()
    except (struct.error, IndexError):
        pass
    return ev


def _decode_create_event(
    raw: bytes, slot: int, block_time: int, tx_sig: str, gas_lamports: int, seq_order: int
) -> Optional[ChainEvent]:
    rd = _BorshReader(raw, 8)
    try:
        raw_name = rd.string().replace("\x00", "").strip()[:64]
        raw_symbol = rd.string().replace("\x00", "").strip()[:24]
        rd.string()  # uri
        mint = rd.pubkey()
        rd.pubkey()  # bonding_curve
        user = rd.pubkey()
        creator = rd.pubkey()
        ts = rd.i64()
        v_tok = rd.u64()
        v_sol = rd.u64()
        rd.u64()  # real_token_reserves
        supply_raw = rd.u64()
    except (struct.error, IndexError):
        return None
    ev = ChainEvent(
        mint=mint,
        kind=EventKind.MINT,
        slot=slot,
        block_time=int(ts) if ts > 0 else block_time,
        seq_order=seq_order,
        tx_sig=tx_sig,
        token_amount_ui=float(supply_raw) / 1_000_000.0,
        raw_token_units=int(supply_raw),
        trader_wallet=user,
        caller=user,
        ori_sender=user,
        receiver=mint,
        gas_lamports=gas_lamports,
        virtual_sol_reserves_lamports=int(v_sol),
        virtual_token_reserves_raw=int(v_tok),
        creator=creator,
        token_name=raw_name,
        token_symbol=raw_symbol,
    )
    try:
        ev.token_program = rd.pubkey()
        ev.is_mayhem = rd.boolean()
        ev.is_cashback = rd.boolean()
        ev.quote_mint = rd.pubkey()
    except (struct.error, IndexError):
        if not ev.token_program:
            ev.token_program = _LEGACY_TOKEN_PROGRAM
    return ev


_LEGACY_TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
_SOL_QUOTE_STRS = frozenset({"", "11111111111111111111111111111111", "So11111111111111111111111111111111111111112"})


def decode_program_logs(
    logs: Iterable[str],
    slot: int,
    tx_sig: str = "",
    gas_lamports: Optional[int] = None,
    fallback_block_time: int = 0,
    seq_start: int = 0,
    source: str = "",
    expected_program_id: str = DEFAULT_PUMPFUN_PROGRAM_ID,
    require_program_context: bool = False,
) -> List[ChainEvent]:
    """Decode every authentic Pump.fun Anchor event inside one transaction's log messages.

    Tracks the Solana SVM runtime `Program <id> invoke [<depth>]` / `Program <id> success` call stack
    so arbitrary third-party contracts that merely mention `6EF8rrect...` in accounts cannot spoof
    `Program data:` TradeEvent / CreateEvent logs via `sol_log_data`.
    """
    out: List[ChainEvent] = []
    seq = seq_start
    gas = int(gas_lamports) if gas_lamports is not None else 5000
    call_stack: List[str] = []
    saw_invoke_frame = False

    for line in logs:
        if line.startswith("Program ") and not line.startswith(("Program data: ", "Program log: ", "Program consumption: ", "Program return: ")):
            parts = line.split()
            if len(parts) >= 3:
                prog_id, verb = parts[1], parts[2]
                if verb == "invoke":
                    saw_invoke_frame = True
                    call_stack.append(prog_id)
                    continue
                if verb in ("success", "failed:"):
                    if call_stack and call_stack[-1] == prog_id:
                        call_stack.pop()
                    elif prog_id in call_stack:
                        while call_stack and call_stack[-1] != prog_id:
                            call_stack.pop()
                        if call_stack:
                            call_stack.pop()
                    continue

        if not line.startswith("Program data: "):
            continue

        # Enforce active CPI frame provenance whenever SVM invoke headers exist (100% of real Solana txs)
        # or when explicitly requested. Bare unit-test fixtures without `invoke` lines remain supported.
        if saw_invoke_frame or require_program_context:
            if not call_stack or call_stack[-1] != expected_program_id:
                continue

        seq += 1
        ev = decode_pumpfun_anchor_log_data(
            b64_payload=line[len("Program data: ") :].strip(),
            slot=slot,
            block_time=fallback_block_time,
            tx_sig=tx_sig,
            gas_lamports=gas,
            seq_order=seq,
        )
        if ev is not None:
            ev.source = source
            out.append(ev)
    return out


class PurePumpScopeGuard:
    """Chapter 3.2 Pure Pump.fun Inner-Pool 4-Fold Ingestion Guard.

    Filters out:
      1. Non-Pump.fun mints (not targeting PUMPFUN_PROGRAM_ID or not ending with 'pump')
      2. Custom non-standard supply mints outside [900M, 1,100M] UI tokens
      3. Old already-graduated outer-pool AMM tokens whose opening swap price falls outside [0.020, 0.550] SOL/M
         or anomalous non-SOL quote rows (> 120.0 SOL single swap)
    """

    def __init__(self, cfg: StrategyConfig, max_tracked_mints: int = 30_000) -> None:
        self.cfg = cfg
        self.max_tracked_mints = max(1_000, int(max_tracked_mints))
        self._rejected_mints: "OrderedDict[str, None]" = OrderedDict()
        self._verified_opening_mints: "OrderedDict[str, None]" = OrderedDict()
        self._minted_supply_by_mint: "OrderedDict[str, float]" = OrderedDict()
        self.rejected_non_pump_count: int = 0
        self.rejected_supply_count: int = 0
        self.rejected_opening_price_count: int = 0
        self.rejected_oversize_sol_count: int = 0
        self.rejected_non_sol_quote_count: int = 0
        self.rejected_mayhem_count: int = 0

    def _mark_rejected(self, mint: str) -> None:
        self._rejected_mints[mint] = None
        self._rejected_mints.move_to_end(mint)
        while len(self._rejected_mints) > self.max_tracked_mints:
            self._rejected_mints.popitem(last=False)

    def _mark_verified_opening(self, mint: str) -> None:
        self._verified_opening_mints[mint] = None
        self._verified_opening_mints.move_to_end(mint)
        while len(self._verified_opening_mints) > self.max_tracked_mints:
            self._verified_opening_mints.popitem(last=False)

    def _record_minted_supply(self, mint: str, add_ui: float) -> float:
        acc = self._minted_supply_by_mint.get(mint, 0.0) + add_ui
        self._minted_supply_by_mint[mint] = acc
        self._minted_supply_by_mint.move_to_end(mint)
        while len(self._minted_supply_by_mint) > self.max_tracked_mints:
            self._minted_supply_by_mint.popitem(last=False)
        return acc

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

        # Strategy is calibrated on SOL-paired standard curves only: reject non-SOL quote & Mayhem agent pools.
        if ev.quote_mint and ev.quote_mint not in _SOL_QUOTE_STRS:
            self._mark_rejected(ev.mint)
            self.rejected_non_sol_quote_count += 1
            return False

        if proto.reject_mayhem_coins and ev.is_mayhem:
            self._mark_rejected(ev.mint)
            self.rejected_mayhem_count += 1
            return False

        if ev.kind == EventKind.MINT:
            if ev.token_amount_ui > 0:
                acc = self._record_minted_supply(ev.mint, ev.token_amount_ui)
                if acc > proto.max_mint_supply_ui:
                    self._mark_rejected(ev.mint)
                    self.rejected_supply_count += 1
                    return False
            return True

        # Enforce total genesis minted supply in [900M, 1,100M] once swaps/transfers begin
        if ev.mint in self._minted_supply_by_mint:
            acc_supply = self._minted_supply_by_mint[ev.mint]
            if not (proto.min_mint_supply_ui <= acc_supply <= proto.max_mint_supply_ui):
                self._mark_rejected(ev.mint)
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
                    self._mark_rejected(ev.mint)
                    self.rejected_opening_price_count += 1
                    return False
                self._mark_verified_opening(ev.mint)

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
