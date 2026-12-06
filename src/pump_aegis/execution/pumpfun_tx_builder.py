"""Pump.fun Anchor Instruction Encoder (`buy` / `sell`) & ComputeBudget Priority Fee Builder."""

from __future__ import annotations

from dataclasses import dataclass
import math
import struct
from typing import Dict, List

from pump_aegis.ingest.pumpfun_decoder import ANCHOR_DISC_BUY, ANCHOR_DISC_SELL

# Canonical Pump.fun & Solana System Accounts
PUMPFUN_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMPFUN_GLOBAL_PDA = "4wTV1YmiEkRvAtNtsSGPtUrqRYQMe5SKy2uB4Jjaxnjf"
PUMPFUN_FEE_RECIPIENT = "CebN5WGQ4jvEPvsVU4EoHEpgzq1VV7AbicfhtW4xC9iM"
PUMPFUN_EVENT_AUTHORITY = "Ce6TQqeHC9p8KetsN6JsjHK7UTZk7nasjjnr7XxXp9F1"
COMPUTE_BUDGET_PROGRAM_ID = "ComputeBudget111111111111111111111111111111"
TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
SYSTEM_PROGRAM_ID = "11111111111111111111111111111111"


@dataclass(frozen=True, slots=True)
class EncodedInstructionSpec:
    program_id: str
    data: bytes
    accounts: List[Dict[str, object]]


def encode_pumpfun_buy_ix_data(token_amount_raw: int, max_sol_cost_lamports: int) -> bytes:
    """Encode Pump.fun Anchor `buy(amount: u64, max_sol_cost: u64)` 24-byte payload."""
    if token_amount_raw <= 0 or max_sol_cost_lamports <= 0:
        raise ValueError("token_amount_raw and max_sol_cost_lamports must be > 0")
    return ANCHOR_DISC_BUY + struct.pack("<QQ", int(token_amount_raw), int(max_sol_cost_lamports))


def encode_pumpfun_sell_ix_data(token_amount_raw: int, min_sol_output_lamports: int) -> bytes:
    """Encode Pump.fun Anchor `sell(amount: u64, min_sol_output: u64)` 24-byte payload."""
    if token_amount_raw <= 0 or min_sol_output_lamports < 0:
        raise ValueError("Invalid sell instruction bounds")
    return ANCHOR_DISC_SELL + struct.pack("<QQ", int(token_amount_raw), int(min_sol_output_lamports))


def encode_set_compute_unit_limit(units: int = 120_000) -> EncodedInstructionSpec:
    return EncodedInstructionSpec(
        program_id=COMPUTE_BUDGET_PROGRAM_ID,
        data=struct.pack("<BI", 2, int(units)),
        accounts=[],
    )


def encode_set_compute_unit_price(micro_lamports_per_cu: int) -> EncodedInstructionSpec:
    return EncodedInstructionSpec(
        program_id=COMPUTE_BUDGET_PROGRAM_ID,
        data=struct.pack("<BQ", 3, int(max(0, micro_lamports_per_cu))),
        accounts=[],
    )


def compute_buy_bounds(
    order_sol: float,
    signal_price_sol_per_m: float,
    max_slippage_pct: float,
) -> Dict[str, int]:
    """Compute exact `token_amount_raw` and `max_sol_cost_lamports` hard slippage cap."""
    expected_tokens_ui = (order_sol / signal_price_sol_per_m) * 1_000_000.0
    token_amount_raw = max(1, int(math.floor(expected_tokens_ui * 1_000_000.0)))
    max_sol_lamports = int(math.ceil(order_sol * (1.0 + max_slippage_pct) * 1_000_000_000.0))
    return {
        "token_amount_raw": token_amount_raw,
        "max_sol_cost_lamports": max_sol_lamports,
    }


def compute_sell_bounds(
    held_token_amount_raw: int,
    sell_fraction: float,
    trigger_price_sol_per_m: float,
    max_slippage_pct: float,
) -> Dict[str, int]:
    """Compute exact `token_amount_raw` and `min_sol_output_lamports` (0 when slippage >= 100% emergency sweep)."""
    sell_raw = max(1, int(math.floor(held_token_amount_raw * min(1.0, max(0.01, sell_fraction)))))
    if max_slippage_pct >= 0.999:
        min_sol_lamports = 0
    else:
        tokens_m = (sell_raw / 1_000_000.0) / 1_000_000.0
        expected_sol = tokens_m * trigger_price_sol_per_m * 0.99
        min_sol_lamports = max(0, int(math.floor(expected_sol * (1.0 - max_slippage_pct) * 1_000_000_000.0)))
    return {
        "token_amount_raw": sell_raw,
        "min_sol_output_lamports": min_sol_lamports,
    }
