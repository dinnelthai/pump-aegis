"""Pump.fun Anchor Instruction Encoder (`buy` / `sell`) & ComputeBudget Priority Fee Builder."""

from __future__ import annotations

from dataclasses import make_dataclass
import math
import struct
from typing import Dict, List

from pump_aegis.ingest.pumpfun_decoder import ANCHOR_DISC_BUY, ANCHOR_DISC_SELL

PUMPFUN_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMPFUN_GLOBAL_PDA = "4wTV1YmiEkRvAtNtsSGPtUrqRYQMe5SKy2uB4Jjaxnjf"
PUMPFUN_FEE_RECIPIENT = "CebN5WGQ4jvEPvsVU4EoHEpgzq1VV7AbicfhtW4xC9iM"
PUMPFUN_EVENT_AUTHORITY = "Ce6TQqeHC9p8KetsN6JsjHK7UTZk7nasjjnr7XxXp9F1"
COMPUTE_BUDGET_PROGRAM_ID = "ComputeBudget111111111111111111111111111111"
TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
SYSTEM_PROGRAM_ID = "11111111111111111111111111111111"

EncodedInstructionSpec = make_dataclass("EncodedInstructionSpec", (("program_id", str), ("data", bytes), ("accounts", List[Dict[str, object]])), frozen=True, slots=True)


def encode_pumpfun_buy_ix_data(token_amount_raw: int, max_sol_cost_lamports: int) -> bytes:
    if token_amount_raw <= 0 or max_sol_cost_lamports <= 0: raise ValueError("token_amount_raw and max_sol_cost_lamports must be > 0")
    return ANCHOR_DISC_BUY + struct.pack("<QQ", int(token_amount_raw), int(max_sol_cost_lamports))


def encode_pumpfun_sell_ix_data(token_amount_raw: int, min_sol_output_lamports: int) -> bytes:
    if token_amount_raw <= 0 or min_sol_output_lamports < 0: raise ValueError("Invalid sell instruction bounds")
    return ANCHOR_DISC_SELL + struct.pack("<QQ", int(token_amount_raw), int(min_sol_output_lamports))


def encode_set_compute_unit_limit(units: int = 120_000) -> EncodedInstructionSpec:
    return EncodedInstructionSpec(COMPUTE_BUDGET_PROGRAM_ID, struct.pack("<BI", 2, int(units)), [])


def encode_set_compute_unit_price(micro_lamports_per_cu: int) -> EncodedInstructionSpec:
    return EncodedInstructionSpec(COMPUTE_BUDGET_PROGRAM_ID, struct.pack("<BQ", 3, int(max(0, micro_lamports_per_cu))), [])


def compute_buy_bounds(order_sol: float, signal_price_sol_per_m: float, max_slippage_pct: float) -> Dict[str, int]:
    return {"token_amount_raw": max(1, int(math.floor((order_sol / signal_price_sol_per_m) * 1e12))), "max_sol_cost_lamports": int(math.ceil(order_sol * (1.0 + max_slippage_pct) * 1e9))}


def compute_sell_bounds(held_token_amount_raw: int, sell_fraction: float, trigger_price_sol_per_m: float, max_slippage_pct: float) -> Dict[str, int]:
    sell_raw = max(1, int(math.floor(held_token_amount_raw * min(1.0, max(0.01, sell_fraction)))))
    min_lam = 0 if max_slippage_pct >= 0.999 else max(0, int(math.floor((sell_raw / 1e12) * trigger_price_sol_per_m * 0.99 * (1.0 - max_slippage_pct) * 1e9)))
    return {"token_amount_raw": sell_raw, "min_sol_output_lamports": min_lam}
