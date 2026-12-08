"""Exact-integer Pump.fun constant-product curve & PumpSwap quoting with fee-aware slippage bounds."""

from __future__ import annotations

import math

LAMPORTS_PER_SOL, TOKEN_RAW_PER_UI = 1_000_000_000, 1_000_000


def price_sol_per_m_from_reserves(v_sol_lamports: int, v_tok_raw: int) -> float:
    return 0.0 if v_tok_raw <= 0 else (v_sol_lamports / LAMPORTS_PER_SOL) / (v_tok_raw / TOKEN_RAW_PER_UI) * 1_000_000.0


def quote_tokens_out_for_sol_in(spend_lamports: int, v_sol: int, v_tok: int, fee_bps: int) -> int:
    if spend_lamports <= 0 or v_sol <= 0 or v_tok <= 0: return 0
    net_in = spend_lamports * 10_000 // (10_000 + max(0, fee_bps))
    return int(v_tok - (v_sol * v_tok) // (v_sol + net_in) - 1)


def quote_sol_out_for_tokens_in(tokens_raw: int, v_sol: int, v_tok: int, fee_bps: int) -> int:
    if tokens_raw <= 0 or v_sol <= 0 or v_tok <= 0: return 0
    return int((v_sol - (v_sol * v_tok) // (v_tok + tokens_raw)) * (10_000 - max(0, fee_bps)) // 10_000)


def min_tokens_out_for_max_price(spend_lamports: int, max_price_sol_per_m: float, fee_bps: int) -> int:
    if spend_lamports <= 0 or max_price_sol_per_m <= 0: return 0
    net_sol = (spend_lamports * 10_000 / (10_000 + max(0, fee_bps))) / LAMPORTS_PER_SOL
    return max(1, int(math.floor((net_sol / max_price_sol_per_m * 1_000_000.0) * TOKEN_RAW_PER_UI)))


def min_sol_out_for_price(tokens_raw: int, ref_price_sol_per_m: float, slippage_pct: float, fee_bps: int) -> int:
    if slippage_pct >= 0.999 or tokens_raw <= 0 or ref_price_sol_per_m <= 0: return 0
    return max(0, int(math.floor((tokens_raw / 1e12) * ref_price_sol_per_m * (10_000 - max(0, fee_bps)) / 10_000.0 * (1.0 - slippage_pct) * LAMPORTS_PER_SOL)))


def amm_price_sol_per_m(pool_base_raw: int, pool_quote_lamports: int, virtual_quote_reserves: int = 0) -> float:
    eff = pool_quote_lamports + virtual_quote_reserves
    return 0.0 if (pool_base_raw <= 0 or eff <= 0) else (eff / LAMPORTS_PER_SOL) / (pool_base_raw / TOKEN_RAW_PER_UI) * 1_000_000.0
