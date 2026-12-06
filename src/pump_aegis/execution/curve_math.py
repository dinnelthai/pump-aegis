"""Exact-integer Pump.fun constant-product curve & PumpSwap quoting with fee-aware slippage bounds."""

from __future__ import annotations

import math

LAMPORTS_PER_SOL = 1_000_000_000
TOKEN_RAW_PER_UI = 1_000_000


def price_sol_per_m_from_reserves(v_sol_lamports: int, v_tok_raw: int) -> float:
    """Spot price in SOL per 1M UI tokens from virtual reserves."""
    if v_tok_raw <= 0:
        return 0.0
    return (v_sol_lamports / LAMPORTS_PER_SOL) / (v_tok_raw / TOKEN_RAW_PER_UI) * 1_000_000.0


def quote_tokens_out_for_sol_in(spend_lamports: int, v_sol: int, v_tok: int, fee_bps: int) -> int:
    """Tokens (raw) received for an exact all-in SOL spend; fees are charged on top of the curve input."""
    if spend_lamports <= 0 or v_sol <= 0 or v_tok <= 0:
        return 0
    net_in = spend_lamports * 10_000 // (10_000 + max(0, fee_bps))
    return int(v_tok - (v_sol * v_tok) // (v_sol + net_in) - 1)


def quote_sol_out_for_tokens_in(tokens_raw: int, v_sol: int, v_tok: int, fee_bps: int) -> int:
    """Lamports received (after fees) for selling `tokens_raw` into the curve."""
    if tokens_raw <= 0 or v_sol <= 0 or v_tok <= 0:
        return 0
    gross = v_sol - (v_sol * v_tok) // (v_tok + tokens_raw)
    return int(gross * (10_000 - max(0, fee_bps)) // 10_000)


def min_tokens_out_for_max_price(spend_lamports: int, max_price_sol_per_m: float, fee_bps: int) -> int:
    """Chain-enforced buy slippage cap: never accept fewer tokens than spending at `max_price`."""
    if spend_lamports <= 0 or max_price_sol_per_m <= 0:
        return 0
    net_sol = (spend_lamports * 10_000 / (10_000 + max(0, fee_bps))) / LAMPORTS_PER_SOL
    tokens_ui = net_sol / max_price_sol_per_m * 1_000_000.0
    return max(1, int(math.floor(tokens_ui * TOKEN_RAW_PER_UI)))


def min_sol_out_for_price(tokens_raw: int, ref_price_sol_per_m: float, slippage_pct: float, fee_bps: int) -> int:
    """Sell floor; slippage >= 100% returns 0 (emergency sweep, accept any fill)."""
    if slippage_pct >= 0.999 or tokens_raw <= 0 or ref_price_sol_per_m <= 0:
        return 0
    tokens_m = tokens_raw / TOKEN_RAW_PER_UI / 1_000_000.0
    gross = tokens_m * ref_price_sol_per_m
    net = gross * (10_000 - max(0, fee_bps)) / 10_000.0
    return max(0, int(math.floor(net * (1.0 - slippage_pct) * LAMPORTS_PER_SOL)))


def amm_price_sol_per_m(pool_base_raw: int, pool_quote_lamports: int, virtual_quote_reserves: int = 0) -> float:
    eff_quote = pool_quote_lamports + virtual_quote_reserves
    if pool_base_raw <= 0 or eff_quote <= 0:
        return 0.0
    return (eff_quote / LAMPORTS_PER_SOL) / (pool_base_raw / TOKEN_RAW_PER_UI) * 1_000_000.0
