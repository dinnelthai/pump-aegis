"""Real Solana instruction builders for Pump.fun bonding-curve v3 trades and PumpSwap v2 sells (solders).

Account orders mirror the official IDL (config/idl/pump.json, config/idl/pump_amm.json) exactly and are asserted
in tests/test_live_execution.py.

* buy_exact_quote_in_v3 / buy_v3 / sell_v3 : 17 accounts, SOL-paired curves (non-cashback coins).
* PumpSwap sell_v2                         : 17 accounts, graduated canonical pool (wrapped-SOL quote).
"""

from __future__ import annotations

from dataclasses import dataclass
import random
import struct
from typing import List, Optional, Sequence, Tuple

from solders.compute_budget import set_compute_unit_limit, set_compute_unit_price
from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.keypair import Keypair
from solders.message import MessageV0
from solders.pubkey import Pubkey
from solders.system_program import TransferParams, transfer
from solders.transaction import VersionedTransaction

from pump_aegis.chain.constants import (
    ATA_PROGRAM,
    BUYBACK_FEE_RECIPIENTS,
    DISC_AMM_SELL_V2,
    DISC_BUY_EXACT_QUOTE_IN_V3,
    DISC_BUY_V3,
    DISC_SELL_V3,
    PUMP_AMM_PROGRAM,
    PUMP_PROGRAM,
    SYSTEM_PROGRAM,
    TOKEN_PROGRAM,
    WSOL_MINT,
    amm_event_authority,
    amm_global_config_pda,
    associated_token_address,
    bonding_curve_pda,
    fee_config_pda,
    pk,
    pump_event_authority,
    pump_global_pda,
    user_volume_accumulator_pda,
)


def _m(key: Pubkey, writable: bool = False, signer: bool = False) -> AccountMeta:
    return AccountMeta(pubkey=key, is_signer=signer, is_writable=writable)


def pick_buyback_recipient(rng: Optional[random.Random] = None) -> Pubkey:
    return Pubkey.from_string((rng or random).choice(BUYBACK_FEE_RECIPIENTS))


def curve_v3_accounts(
    user: Pubkey,
    mint: Pubkey,
    base_token_program: Pubkey,
    buyback_fee_recipient: Pubkey,
    quote_mint: Pubkey = WSOL_MINT,
    quote_token_program: Pubkey = TOKEN_PROGRAM,
) -> List[AccountMeta]:
    """17-account list shared by buy_v3 / buy_exact_quote_in_v3 / sell_v3 (TRADE_V3.md)."""
    curve = bonding_curve_pda(mint)
    return [
        _m(pump_global_pda()),
        _m(mint),
        _m(quote_mint),
        _m(base_token_program),
        _m(quote_token_program),
        _m(curve, writable=True),
        _m(associated_token_address(curve, mint, base_token_program), writable=True),
        _m(associated_token_address(curve, quote_mint, quote_token_program), writable=True),
        _m(user, writable=True, signer=True),
        _m(associated_token_address(user, mint, base_token_program), writable=True),
        _m(associated_token_address(user, quote_mint, quote_token_program), writable=True),
        _m(user_volume_accumulator_pda(user, PUMP_PROGRAM), writable=True),
        _m(fee_config_pda(PUMP_PROGRAM)),
        _m(buyback_fee_recipient, writable=True),
        _m(SYSTEM_PROGRAM),
        _m(pump_event_authority()),
        _m(PUMP_PROGRAM),
    ]


def build_buy_exact_quote_in_v3_ix(
    user: Pubkey,
    mint: Pubkey,
    base_token_program: Pubkey,
    spendable_lamports: int,
    min_tokens_out_raw: int,
    buyback_fee_recipient: Optional[Pubkey] = None,
) -> Instruction:
    if spendable_lamports <= 0 or min_tokens_out_raw <= 0:
        raise ValueError("spendable_lamports and min_tokens_out_raw must be > 0")
    data = DISC_BUY_EXACT_QUOTE_IN_V3 + struct.pack("<QQ", int(spendable_lamports), int(min_tokens_out_raw))
    accs = curve_v3_accounts(user, mint, base_token_program, buyback_fee_recipient or pick_buyback_recipient())
    return Instruction(PUMP_PROGRAM, data, accs)


def build_buy_v3_ix(
    user: Pubkey,
    mint: Pubkey,
    base_token_program: Pubkey,
    token_amount_raw: int,
    max_sol_cost_lamports: int,
    buyback_fee_recipient: Optional[Pubkey] = None,
) -> Instruction:
    if token_amount_raw <= 0 or max_sol_cost_lamports <= 0:
        raise ValueError("token_amount_raw and max_sol_cost_lamports must be > 0")
    data = DISC_BUY_V3 + struct.pack("<QQ", int(token_amount_raw), int(max_sol_cost_lamports))
    accs = curve_v3_accounts(user, mint, base_token_program, buyback_fee_recipient or pick_buyback_recipient())
    return Instruction(PUMP_PROGRAM, data, accs)


def build_sell_v3_ix(
    user: Pubkey,
    mint: Pubkey,
    base_token_program: Pubkey,
    token_amount_raw: int,
    min_sol_output_lamports: int,
    buyback_fee_recipient: Optional[Pubkey] = None,
) -> Instruction:
    if token_amount_raw <= 0 or min_sol_output_lamports < 0:
        raise ValueError("invalid sell bounds")
    data = DISC_SELL_V3 + struct.pack("<QQ", int(token_amount_raw), int(min_sol_output_lamports))
    accs = curve_v3_accounts(user, mint, base_token_program, buyback_fee_recipient or pick_buyback_recipient())
    return Instruction(PUMP_PROGRAM, data, accs)


@dataclass(frozen=True, slots=True)
class AmmPoolInfo:
    pool: Pubkey
    base_mint: Pubkey
    quote_mint: Pubkey
    pool_base_token_account: Pubkey
    pool_quote_token_account: Pubkey
    virtual_quote_reserves: int = 0
    is_cashback_coin: bool = False


def decode_amm_pool_account(pool_key: Pubkey, data: bytes) -> AmmPoolInfo:
    """Decode PumpSwap Pool account (IDL `Pool`): bump u8 | index u16 | creator | base | quote | lp_mint | pool_base | pool_quote | lp_supply u64 | coin_creator | mayhem bool | cashback bool | vqr i128 ..."""
    off = 8 + 1 + 2 + 32
    base = Pubkey.from_bytes(data[off : off + 32])
    quote = Pubkey.from_bytes(data[off + 32 : off + 64])
    off += 64 + 32  # skip lp_mint
    pbase = Pubkey.from_bytes(data[off : off + 32])
    pquote = Pubkey.from_bytes(data[off + 32 : off + 64])
    off += 64 + 8 + 32
    is_cashback = False
    vqr = 0
    if len(data) >= off + 2 + 16:
        is_cashback = data[off + 1] != 0
        vqr = int.from_bytes(data[off + 2 : off + 18], "little", signed=True)
    return AmmPoolInfo(pool_key, base, quote, pbase, pquote, vqr, is_cashback)


def build_amm_sell_v2_ix(
    user: Pubkey,
    pool: AmmPoolInfo,
    base_token_program: Pubkey,
    base_amount_in_raw: int,
    min_quote_out_lamports: int,
    buyback_fee_recipient: Optional[Pubkey] = None,
    quote_token_program: Pubkey = TOKEN_PROGRAM,
) -> Instruction:
    if base_amount_in_raw <= 0 or min_quote_out_lamports < 0:
        raise ValueError("invalid AMM sell bounds")
    buyback_wallet = buyback_fee_recipient or pick_buyback_recipient()
    buyback_ata = associated_token_address(buyback_wallet, pool.quote_mint, quote_token_program)
    accs = [
        _m(pool.pool, writable=True),
        _m(user, writable=True, signer=True),
        _m(amm_global_config_pda()),
        _m(pool.base_mint),
        _m(pool.quote_mint),
        _m(associated_token_address(user, pool.base_mint, base_token_program), writable=True),
        _m(associated_token_address(user, pool.quote_mint, quote_token_program), writable=True),
        _m(pool.pool_base_token_account, writable=True),
        _m(pool.pool_quote_token_account, writable=True),
        _m(base_token_program),
        _m(quote_token_program),
        _m(SYSTEM_PROGRAM),
        _m(user_volume_accumulator_pda(user, PUMP_AMM_PROGRAM), writable=True),
        _m(fee_config_pda(PUMP_AMM_PROGRAM)),
        _m(buyback_ata, writable=True),
        _m(amm_event_authority()),
        _m(PUMP_AMM_PROGRAM),
    ]
    data = DISC_AMM_SELL_V2 + struct.pack("<QQ", int(base_amount_in_raw), int(min_quote_out_lamports))
    return Instruction(PUMP_AMM_PROGRAM, data, accs)


def build_create_ata_idempotent_ix(payer: Pubkey, owner: Pubkey, mint: Pubkey, token_program: Pubkey) -> Instruction:
    ata = associated_token_address(owner, mint, token_program)
    accs = [
        _m(payer, writable=True, signer=True),
        _m(ata, writable=True),
        _m(owner),
        _m(mint),
        _m(SYSTEM_PROGRAM),
        _m(token_program),
    ]
    return Instruction(ATA_PROGRAM, bytes([1]), accs)


def build_close_token_account_ix(account: Pubkey, destination: Pubkey, owner: Pubkey, token_program: Pubkey = TOKEN_PROGRAM) -> Instruction:
    """SPL Token `CloseAccount` (ix 9) - used to unwrap WSOL proceeds back to native SOL."""
    return Instruction(token_program, bytes([9]), [_m(account, writable=True), _m(destination, writable=True), _m(owner, signer=True)])


def compute_budget_ixs(cu_limit: int, priority_fee_lamports: int) -> List[Instruction]:
    """Convert a *total* priority fee budget (lamports) into a CU price (micro-lamports per CU)."""
    cu_limit = max(10_000, int(cu_limit))
    micro = int(max(0, priority_fee_lamports) * 1_000_000 // cu_limit)
    return [set_compute_unit_limit(cu_limit), set_compute_unit_price(micro)]


def tip_ix(payer: Pubkey, tip_account: str | Pubkey, lamports: int) -> Instruction:
    return transfer(TransferParams(from_pubkey=payer, to_pubkey=pk(tip_account), lamports=int(lamports)))


def sign_transaction(payer: Keypair, ixs: Sequence[Instruction], recent_blockhash: str) -> Tuple[VersionedTransaction, bytes, str]:
    msg = MessageV0.try_compile(payer.pubkey(), list(ixs), [], Hash.from_string(recent_blockhash))
    tx = VersionedTransaction(msg, [payer])
    return tx, bytes(tx), str(tx.signatures[0])
