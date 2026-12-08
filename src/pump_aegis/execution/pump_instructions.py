"""Solana instruction builders for Pump.fun bonding-curve v3 trades and PumpSwap v2 sells (solders)."""
from __future__ import annotations
from dataclasses import make_dataclass
import random
import struct
from typing import List, Optional, Sequence, Tuple
from solders.compute_budget import set_compute_unit_limit, set_compute_unit_price
from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.keypair import Keypair
from solders.message import MessageV0
from solders.pubkey import Pubkey
from solders.system_program import CreateAccountWithSeedParams, TransferParams, create_account_with_seed, transfer
from solders.transaction import VersionedTransaction
from pump_aegis.chain.constants import (
    ATA_PROGRAM, BUYBACK_FEE_RECIPIENTS, DISC_AMM_SELL_V2, DISC_BUY_EXACT_QUOTE_IN_V3,
    DISC_BUY_V3, DISC_SELL_V3, PUMP_AMM_PROGRAM, PUMP_PROGRAM, SYSTEM_PROGRAM, TOKEN_PROGRAM, WSOL_MINT,
    amm_event_authority, amm_global_config_pda, associated_token_address, bonding_curve_pda,
    canonical_pump_pool_pda, fee_config_pda, pk, pump_event_authority, pump_global_pda, user_volume_accumulator_pda,
)
AmmPoolInfo = make_dataclass("AmmPoolInfo", (("pool", Pubkey), ("base_mint", Pubkey), ("quote_mint", Pubkey), ("pool_base_token_account", Pubkey), ("pool_quote_token_account", Pubkey), ("virtual_quote_reserves", int, 0), ("is_cashback_coin", bool, False)), frozen=True, slots=True)
_WSOL_TOKEN_ACC_RENT_LAMPORTS = 2_039_280

def _m(key: Pubkey, writable: bool = False, signer: bool = False) -> AccountMeta:
    return AccountMeta(pubkey=key, is_signer=signer, is_writable=writable)

def pick_buyback_recipient(rng: Optional[random.Random] = None) -> Pubkey:
    return Pubkey.from_string((rng or random).choice(BUYBACK_FEE_RECIPIENTS))

def curve_v3_accounts(user: Pubkey, mint: Pubkey, base_token_program: Pubkey, buyback_fee_recipient: Pubkey, quote_mint: Pubkey = WSOL_MINT, quote_token_program: Pubkey = TOKEN_PROGRAM) -> List[AccountMeta]:
    curve = bonding_curve_pda(mint)
    return [_m(pump_global_pda()), _m(mint), _m(quote_mint), _m(base_token_program), _m(quote_token_program), _m(curve, True), _m(associated_token_address(curve, mint, base_token_program), True), _m(associated_token_address(curve, quote_mint, quote_token_program), True), _m(user, True, True), _m(associated_token_address(user, mint, base_token_program), True), _m(associated_token_address(user, quote_mint, quote_token_program), True), _m(user_volume_accumulator_pda(user, PUMP_PROGRAM), True), _m(fee_config_pda(PUMP_PROGRAM)), _m(buyback_fee_recipient, True), _m(SYSTEM_PROGRAM), _m(pump_event_authority()), _m(PUMP_PROGRAM)]

def _curve_ix(disc: bytes, user: Pubkey, mint: Pubkey, base_tp: Pubkey, a0: int, a1: int, buyback: Optional[Pubkey]) -> Instruction:
    return Instruction(PUMP_PROGRAM, disc + struct.pack("<QQ", int(a0), int(a1)), curve_v3_accounts(user, mint, base_tp, buyback or pick_buyback_recipient()))

def build_buy_exact_quote_in_v3_ix(user: Pubkey, mint: Pubkey, base_token_program: Pubkey, spendable_lamports: int, min_tokens_out_raw: int, buyback_fee_recipient: Optional[Pubkey] = None) -> Instruction:
    if spendable_lamports <= 0 or min_tokens_out_raw <= 0: raise ValueError("spendable_lamports and min_tokens_out_raw must be > 0")
    return _curve_ix(DISC_BUY_EXACT_QUOTE_IN_V3, user, mint, base_token_program, spendable_lamports, min_tokens_out_raw, buyback_fee_recipient)

def build_buy_v3_ix(user: Pubkey, mint: Pubkey, base_token_program: Pubkey, token_amount_raw: int, max_sol_cost_lamports: int, buyback_fee_recipient: Optional[Pubkey] = None) -> Instruction:
    if token_amount_raw <= 0 or max_sol_cost_lamports <= 0: raise ValueError("token_amount_raw and max_sol_cost_lamports must be > 0")
    return _curve_ix(DISC_BUY_V3, user, mint, base_token_program, token_amount_raw, max_sol_cost_lamports, buyback_fee_recipient)

def build_sell_v3_ix(user: Pubkey, mint: Pubkey, base_token_program: Pubkey, token_amount_raw: int, min_sol_output_lamports: int, buyback_fee_recipient: Optional[Pubkey] = None) -> Instruction:
    if token_amount_raw <= 0 or min_sol_output_lamports < 0: raise ValueError("invalid sell bounds")
    return _curve_ix(DISC_SELL_V3, user, mint, base_token_program, token_amount_raw, min_sol_output_lamports, buyback_fee_recipient)

def decode_amm_pool_account(pool_key: Pubkey, data: bytes) -> AmmPoolInfo:
    base, quote = Pubkey.from_bytes(data[43:75]), Pubkey.from_bytes(data[75:107])
    pbase, pquote = Pubkey.from_bytes(data[139:171]), Pubkey.from_bytes(data[171:203])
    cb, vqr = (data[244] != 0, int.from_bytes(data[245:261], "little", signed=True)) if len(data) >= 261 else (False, 0)
    return AmmPoolInfo(pool_key, base, quote, pbase, pquote, vqr, cb)

def derive_canonical_amm_pool(mint: str | Pubkey, base_token_program: str | Pubkey = TOKEN_PROGRAM, quote_mint: Pubkey = WSOL_MINT) -> AmmPoolInfo:
    base_pk, tp, pool = pk(mint), pk(base_token_program or TOKEN_PROGRAM), canonical_pump_pool_pda(mint, quote_mint)
    return AmmPoolInfo(pool, base_pk, quote_mint, associated_token_address(pool, base_pk, tp), associated_token_address(pool, quote_mint, TOKEN_PROGRAM))

def build_ephemeral_wsol_ixs(payer: Pubkey, seed: str, rent_lamports: int = _WSOL_TOKEN_ACC_RENT_LAMPORTS) -> Tuple[Pubkey, List[Instruction]]:
    ephem = Pubkey.create_with_seed(payer, seed, TOKEN_PROGRAM)
    c_ix = create_account_with_seed(CreateAccountWithSeedParams(from_pubkey=payer, to_pubkey=ephem, base=payer, seed=seed, lamports=int(rent_lamports), space=165, owner=TOKEN_PROGRAM))
    return ephem, [c_ix, Instruction(TOKEN_PROGRAM, bytes([18]) + bytes(payer), [_m(ephem, True), _m(WSOL_MINT)])]

def build_amm_sell_v2_ix(user: Pubkey, pool: AmmPoolInfo, base_token_program: Pubkey, base_amount_in_raw: int, min_quote_out_lamports: int, buyback_fee_recipient: Optional[Pubkey] = None, quote_token_program: Pubkey = TOKEN_PROGRAM, user_quote_ta: Optional[Pubkey] = None) -> Instruction:
    if base_amount_in_raw <= 0 or min_quote_out_lamports < 0: raise ValueError("invalid AMM sell bounds")
    buyback_ata = associated_token_address(buyback_fee_recipient or pick_buyback_recipient(), pool.quote_mint, quote_token_program)
    q_ta = user_quote_ta or associated_token_address(user, pool.quote_mint, quote_token_program)
    accs = [_m(pool.pool, True), _m(user, True, True), _m(amm_global_config_pda()), _m(pool.base_mint), _m(pool.quote_mint), _m(associated_token_address(user, pool.base_mint, base_token_program), True), _m(q_ta, True), _m(pool.pool_base_token_account, True), _m(pool.pool_quote_token_account, True), _m(base_token_program), _m(quote_token_program), _m(SYSTEM_PROGRAM), _m(user_volume_accumulator_pda(user, PUMP_AMM_PROGRAM), True), _m(fee_config_pda(PUMP_AMM_PROGRAM)), _m(buyback_ata, True), _m(amm_event_authority()), _m(PUMP_AMM_PROGRAM)]
    return Instruction(PUMP_AMM_PROGRAM, DISC_AMM_SELL_V2 + struct.pack("<QQ", int(base_amount_in_raw), int(min_quote_out_lamports)), accs)

def build_create_ata_idempotent_ix(payer: Pubkey, owner: Pubkey, mint: Pubkey, token_program: Pubkey) -> Instruction:
    return Instruction(ATA_PROGRAM, bytes([1]), [_m(payer, True, True), _m(associated_token_address(owner, mint, token_program), True), _m(owner), _m(mint), _m(SYSTEM_PROGRAM), _m(token_program)])

def build_close_token_account_ix(account: Pubkey, destination: Pubkey, owner: Pubkey, token_program: Pubkey = TOKEN_PROGRAM) -> Instruction:
    return Instruction(token_program, bytes([9]), [_m(account, True), _m(destination, True), _m(owner, signer=True)])

def compute_budget_ixs(cu_limit: int, priority_fee_lamports: int) -> List[Instruction]:
    cu = max(10_000, int(cu_limit))
    return [set_compute_unit_limit(cu), set_compute_unit_price(int(max(0, priority_fee_lamports) * 1_000_000 // cu))]

def tip_ix(payer: Pubkey, tip_account: str | Pubkey, lamports: int) -> Instruction:
    return transfer(TransferParams(from_pubkey=payer, to_pubkey=pk(tip_account), lamports=int(lamports)))

def sign_transaction(payer: Keypair, ixs: Sequence[Instruction], recent_blockhash: str) -> Tuple[VersionedTransaction, bytes, str]:
    tx = VersionedTransaction(MessageV0.try_compile(payer.pubkey(), list(ixs), [], Hash.from_string(recent_blockhash)), [payer])
    return tx, bytes(tx), str(tx.signatures[0])
