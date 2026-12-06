"""Solana / Pump.fun / PumpSwap program addresses and PDA derivations (verified against official IDL)."""

from __future__ import annotations

from functools import lru_cache
import struct
from typing import Tuple

from solders.pubkey import Pubkey

PUMP_PROGRAM = Pubkey.from_string("6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P")
PUMP_AMM_PROGRAM = Pubkey.from_string("pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA")
PUMP_FEES_PROGRAM = Pubkey.from_string("pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojVZ")

SYSTEM_PROGRAM = Pubkey.from_string("11111111111111111111111111111111")
TOKEN_PROGRAM = Pubkey.from_string("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA")
TOKEN_2022_PROGRAM = Pubkey.from_string("TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb")
ATA_PROGRAM = Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL")
WSOL_MINT = Pubkey.from_string("So11111111111111111111111111111111111111112")
DEFAULT_PUBKEY_STR = "11111111111111111111111111111111"

# Buyback fee recipients (docs/FEE_RECIPIENTS.md). v3 SOL-paired trades pass the wallet itself.
BUYBACK_FEE_RECIPIENTS: Tuple[str, ...] = (
    "5YxQFdt3Tr9zJLvkFccqXVUwhdTWJQc1fFg2YPbxvxeD",
    "9M4giFFMxmFGXtc3feFzRai56WbBqehoSeRE5GK7gf7",
    "GXPFM2caqTtQYC2cJ5yJRi9VDkpsYZXzYdwYpGnLmtDL",
    "3BpXnfJaUTiwXnJNe7Ej1rcbzqTTQUvLShZaWazebsVR",
    "5cjcW9wExnJJiqgLjq7DEG75Pm6JBgE1hNv4B2vHXUW6",
    "EHAAiTxcdDwQ3U4bU6YcMsQGaekdzLS3B5SmYo46kJtL",
    "5eHhjP8JaYkz83CWwvGU2uMUXefd3AazWGx4gpcuEEYD",
    "A7hAgCzFw14fejgCp387JUJRMNyz4j89JKnhtKU8piqW",
)

# Public Jito tip accounts (any one per transaction).
DEFAULT_JITO_TIP_ACCOUNTS: Tuple[str, ...] = (
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
    "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
    "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
    "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
    "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
    "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
    "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
)

# Official Helius Sender mainnet tip accounts (required when `kind = "helius_sender"` is enabled).
DEFAULT_HELIUS_TIP_ACCOUNTS: Tuple[str, ...] = (
    "4ACfpUFoaSD9bfPdeu6DBt89gB6ENTeHBXCAi87NhDEE",
    "D2L6yPZ2FmmmTKPgzaMKdhu6EWZcTpLy1Vhx8uvZe7NZ",
    "9bnz4RShgq1hAnLnZbP8kbgBg1kEmcJBYQq3gQbmnSta",
    "5VY91ws6B2hMmBFRsXkoAAdsPHBJwRfBht4DXox3xkwn",
    "2nyhqdwKcJZR2vcqCyrYsaPVdAnFoJjiksCXJ7hfEYgD",
    "2q5pghRs6arqVjRvT5gfgWfWcHWmw1ZuCzphgd5KfWGJ",
    "wyvPkWjVZz1M8fHQnMMCDTQDbkManefNNhweYk5WkcF",
    "3KCKozbAaF75qEU33jtzozcJ29yJuaLJTy2jFdzUY8bT",
    "4vieeGHPYPG2MmyPRcYjdiDmmhN3ww7hsFNap8pVN3Ey",
    "4TQLFNWK8AovT1gFvda5jfw2oJeRMKEmw7aH6MGBJ3or",
)

SOL_QUOTE_MINT_STRS = frozenset({"", DEFAULT_PUBKEY_STR, str(WSOL_MINT)})

# Anchor discriminators (sha256("global:<ix>")[:8]); asserted against config/idl/*.json in tests.
DISC_BUY_V3 = bytes([7, 5, 29, 196, 245, 23, 101, 80])
DISC_BUY_EXACT_QUOTE_IN_V3 = bytes([225, 247, 80, 30, 213, 179, 132, 136])
DISC_SELL_V3 = bytes([28, 146, 222, 119, 38, 196, 105, 213])
DISC_AMM_SELL_V2 = bytes([93, 246, 130, 60, 231, 233, 64, 178])
ACC_DISC_BONDING_CURVE = bytes([23, 183, 248, 55, 96, 216, 172, 96])
ACC_DISC_AMM_POOL = bytes([241, 154, 109, 4, 17, 177, 109, 188])


def pk(addr: str | Pubkey) -> Pubkey:
    return addr if isinstance(addr, Pubkey) else Pubkey.from_string(addr)


@lru_cache(maxsize=4096)
def _pda(seeds: Tuple[bytes, ...], program: Pubkey) -> Pubkey:
    return Pubkey.find_program_address(list(seeds), program)[0]


def pump_global_pda() -> Pubkey:
    return _pda((b"global",), PUMP_PROGRAM)


def pump_event_authority() -> Pubkey:
    return _pda((b"__event_authority",), PUMP_PROGRAM)


def bonding_curve_pda(mint: str | Pubkey) -> Pubkey:
    return _pda((b"bonding-curve", bytes(pk(mint))), PUMP_PROGRAM)


def user_volume_accumulator_pda(user: str | Pubkey, program: Pubkey = PUMP_PROGRAM) -> Pubkey:
    return _pda((b"user_volume_accumulator", bytes(pk(user))), program)


def fee_config_pda(for_program: Pubkey = PUMP_PROGRAM) -> Pubkey:
    return _pda((b"fee_config", bytes(for_program)), PUMP_FEES_PROGRAM)


def associated_token_address(owner: str | Pubkey, mint: str | Pubkey, token_program: str | Pubkey = TOKEN_PROGRAM) -> Pubkey:
    return _pda((bytes(pk(owner)), bytes(pk(token_program)), bytes(pk(mint))), ATA_PROGRAM)


def pool_authority_pda(mint: str | Pubkey) -> Pubkey:
    return _pda((b"pool-authority", bytes(pk(mint))), PUMP_PROGRAM)


def amm_global_config_pda() -> Pubkey:
    return _pda((b"global_config",), PUMP_AMM_PROGRAM)


def amm_event_authority() -> Pubkey:
    return _pda((b"__event_authority",), PUMP_AMM_PROGRAM)


def canonical_pump_pool_pda(mint: str | Pubkey, quote_mint: Pubkey = WSOL_MINT, index: int = 0) -> Pubkey:
    """Canonical PumpSwap pool created by bonding-curve migration: seeds [pool, index, pool_authority, base, quote]."""
    creator = pool_authority_pda(mint)
    return _pda(
        (b"pool", struct.pack("<H", index), bytes(creator), bytes(pk(mint)), bytes(quote_mint)),
        PUMP_AMM_PROGRAM,
    )
