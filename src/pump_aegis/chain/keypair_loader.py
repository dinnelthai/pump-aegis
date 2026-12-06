"""Hot-wallet keypair loader. Never logs or returns secret material in error messages."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Optional

from solders.keypair import Keypair


class KeypairLoadError(RuntimeError):
    pass


def _parse_secret(raw: str) -> Keypair:
    raw = raw.strip()
    if not raw:
        raise KeypairLoadError("empty secret")
    if raw.startswith("["):
        try:
            arr = json.loads(raw)
            return Keypair.from_bytes(bytes(int(x) for x in arr))
        except Exception as exc:  # noqa: BLE001
            raise KeypairLoadError("invalid JSON byte-array keypair") from exc
    try:
        return Keypair.from_base58_string(raw)
    except Exception as exc:  # noqa: BLE001
        raise KeypairLoadError("invalid base58 keypair string") from exc


def load_keypair(keypair_path: Optional[str] = None, private_key_env: Optional[str] = "PUMP_AEGIS_PRIVATE_KEY") -> Keypair:
    """Load from env var (base58 or JSON array) first, then from a Solana CLI-style JSON keypair file."""
    if private_key_env:
        env_val = os.environ.get(private_key_env, "")
        if env_val.strip():
            return _parse_secret(env_val)
    if keypair_path:
        p = Path(keypair_path).expanduser()
        if not p.exists():
            raise KeypairLoadError(f"keypair file not found: {p}")
        mode = p.stat().st_mode & 0o777
        if mode & 0o077:
            # Refuse world/group-readable key files to avoid accidental leaks.
            raise KeypairLoadError(f"keypair file {p} permissions too open ({oct(mode)}); run: chmod 600 {p}")
        return _parse_secret(p.read_text(encoding="utf-8"))
    raise KeypairLoadError("no keypair configured (set wallet.keypair_path or the private key env var)")
