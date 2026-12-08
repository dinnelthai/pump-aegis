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
            return Keypair.from_bytes(bytes(int(x) for x in json.loads(raw)))
        except Exception as exc:
            raise KeypairLoadError("invalid JSON byte-array keypair") from exc
    try:
        return Keypair.from_base58_string(raw)
    except Exception as exc:
        raise KeypairLoadError("invalid base58 keypair string") from exc


def load_keypair(keypair_path: Optional[str] = None, private_key_env: Optional[str] = "PUMP_AEGIS_PRIVATE_KEY") -> Keypair:
    if private_key_env and (env_val := os.environ.get(private_key_env, "").strip()):
        return _parse_secret(env_val)
    if keypair_path:
        p = Path(keypair_path).expanduser()
        if not p.exists():
            raise KeypairLoadError(f"keypair file not found: {p}")
        if (mode := p.stat().st_mode & 0o777) & 0o077:
            raise KeypairLoadError(f"keypair file {p} permissions too open ({oct(mode)}); run: chmod 600 {p}")
        return _parse_secret(p.read_text(encoding="utf-8"))
    raise KeypairLoadError("no keypair configured (set wallet.keypair_path or the private key env var)")
