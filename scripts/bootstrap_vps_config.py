"""Idempotent VPS bootstrap helper: ensures dedicated bot keypair, API token, and probes ZAN WS."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import re
import secrets
from typing import Awaitable, Callable, Dict

from solders.keypair import Keypair
import websockets

_CANARY_BOOTSTRAPPED_MARKER = "# [bootstrapped-canary-limits]"


def normalize_zan_key(raw: str) -> str:
    s = raw.strip().rstrip("/")
    if "/solana/mainnet/" in s:
        s = s.split("/solana/mainnet/", 1)[1].strip("/")
    return s


async def probe_zan_ws(key: str) -> str:
    if not key:
        return "NO_KEY"
    url = f"wss://api.zan.top/node/ws/v1/solana/mainnet/{key}"
    req = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "logsSubscribe",
        "params": [
            {"mentions": ["6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"]},
            {"commitment": "processed"},
        ],
    }
    try:
        async with websockets.connect(url, open_timeout=5, close_timeout=2) as ws:
            await ws.send(json.dumps(req))
            reply = json.loads(await asyncio.wait_for(ws.recv(), timeout=5))
            return "OK" if "result" in reply else f"ERR:{reply.get('error')}"
    except Exception as exc:  # noqa: BLE001
        return f"FAIL:{type(exc).__name__}"


def bootstrap_vps(
    root: Path = Path("/opt/pump-aegis"),
    probe_fn: Callable[[str], Awaitable[str]] = probe_zan_ws,
) -> Dict[str, str]:
    kp_path = root / "secrets" / "bot-keypair.json"
    kp_path.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(kp_path.parent, 0o700)

    if not kp_path.exists():
        kp = Keypair()
        kp_path.write_text(json.dumps(list(bytes(kp))), encoding="utf-8")
        os.chmod(kp_path, 0o600)
    else:
        kp = Keypair.from_bytes(bytes(json.loads(kp_path.read_text(encoding="utf-8"))))
    pubkey_str = str(kp.pubkey())
    print("BOT_PUBKEY:", pubkey_str)

    env_p = root / ".env"
    env_txt = env_p.read_text(encoding="utf-8")
    env_map: dict[str, str] = {}
    for line in env_txt.splitlines():
        s = line.strip()
        if s and not s.startswith("#") and "=" in s:
            k, v = s.split("=", 1)
            env_map[k.strip()] = v.strip()

    env_dirty = False
    if "ZAN_API_KEY" in env_map:
        clean_single = normalize_zan_key(env_map["ZAN_API_KEY"])
        if clean_single != env_map["ZAN_API_KEY"]:
            env_txt = env_txt.replace(env_map["ZAN_API_KEY"], clean_single)
            env_map["ZAN_API_KEY"] = clean_single
            env_dirty = True

    if "ZAN_API_KEYS" in env_map:
        parts = [normalize_zan_key(x) for x in env_map["ZAN_API_KEYS"].split(",") if normalize_zan_key(x)]
        clean_multi = ",".join(parts)
        if clean_multi != env_map["ZAN_API_KEYS"]:
            env_txt = env_txt.replace(env_map["ZAN_API_KEYS"], clean_multi)
            env_map["ZAN_API_KEYS"] = clean_multi
            env_dirty = True

    if env_dirty:
        env_p.write_text(env_txt, encoding="utf-8")
        print("ZAN_KEY_NORMALIZED: STRIPPED_URL_PREFIX")

    if not env_map.get("PUMP_AEGIS_API_TOKEN"):
        env_txt = env_txt.rstrip() + f"\nPUMP_AEGIS_API_TOKEN={secrets.token_hex(16)}\n"
        env_p.write_text(env_txt, encoding="utf-8")
        print("API_TOKEN: GENERATED_IN_ENV")
    else:
        print("API_TOKEN: ALREADY_PRESENT")
    os.chmod(env_p, 0o600)

    toml_p = root / "config" / "live.toml"
    toml_txt = toml_p.read_text(encoding="utf-8")
    if _CANARY_BOOTSTRAPPED_MARKER not in toml_txt:
        toml_txt = toml_txt.replace("max_total_exposure_sol = 1.0", "max_total_exposure_sol = 0.35", 1)
        toml_txt = toml_txt.replace("daily_loss_limit_sol = 1.0", "daily_loss_limit_sol = 0.3", 1)
        toml_txt = toml_txt.replace("[risk]", f"{_CANARY_BOOTSTRAPPED_MARKER}\n[risk]", 1)

    probe_key = env_map.get("ZAN_API_KEY", "").strip()
    if not probe_key and env_map.get("ZAN_API_KEYS", "").strip():
        probe_key = next((k.strip() for k in env_map["ZAN_API_KEYS"].split(",") if k.strip()), "")

    zan_ws = asyncio.run(probe_fn(probe_key))
    print("ZAN_WS_PROBE:", zan_ws)
    if zan_ws == "OK":
        toml_txt = re.sub(
            r'(name\s*=\s*"zan-ws"[\s\S]*?)enabled\s*=\s*false',
            r"\1enabled = true",
            toml_txt,
            count=1,
        )

    toml_p.write_text(toml_txt, encoding="utf-8")
    os.chmod(toml_p, 0o600)
    return {"pubkey": pubkey_str, "zan_ws": zan_ws, "probe_key_present": str(bool(probe_key))}


def main() -> None:
    bootstrap_vps()


if __name__ == "__main__":
    main()
