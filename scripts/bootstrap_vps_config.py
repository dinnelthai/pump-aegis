"""Idempotent VPS bootstrap helper: ensures dedicated bot keypair, API token, and probes ZAN WS."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import secrets

from solders.keypair import Keypair
import websockets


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


def main() -> None:
    root = Path("/opt/pump-aegis")
    kp_path = root / "secrets" / "bot-keypair.json"
    kp_path.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(kp_path.parent, 0o700)

    if not kp_path.exists():
        kp = Keypair()
        kp_path.write_text(json.dumps(list(bytes(kp))), encoding="utf-8")
        os.chmod(kp_path, 0o600)
    else:
        kp = Keypair.from_bytes(bytes(json.loads(kp_path.read_text(encoding="utf-8"))))
    print("BOT_PUBKEY:", str(kp.pubkey()))

    env_p = root / ".env"
    env_txt = env_p.read_text(encoding="utf-8")
    env_map: dict[str, str] = {}
    for line in env_txt.splitlines():
        s = line.strip()
        if s and not s.startswith("#") and "=" in s:
            k, v = s.split("=", 1)
            env_map[k.strip()] = v.strip()

    raw_zan = env_map.get("ZAN_API_KEY", "").strip().rstrip("/")
    if "/solana/mainnet/" in raw_zan:
        clean_zan = raw_zan.split("/solana/mainnet/", 1)[1].strip("/")
        env_txt = env_txt.replace(env_map["ZAN_API_KEY"], clean_zan)
        env_map["ZAN_API_KEY"] = clean_zan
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
    toml_txt = toml_txt.replace("max_total_exposure_sol = 1.0", "max_total_exposure_sol = 0.35")
    toml_txt = toml_txt.replace("daily_loss_limit_sol = 1.0", "daily_loss_limit_sol = 0.3")

    zan_ws = asyncio.run(probe_zan_ws(env_map.get("ZAN_API_KEY", "")))
    print("ZAN_WS_PROBE:", zan_ws)
    if zan_ws == "OK":
        old_block = (
            'name = "zan-ws"\n'
            'kind = "ws_logs"\n'
            'url = "wss://api.zan.top/node/ws/v1/solana/mainnet/${ZAN_API_KEY}"\n'
            "# Enable only if your ZAN plan includes Solana WebSocket access (otherwise returns HTTP 401)\n"
            "enabled = false"
        )
        new_block = (
            'name = "zan-ws"\n'
            'kind = "ws_logs"\n'
            'url = "wss://api.zan.top/node/ws/v1/solana/mainnet/${ZAN_API_KEY}"\n'
            "enabled = true"
        )
        toml_txt = toml_txt.replace(old_block, new_block)

    toml_p.write_text(toml_txt, encoding="utf-8")
    os.chmod(toml_p, 0o600)


if __name__ == "__main__":
    main()
