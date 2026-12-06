"""WebSocket Signal Push Hub & Telegram Markdown Alert Service (`S2 + S3` Human Cards + Red Flags)."""

from __future__ import annotations

from collections import deque
import os
from typing import Any, Deque, Dict, List, Optional, Set

import httpx
import orjson

from pump_aegis.models import PositionRecord, SignalCard


def format_telegram_signal_markdown(card: SignalCard) -> str:
    """Render concise institutional signal card for human traders (primary S2 + S3)."""
    badge_line = f"\n{card.mm_syndicate_badge}" if card.mm_syndicate_badge else ""
    branch_safe = card.branch.replace("_", "-")
    return (
        f"🟢 *Pump-Aegis v2.1 | {card.structure} ({branch_safe})*{badge_line}\n"
        f"• *Mint*: `{card.mint}`\n"
        f"• *曲线进度*: `{card.curve_pct:.1f}%` (最高 `{card.peak_curve_pct:.1f}%`)\n"
        f"• *10s 脉冲*: `{card.u10s_buyers}` 独立真买家 | 净流入 `{card.net10s_sol:+.2f} SOL`\n"
        f"• *散户分散度*: `{card.buyer_dispersion:.2f}` (`{card.organic_buyers_count}` 人) | *纯度*: `{card.live_purity_score:.1f}`\n"
        f"• *S01 未出清底仓*: `{card.s01_unexited_pct:.1f}%` (换手 `{card.s01_offload_ratio * 100:.0f}%`)\n"
        f"• *限价滑点上限*: `{card.max_buy_slippage_pct * 100:.0f}%` | [Pump.fun](https://pump.fun/coin/{card.mint}) · [GMGN](https://gmgn.ai/sol/token/{card.mint})"
    )


class SignalPushHub:
    """Broadcasts live S1/S2/S3 signals, gate blocks, and position updates to WebSocket & Telegram."""

    def __init__(
        self,
        max_history: int = 200,
        tg_bot_token: Optional[str] = None,
        tg_chat_id: Optional[str] = None,
    ) -> None:
        self.signals_history: Deque[Dict[str, Any]] = deque(maxlen=max_history)
        self.gate_blocks_history: Deque[Dict[str, Any]] = deque(maxlen=max_history)
        self.position_events_history: Deque[Dict[str, Any]] = deque(maxlen=max_history)
        self._ws_clients: Set[Any] = set()
        self.tg_bot_token = tg_bot_token if tg_bot_token is not None else os.environ.get("TELEGRAM_BOT_TOKEN", "")
        self.tg_chat_id = tg_chat_id if tg_chat_id is not None else os.environ.get("TELEGRAM_CHAT_ID", "")

    @property
    def tg_enabled(self) -> bool:
        return bool(self.tg_bot_token and self.tg_chat_id)

    def register_ws(self, ws: Any) -> None:
        self._ws_clients.add(ws)

    def unregister_ws(self, ws: Any) -> None:
        self._ws_clients.discard(ws)

    def record_signal_sync(self, card: SignalCard) -> Dict[str, Any]:
        payload = {"type": "SIGNAL", "data": card.to_dict()}
        self.signals_history.appendleft(card.to_dict())
        return payload

    def record_gate_block_sync(self, mint: str, gate_code: str, detail: str, curve_pct: float, slot: int) -> Dict[str, Any]:
        item = {
            "mint": mint,
            "gate": gate_code,
            "detail": detail,
            "curve_pct": round(curve_pct, 2),
            "slot": slot,
        }
        self.gate_blocks_history.appendleft(item)
        return {"type": "GATE_BLOCK", "data": item}

    def record_position_sync(self, pos: PositionRecord) -> Dict[str, Any]:
        item = pos.to_dict()
        self.position_events_history.appendleft(item)
        return {"type": "POSITION_UPDATE", "data": item}

    async def broadcast(self, event_payload: Dict[str, Any]) -> None:
        if not self._ws_clients:
            return
        text = orjson.dumps(event_payload).decode("utf-8")
        dead: List[Any] = []
        for ws in list(self._ws_clients):
            try:
                await ws.send_text(text)
            except Exception:
                dead.append(ws)
        for d in dead:
            self._ws_clients.discard(d)

    async def push_signal(self, card: SignalCard) -> None:
        payload = self.record_signal_sync(card)
        await self.broadcast(payload)
        if "HUMAN" in card.target_channels and self.tg_enabled:
            await self._send_telegram(format_telegram_signal_markdown(card))

    async def _send_telegram(self, markdown_text: str) -> bool:
        if not self.tg_enabled:
            return False
        url = f"https://api.telegram.org/bot{self.tg_bot_token}/sendMessage"
        try:
            async with httpx.AsyncClient(timeout=3.0) as client:
                resp = await client.post(
                    url,
                    json={
                        "chat_id": self.tg_chat_id,
                        "text": markdown_text,
                        "parse_mode": "Markdown",
                        "disable_web_page_preview": True,
                    },
                )
                if resp.status_code == 200:
                    return True
                # Fallback to plain text when raw status/error strings contain unmatched `_` / `*` / `[` entities!
                if resp.status_code == 400:
                    resp_plain = await client.post(
                        url,
                        json={
                            "chat_id": self.tg_chat_id,
                            "text": markdown_text,
                            "disable_web_page_preview": True,
                        },
                    )
                    return resp_plain.status_code == 200
                return False
        except Exception:
            return False
