"""WebSocket Signal Push Hub & Telegram Markdown Alert Service (`S2 + S3` Human Cards + Red Flags)."""

from __future__ import annotations

import asyncio
from collections import deque
import os
from typing import Any, Deque, Dict, List, Optional, Set

import httpx
import orjson

from pump_aegis.models import PositionRecord, SignalCard


def format_telegram_signal_markdown(card: SignalCard) -> str:
    """Render concise institutional signal card for human traders (`S2 + S1_B` entries + `92%-96%` graduation watch)."""
    badge_line = f"\n{card.mm_syndicate_badge}" if card.mm_syndicate_badge else ""
    branch_safe = card.branch.replace("_", "-")
    token_label = f" · *${card.token_symbol}*" if card.token_symbol else ""
    if card.structure == "GRAD_WATCH":
        if card.branch == "GRAD_94_DANGER_EXIT_100":
            head = f"🔴 *Pump-Aegis v2.2 | 92%-96% 毕业危险抢跑预警*{token_label}"
            action = "已持仓建议 *100% 抢跑清仓*，严禁高位裸追或格局外盘"
        elif card.branch == "GRAD_94_HEALTHY_60_40":
            head = f"🟣 *Pump-Aegis v2.2 | 92%-96% 毕业白名单观察卡 (抽六留四)*{token_label}"
            action = "禁止内盘盲追；已持仓先卖 *60%* 锁利，留 *40%* 博外盘 >=1.5x 无上限移动止盈"
        else:
            head = f"🟡 *Pump-Aegis v2.2 | 92%-96% 临近毕业分流观察*{token_label}"
            action = "中性筹码池，已持仓建议内盘稳健止盈落袋，禁止高位裸追"
        return (
            f"{head}{badge_line}\n"
            f"• *Mint*: `{card.mint}`\n"
            f"• *曲线进度*: `{card.curve_pct:.1f}%` | *纯度*: `{card.live_purity_score:.1f}` | *底部换手*: `{card.early_float_turnover * 100:.0f}%`\n"
            f"• *团伙未出仓*: `{card.cabal_hold_pct:.1f}%` | *S01 未出清*: `{card.s01_unexited_pct:.1f}%`\n"
            f"• *分流建议*: {action}\n"
            f"• [Pump.fun](https://pump.fun/coin/{card.mint}) · [GMGN](https://gmgn.ai/sol/token/{card.mint})"
        )
    return (
        f"🟢 *Pump-Aegis v2.2 | {card.structure} ({branch_safe})*{token_label}{badge_line}\n"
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
        self._tg_client: Optional[httpx.AsyncClient] = None
        self._bg_tasks: Set[asyncio.Task] = set()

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

    def record_gate_block_sync(
        self,
        mint: str,
        gate_code: str,
        detail: str,
        curve_pct: float,
        slot: int,
        token_symbol: str = "",
        token_name: str = "",
    ) -> Dict[str, Any]:
        item = {
            "mint": mint,
            "gate": gate_code,
            "detail": detail,
            "curve_pct": round(curve_pct, 2),
            "slot": slot,
            "token_symbol": token_symbol,
            "token_name": token_name,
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
                await asyncio.wait_for(ws.send_text(text), timeout=1.0)
            except Exception:
                dead.append(ws)
        for d in dead:
            self._ws_clients.discard(d)

    def enqueue_telegram(self, markdown_text: str) -> None:
        """Fire-and-forget Telegram delivery so slow HTTP I/O never stalls the market stream."""
        if not self.tg_enabled:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if len(self._bg_tasks) >= 64:
            return
        task = loop.create_task(self._send_telegram(markdown_text))
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    async def close(self) -> None:
        for t in list(self._bg_tasks):
            t.cancel()
        if self._bg_tasks:
            await asyncio.gather(*self._bg_tasks, return_exceptions=True)
        if self._tg_client is not None:
            await self._tg_client.aclose()
            self._tg_client = None

    async def push_signal(self, card: SignalCard) -> None:
        payload = self.record_signal_sync(card)
        await self.broadcast(payload)
        if "HUMAN" in card.target_channels and self.tg_enabled:
            self.enqueue_telegram(format_telegram_signal_markdown(card))

    async def _send_telegram(self, markdown_text: str) -> bool:
        if not self.tg_enabled:
            return False
        url = f"https://api.telegram.org/bot{self.tg_bot_token}/sendMessage"
        try:
            if self._tg_client is None:
                self._tg_client = httpx.AsyncClient(timeout=3.0)
            client = self._tg_client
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
