"""WebSocket Signal Push Hub & Telegram Markdown Alert Service."""

from __future__ import annotations

import asyncio
from collections import deque
import os
from typing import Any, Deque, Dict, Optional, Set

import httpx
import orjson

from pump_aegis.models import PositionRecord, SignalCard

_GRAD_STYLE = {
    "GRAD_94_DANGER_EXIT_100": ("🔴 *Pump-Aegis v2.2 | 92%-96% 毕业危险抢跑预警*", "已持仓建议 *100% 抢跑清仓*，严禁高位裸追或格局外盘"),
    "GRAD_94_HEALTHY_60_40": ("🟣 *Pump-Aegis v2.2 | 92%-96% 毕业白名单观察卡 (抽六留四)*", "禁止内盘盲追；已持仓先卖 *60%* 锁利，留 *40%* 博外盘 >=1.5x 无上限移动止盈"),
}


def format_telegram_signal_markdown(card: SignalCard) -> str:
    badge, tlabel = (f"\n{card.mm_syndicate_badge}" if card.mm_syndicate_badge else ""), (f" · *${card.token_symbol}*" if card.token_symbol else "")
    links = f"[Pump.fun](https://pump.fun/coin/{card.mint}) · [GMGN](https://gmgn.ai/sol/token/{card.mint})"
    if card.structure == "GRAD_WATCH":
        head, action = _GRAD_STYLE.get(card.branch, ("🟡 *Pump-Aegis v2.2 | 92%-96% 临近毕业分流观察*", "中性筹码池，已持仓建议内盘稳健止盈落袋，禁止高位裸追"))
        return f"{head}{tlabel}{badge}\n• *Mint*: `{card.mint}`\n• *曲线进度*: `{card.curve_pct:.1f}%` | *纯度*: `{card.live_purity_score:.1f}` | *底部换手*: `{card.early_float_turnover * 100:.0f}%`\n• *团伙未出仓*: `{card.cabal_hold_pct:.1f}%` | *S01 未出清*: `{card.s01_unexited_pct:.1f}%`\n• *分流建议*: {action}\n• {links}"
    return f"🟢 *Pump-Aegis v2.2 | {card.structure} ({card.branch.replace('_', '-')})*{tlabel}{badge}\n• *Mint*: `{card.mint}`\n• *曲线进度*: `{card.curve_pct:.1f}%` (最高 `{card.peak_curve_pct:.1f}%`)\n• *10s 脉冲*: `{card.u10s_buyers}` 独立真买家 | 净流入 `{card.net10s_sol:+.2f} SOL`\n• *散户分散度*: `{card.buyer_dispersion:.2f}` (`{card.organic_buyers_count}` 人) | *纯度*: `{card.live_purity_score:.1f}`\n• *S01 未出清底仓*: `{card.s01_unexited_pct:.1f}%` (换手 `{card.s01_offload_ratio * 100:.0f}%`)\n• *限价滑点上限*: `{card.max_buy_slippage_pct * 100:.0f}%` | {links}"


class SignalPushHub:
    def __init__(self, max_history: int = 200, tg_bot_token: Optional[str] = None, tg_chat_id: Optional[str] = None) -> None:
        self.signals_history, self.gate_blocks_history, self.position_events_history = deque(maxlen=max_history), deque(maxlen=max_history), deque(maxlen=max_history)
        self._ws_clients, self._bg_tasks, self._tg_client = set(), set(), None
        self.tg_bot_token = tg_bot_token if tg_bot_token is not None else os.environ.get("TELEGRAM_BOT_TOKEN", "")
        self.tg_chat_id = tg_chat_id if tg_chat_id is not None else os.environ.get("TELEGRAM_CHAT_ID", "")

    @property
    def tg_enabled(self) -> bool: return bool(self.tg_bot_token and self.tg_chat_id)
    def register_ws(self, ws: Any) -> None: self._ws_clients.add(ws)
    def unregister_ws(self, ws: Any) -> None: self._ws_clients.discard(ws)

    def record_signal_sync(self, card: SignalCard) -> Dict[str, Any]:
        self.signals_history.appendleft(d := card.to_dict())
        return {"type": "SIGNAL", "data": d}

    def record_gate_block_sync(self, mint: str, gate_code: str, detail: str, curve_pct: float, slot: int, token_symbol: str = "", token_name: str = "") -> Dict[str, Any]:
        self.gate_blocks_history.appendleft(item := {"mint": mint, "gate": gate_code, "detail": detail, "curve_pct": round(curve_pct, 2), "slot": slot, "token_symbol": token_symbol, "token_name": token_name})
        return {"type": "GATE_BLOCK", "data": item}

    def record_position_sync(self, pos: PositionRecord) -> Dict[str, Any]:
        self.position_events_history.appendleft(item := pos.to_dict())
        return {"type": "POSITION_UPDATE", "data": item}

    async def broadcast(self, event_payload: Dict[str, Any]) -> None:
        if not self._ws_clients: return
        text = orjson.dumps(event_payload).decode("utf-8")
        for ws in list(self._ws_clients):
            try: await asyncio.wait_for(ws.send_text(text), timeout=1.0)
            except Exception: self._ws_clients.discard(ws)

    def enqueue_telegram(self, markdown_text: str) -> None:
        if not self.tg_enabled or len(self._bg_tasks) >= 64: return
        try:
            self._bg_tasks.add(task := asyncio.get_running_loop().create_task(self._send_telegram(markdown_text)))
            task.add_done_callback(self._bg_tasks.discard)
        except RuntimeError: pass

    async def close(self) -> None:
        for t in list(self._bg_tasks): t.cancel()
        if self._bg_tasks: await asyncio.gather(*self._bg_tasks, return_exceptions=True)
        if self._tg_client is not None:
            await self._tg_client.aclose(); self._tg_client = None

    async def push_signal(self, card: SignalCard) -> None:
        await self.broadcast(self.record_signal_sync(card))
        if "HUMAN" in card.target_channels and self.tg_enabled:
            self.enqueue_telegram(format_telegram_signal_markdown(card))

    async def _send_telegram(self, markdown_text: str) -> bool:
        if not self.tg_enabled: return False
        try:
            if self._tg_client is None: self._tg_client = httpx.AsyncClient(timeout=3.0)
            url, base = f"https://api.telegram.org/bot{self.tg_bot_token}/sendMessage", {"chat_id": self.tg_chat_id, "text": markdown_text, "disable_web_page_preview": True}
            resp = await self._tg_client.post(url, json={**base, "parse_mode": "Markdown"})
            if resp.status_code == 400: resp = await self._tg_client.post(url, json=base)
            return resp.status_code == 200
        except Exception: return False
