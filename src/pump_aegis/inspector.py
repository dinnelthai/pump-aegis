"""On-Demand Pump.fun Contract Address (CA) Inner-Pool Microstructure & 8-Gate Inspector."""

from __future__ import annotations

import asyncio
import copy
import time
from typing import Any, Dict, List, Optional, Tuple

from pump_aegis.chain.constants import ACC_DISC_AMM_POOL, PUMP_PROGRAM, SOL_QUOTE_MINT_STRS, TOKEN_PROGRAM, WSOL_MINT, associated_token_address, bonding_curve_pda, canonical_pump_pool_pda, pk
from pump_aegis.chain.rpc_client import MultiRpcClient
from pump_aegis.engine import PumpAegisEngine
from pump_aegis.execution.curve_math import amm_price_sol_per_m
from pump_aegis.execution.order_executor import analyze_top_holders, decode_bonding_curve_meta
from pump_aegis.execution.pump_instructions import decode_amm_pool_account
from pump_aegis.ingest.live_sources import RawTxEnvelope, _parse_json_token_balances, extract_stealth_spl_transfers
from pump_aegis.ingest.pumpfun_decoder import b58decode, decode_bonding_curve_pda_account, decode_program_logs
from pump_aegis.models import EventKind
from pump_aegis.state.token_live_state import TokenLiveState


def _validate_pubkey(mint: str) -> bool:
    if not (32 <= len(s := (mint or "").strip()) <= 44): return False
    try: return len(b58decode(s)) == 32
    except Exception: return False


class _ReadOnlyReputationProxy:
    def __init__(self, base: Any) -> None: self._base = base
    def register_new_genesis_dev(self, dev_wallet: str) -> int: return int(self._base.dev_launch_counts.get(dev_wallet, 0))
    def __getattr__(self, name: str) -> Any: return getattr(self._base, name)


async def _replay_ca_from_rpc(mint: str, eng: PumpAegisEngine, rpc: MultiRpcClient, creator_hint: str = "", max_tx_fetch: int = 64, max_sig_pages: int = 10) -> Tuple[TokenLiveState, Dict[str, Any]]:
    st = TokenLiveState(mint, eng.cfg, _ReadOnlyReputationProxy(eng.reputation))  # type: ignore[arg-type]
    curve_addr, t_start, before_sig, all_sigs = str(bonding_curve_pda(mint)), time.monotonic(), None, []
    rmeta: Dict[str, Any] = {"total_curve_sigs": 0, "sampled_txs": 0, "fetched_txs": 0, "sig_pages": 0, "sig_history_capped": False, "full_genesis_covered": False, "init_v_quote_raw": 0}
    for page_idx in range(max_sig_pages):
        if page_idx > 0 and (time.monotonic() - t_start) > 3.8:
            rmeta["sig_history_capped"] = True; break
        try: batch = await asyncio.wait_for(rpc.get_signatures_for_address(curve_addr, limit=1000, before=before_sig), timeout=2.5)
        except Exception as exc:
            if page_idx == 0: rmeta["rpc_sig_error"] = str(exc)[:160]; return st, rmeta
            rmeta["sig_history_capped"] = True; break
        rmeta["sig_pages"] = page_idx + 1
        if not batch: break
        all_sigs.extend(batch)
        if len(batch) < 1000 or not (before_sig := str(batch[-1].get("signature") or "")): break
    else:
        if len(all_sigs) >= max_sig_pages * 1000: rmeta["sig_history_capped"] = True

    valid = [x for x in all_sigs if isinstance(x, dict) and x.get("err") is None and x.get("signature")]
    rmeta["total_curve_sigs"] = len(valid)
    if not valid: return st, rmeta
    chron = list(reversed(valid))
    rmeta["full_genesis_covered"] = (not rmeta["sig_history_capped"]) and len(chron) <= max_tx_fetch
    if len(chron) <= max_tx_fetch:
        selected = chron
    else:
        head_n, tail_n = min(22, max_tx_fetch // 3 + 2), min(16, max(12, max_tx_fetch // 4))
        mid_b, mid_p = max(8, max_tx_fetch - head_n - tail_n), chron[head_n : len(chron) - tail_n]
        selected = chron[:head_n] + (mid_p if len(mid_p) <= mid_b else [mid_p[int(round(i * (len(mid_p) - 1) / float(max(1, mid_b - 1))))] for i in range(mid_b)]) + chron[-tail_n:]
    rmeta["sampled_txs"] = len(selected)
    sem = asyncio.Semaphore(6)

    async def _fetch_one(idx: int, item: Dict[str, Any]) -> Optional[Tuple[int, int, str, Dict[str, Any]]]:
        sig, slot = str(item["signature"]), int(item.get("slot") or 0)
        async with sem:
            for att in range(2):
                try:
                    if tx := await asyncio.wait_for(rpc.get_transaction(sig), timeout=2.8): return (idx, slot, sig, tx)
                except Exception:
                    if att == 0: await asyncio.sleep(0.08)
        return None

    tx_items = sorted((x for x in await asyncio.gather(*(_fetch_one(i, it) for i, it in enumerate(selected))) if x is not None), key=lambda r: r[0])
    rmeta["fetched_txs"] = len(tx_items)
    v_sol_init, init_vq, seq = eng.cfg.protocol.virtual_sol_init, 0, 0
    for _, slot, sig, tx in tx_items:
        if (meta := tx.get("meta") or {}).get("err") is not None: continue
        bt, fee, logs = int(tx.get("blockTime") or 0), int(meta.get("fee") or 5000), list(meta.get("logMessages") or [])
        evs = decode_program_logs(logs, slot=slot, tx_sig=sig, gas_lamports=fee, fallback_block_time=bt, seq_start=seq)
        seq += len(evs) + 1
        for e in evs:
            if e.mint != mint: continue
            if e.kind in (EventKind.BUY, EventKind.SELL) and e.sol_amount <= 0.0 and e.quote_amount_raw > 0 and e.quote_mint not in SOL_QUOTE_MINT_STRS:
                if (vqd := e.virtual_quote_reserves_raw - e.real_quote_reserves_raw) > 0: init_vq = vqd
                e.sol_amount = v_sol_init * (float(e.quote_amount_raw) / float(init_vq if init_vq > 0 else max(1, e.virtual_quote_reserves_raw)))
            st.apply_event(e)
        if not st.is_outer_pool and ((pre_b := _parse_json_token_balances(meta.get("preTokenBalances"))) or (post_b := _parse_json_token_balances(meta.get("postTokenBalances")))):
            post_b = _parse_json_token_balances(meta.get("postTokenBalances")) if not pre_b else (_parse_json_token_balances(meta.get("postTokenBalances")))
            for sp in extract_stealth_spl_transfers(RawTxEnvelope(slot, sig, logs, fee, "rpc_inspect", time.monotonic(), bt, pre_b, post_b), evs, bt, seq):
                if sp.mint == mint: st.apply_event(sp)
    rmeta["init_v_quote_raw"] = init_vq
    if creator_hint and (not st.dev_wallet or st.dev_wallet == "UNKNOWN_DEV"):
        st.dev_wallet, st.dev_prior_launches = creator_hint, int(eng.reputation.dev_launch_counts.get(creator_hint, 0))
        st._check_syndicate_wallet(creator_hint)
        if eng.reputation.is_serial_rugger(creator_hint): st.seen_serial_rugger = True
    return st, rmeta


def _sc(sid: str, title: str, rows: List[Tuple[str, bool, str, str]]) -> Dict[str, Any]:
    items = [{"label": lb, "ok": ok, "val": vl, "req": rq} for lb, ok, vl, rq in rows]
    return {"id": sid, "title": title, "matched": all(x["ok"] for x in items), "score": f"{sum(1 for x in items if x['ok'])}/{len(items)}", "items": items}


async def inspect_token_ca(mint: str, eng: PumpAegisEngine, rpc: Optional[MultiRpcClient] = None) -> Dict[str, Any]:
    t0, mint = time.monotonic(), (mint or "").strip()
    if not _validate_pubkey(mint):
        raise ValueError(f"无效的 Solana 合约地址 (CA): {mint!r}")
    cfg, mem_st = eng.cfg, eng.active_pools.get(mint)
    state: Optional[TokenLiveState] = copy.copy(mem_st) if mem_st is not None else None
    data_source, rmeta = ("LIVE_STREAM_MEMORY" if state is not None else "OFFLINE_MEMORY_ONLY"), {}
    curve_dec, mint_meta, curve_pump_owned, largest_raw = None, None, False, []
    q_mint, q_dec, outer_amm_p, outer_q_p, amm_b_vault = str(WSOL_MINT), 9, 0.0, 0.0, ""

    if rpc is not None:
        cpda, ppda = str(bonding_curve_pda(mint)), str(canonical_pump_pool_pda(mint))
        try:
            m_acc, c_acc, p_acc = await asyncio.wait_for(rpc.get_multiple_accounts([mint, cpda, ppda]), timeout=3.0)
            curve_pump_owned = c_acc is not None and c_acc.owner == str(PUMP_PROGRAM)
            mint_meta = decode_bonding_curve_meta(mint, m_acc.owner if m_acc else "", c_acc.data if c_acc else None)
            if mint_meta.quote_mint and mint_meta.quote_mint not in SOL_QUOTE_MINT_STRS:
                q_mint, cpp = mint_meta.quote_mint, str(canonical_pump_pool_pda(mint, pk(mint_meta.quote_mint)))
                qa, pa = await asyncio.wait_for(rpc.get_multiple_accounts([q_mint, cpp]), timeout=2.5)
                if qa is not None and len(qa.data) > 44: q_dec = int(qa.data[44])
                if pa is not None: p_acc, ppda = pa, cpp
            if c_acc is not None: curve_dec = decode_bonding_curve_pda_account(c_acc.data)
            if p_acc is not None and p_acc.data[:8] == ACC_DISC_AMM_POOL:
                pinfo = decode_amm_pool_account(pk(ppda), p_acc.data)
                amm_b_vault = str(pinfo.pool_base_token_account)
                vb, vq = await asyncio.wait_for(rpc.get_multiple_accounts([amm_b_vault, str(pinfo.pool_quote_token_account)]), timeout=2.5)
                if vb is not None and vq is not None:
                    rb, rq, rvq = int.from_bytes(vb.data[64:72], "little"), int.from_bytes(vq.data[64:72], "little"), int(pinfo.virtual_quote_reserves)
                    if q_mint in SOL_QUOTE_MINT_STRS: outer_amm_p = amm_price_sol_per_m(rb, rq, rvq)
                    elif rb > 0: outer_q_p = (float(rq + rvq) / float(10 ** q_dec)) / (float(rb) / 1e12)
        except Exception as exc: rmeta["account_fetch_warning"] = str(exc)[:160]

        if state is None or (not state.has_genesis_mint and state.valid_swap_count < 8):
            rep_st, rm = await _replay_ca_from_rpc(mint, eng, rpc, creator_hint=(mint_meta.creator if mint_meta else ""))
            rmeta.update(rm)
            if state is None or rep_st.valid_swap_count >= state.valid_swap_count:
                state, data_source = rep_st, ("ONCHAIN_RPC_REPLAY" if rm.get("fetched_txs", 0) > 0 else "ONCHAIN_ACCOUNT_SNAPSHOT")
        if outer_q_p > 0.0 and outer_amm_p <= 0.0:
            ivq = int(rmeta.get("init_v_quote_raw") or 0)
            outer_amm_p = outer_q_p * (cfg.protocol.virtual_sol_init / (ivq / float(10 ** q_dec))) if ivq > 0 else outer_q_p
        try: largest_raw = await asyncio.wait_for(rpc.get_token_largest_accounts(mint), timeout=2.0)
        except Exception: largest_raw = []

    if state is None:
        state = TokenLiveState(mint, cfg, _ReadOnlyReputationProxy(eng.reputation))  # type: ignore[arg-type]
    if mint_meta is not None:
        state.token_program = state.token_program or mint_meta.token_program
        state.is_cashback, state.is_mayhem = state.is_cashback or mint_meta.is_cashback, state.is_mayhem or mint_meta.is_mayhem
        if mint_meta.complete:
            state.is_graduated = state.is_outer_pool = True; state.curve_pct = state.peak_curve_pct = 100.0
        if mint_meta.creator and (not state.dev_wallet or state.dev_wallet == "UNKNOWN_DEV"):
            state.dev_wallet, state.dev_prior_launches = mint_meta.creator, int(eng.reputation.dev_launch_counts.get(mint_meta.creator, 0))
            state._check_syndicate_wallet(mint_meta.creator)
    if curve_dec is not None:
        if curve_dec["complete"]:
            state.is_graduated = state.is_outer_pool = True; state.curve_pct = state.peak_curve_pct = 100.0
        else:
            ecp = min(100.0, max(0.0, (1.0 - float(curve_dec["real_token_reserves_ui"]) / cfg.protocol.real_curve_tokens_init_ui) * 100.0))
            state.curve_pct, state.peak_curve_pct = ecp, max(state.peak_curve_pct, ecp)
            if (vt := float(curve_dec["virtual_token_reserves_ui"])) > 0 and (vs := float(curve_dec["virtual_sol_reserves"])) > 0:
                state.last_price_sol_per_m = vs / (vt / 1e6)
    if outer_amm_p > 0:
        state.outer_last_price_sol_per_m, state.outer_peak_price_sol_per_m = outer_amm_p, max(state.outer_peak_price_sol_per_m, outer_amm_p)

    tp, extra_excl = (state.token_program or str(TOKEN_PROGRAM)), ({amm_b_vault} if amm_b_vault else set())
    try: extra_excl.add(str(associated_token_address(canonical_pump_pool_pda(mint, pk(q_mint) if q_mint not in SOL_QUOTE_MINT_STRS else WSOL_MINT), mint, tp)))
    except Exception: pass
    is_full = bool(rmeta.get("full_genesis_covered", data_source == "LIVE_STREAM_MEMORY"))
    top10_pct, top_holders, stealth_holders = analyze_top_holders(mint, tp, largest_raw, state.wallet_cum_bought_tokens, extra_excluded=extra_excl, check_stealth=bool(is_full and not state.is_graduated and state.has_genesis_mint and state.valid_swap_count >= 5), stealth_min_pct=1.5, curve_share_floor=0.18)
    l2b_ok = (top10_pct <= 45.0) and not stealth_holders
    l2b_det = f"Top10={top10_pct:.1f}% (<=45%), 隐身白号={len(stealth_holders)}" if l2b_ok else (f"检测到 {len(stealth_holders)} 个 >=1.5% 未买隐身暗仓 (最大 {stealth_holders[0]['supply_pct']:.1f}%)" if stealth_holders else f"前10大持仓过度集中 Top10={top10_pct:.1f}% > 45%")
    g_cfg, is_sol_q, auth_curve = cfg.gates, (q_mint in SOL_QUOTE_MINT_STRS), (curve_pump_owned or mint.endswith(cfg.protocol.address_suffix))
    eff_zb, disp_val = (state.zero_buy_dump_seen if is_full else False), state.buyer_dispersion
    mm_badge = f"🌟 强庄做市桥接组在场 ({state.seen_mm_whitelist_syndicate.syndicate_id})" if state.seen_mm_whitelist_syndicate is not None else None
    s1_cfg, s2_cfg, ex_cfg = cfg.s1, cfg.s2, cfg.exit

    gates_checklist = [{"code": c, "name": n, "passed": ok, "current": cur, "threshold": thr} for c, n, ok, cur, thr in (
        ("G0_SCOPE", "纯正 Pump.fun SOL 曲线守卫", auth_curve and is_sol_q and not state.is_cashback and not (cfg.protocol.reject_mayhem_coins and state.is_mayhem) and state.fee_bps_total <= 250, f"curve={'Pump官方' if auth_curve else '非Pump'}, quote={'SOL' if is_sol_q else q_mint[:6] + '…(非SOL池)'}, suffix={'pump' if mint.endswith('pump') else 'custom'}, fee={state.fee_bps_total or 125}bps, cashback={state.is_cashback}, mayhem={state.is_mayhem}", "Pump官方曲线 & SOL计价池 & 非Cashback/Mayhem & fee<=250bps"),
        ("L1_FACTORY_DEV", "Gate L1 · 连发流水线 Dev 拦截", state.dev_prior_launches <= g_cfg.l1_max_prior_launches, f"历史发盘 {state.dev_prior_launches} 次 ({state.dev_wallet[:8] + '…' if state.dev_wallet else '未知'})", f"<= {g_cfg.l1_max_prior_launches} 次"),
        ("L1B_BURNER_BRIDGE", "Gate L1b · Master 5 换壳烧录集团反查", not state.seen_burner_empire_bridge, f"命中黑名单 {state.seen_burner_match.syndicate_id}" if (state.seen_burner_empire_bridge and state.seen_burner_match) else (mm_badge or "干净（未命中换壳黑名单）"), "0 黑名单桥接号"),
        ("L2_STEALTH_SPL", "Gate L2 · 盘中 SPL 暗转分仓 & 零买白号砸盘", state.spl_transfer_count == 0 and not eff_zb, f"SPL暗转={state.spl_transfer_count} 次, 零买白号砸盘={eff_zb}" + ("" if is_full else " (高频盘分层抽样免除跨笔漏买误判)"), "0 次暗转 & 无白号超卖"),
        ("L2B_ONCHAIN_HOLDERS", "Gate L2b · 链上真实 Top10 持仓照妖镜", l2b_ok, l2b_det, "Top10 <= 45% 且无 >=1.5% 隐身白号"),
        ("L3_RUGGER_CABAL", "Gate L3 · Master 1 创世协同 / 非标 Gas 惯犯团伙", not state.seen_serial_rugger, "命中 SERIAL_RUGGER 团伙" if state.seen_serial_rugger else "未发现创世协同或非标 Gas 惯犯", f"Slot 0..{g_cfg.l3_max_slot_offset} 无惯犯团伙抢筹"),
        ("L4_MID_BLEED", "Gate L4 · 双侧捆绑温水慢出死区 (5%-70%)", not state.s01_mid_bleed, f"S01初始={state.s01_supply_pct:.1f}%, 已卸载={state.s01_offload_ratio * 100:.1f}%, 残余={state.s01_unexited_pct:.1f}%", "若捆绑>=12%，禁止停在 5%-70% 慢出区"),
        ("L5_FAKE_WASH", "Gate L5 · 真实散户买盘分散度 (防 BumpBot/夹子)", state.valid_swap_count < 5 or disp_val >= s1_cfg.min_buyer_dispersion, f"分散度={disp_val:.3f} (独立有机买家 {len(state.organic_buyers_seen)} 人 / {state.organic_buy_tx_count} 笔, 行为夹子={len(state.behavioral_mev_wallets)})", f">= {s1_cfg.min_buyer_dispersion:.2f} (S1) / >= {s2_cfg.min_buyer_dispersion:.2f} (S2)"),
    )]
    all_ok, wi, now_ref = all(g["passed"] for g in gates_checklist), state.wave_whale_metrics(min_whale_sol=1.0), (state.last_event_ts or int(time.time()))
    elapsed, sec_pk = (state.elapsed_sec(now_ref) if state.genesis_ts > 0 else 0), state.sec_since_peak(now_ref)
    ref_p = state.outer_last_price_sol_per_m if (state.is_graduated and state.outer_last_price_sol_per_m > 0) else state.last_price_sol_per_m
    vwap_r = (ref_p / state.live_vwap_sol_per_m) if (state.live_vwap_sol_per_m > 0 and ref_p > 0) else 1.0
    cp, org_n, gp = state.curve_pct, len(state.organic_buyers_seen), ("全部排雷门通过 (G0-L5)", all_ok, "PASS" if all_ok else "BLOCKED", "ALL PASS")

    scorecards = [
        _sc("ALPHA_1_WASHOUT_COHORT", "Alpha-1 · 创世洗净换手 + 跟新大户 Cohort", [gp, ("S1 曲线区间", s1_cfg.curve_pct_min <= cp <= s1_cfg.curve_pct_max, f"{cp:.1f}%", f"{s1_cfg.curve_pct_min:.0f}% - {s1_cfg.curve_pct_max:.0f}%"), ("创世毒筹已洗净 (S01卸载率)", state.s01_offload_ratio >= s1_cfg.branch_b_min_offload_ratio and state.s01_unexited_pct <= s1_cfg.branch_b_max_unexited_pct, f"卸载 {state.s01_offload_ratio * 100:.0f}% / 残余 {state.s01_unexited_pct:.1f}%", f">={s1_cfg.branch_b_min_offload_ratio * 100:.0f}% 且残余<={s1_cfg.branch_b_max_unexited_pct:.0f}%"), ("散户承接厚度 / 10s脉冲", org_n >= s2_cfg.min_organic_buyers or state.u10s_buyers >= s1_cfg.manual_ref_u10s_buyers, f"有机买家 {org_n}人 / u10s={state.u10s_buyers}", f"买家>={s2_cfg.min_organic_buyers} 或 u10s>={s1_cfg.manual_ref_u10s_buyers}"), ("盘中大户 Cohort 未派发", wi["whale_offload_ratio"] < 0.20, f"大户 {int(wi['whale_count'])}人 ({wi['whale_supply_pct']:.1f}%), 减仓 {wi['whale_offload_ratio'] * 100:.1f}%", "减仓 < 20%")]),
        _sc("ALPHA_2_FAST_CONSOLIDATION", "Alpha-2 · 均价上方横盘二次点火 (S2-B)", [gp, ("曲线区间", s2_cfg.curve_pct_min <= cp <= s2_cfg.curve_pct_max, f"{cp:.1f}%", f"{s2_cfg.curve_pct_min:.0f}% - {s2_cfg.curve_pct_max:.0f}%"), ("均价上方缩量横盘", s2_cfg.branch_b_min_sec_since_peak <= sec_pk <= s2_cfg.branch_b_max_sec_since_peak and vwap_r >= s2_cfg.branch_b_min_vwap_ratio, f"距前高 {sec_pk}s, VWAP比 {vwap_r:.2f}x", f"{s2_cfg.branch_b_min_sec_since_peak}-{s2_cfg.branch_b_max_sec_since_peak}s & >={s2_cfg.branch_b_min_vwap_ratio:.2f}x VWAP"), ("真实买家厚度 & 零内部砸盘", org_n >= s2_cfg.min_organic_buyers and not state.s01_first_sell_fired, f"买家 {org_n}人, 首卖={state.s01_first_sell_fired}", f"买家>={s2_cfg.min_organic_buyers} & 首卖=False")]),
        _sc("S2_VELOCITY_SURGE", "S2-A · 主升段多买家动量脉冲突破", [("全部排雷门 + 分散度达标", all_ok and disp_val >= s2_cfg.min_buyer_dispersion, f"disp={disp_val:.2f}", f">= {s2_cfg.min_buyer_dispersion:.2f}"), ("S2 曲线带 & 近峰值突破", s2_cfg.curve_pct_min <= cp <= s2_cfg.curve_pct_max and cp >= state.peak_curve_pct * s2_cfg.near_peak_curve_ratio, f"{cp:.1f}% (峰 {state.peak_curve_pct:.1f}%)", f"{s2_cfg.curve_pct_min:.0f}%-{s2_cfg.curve_pct_max:.0f}% & >={s2_cfg.near_peak_curve_ratio:.2f}x峰"), ("10秒买盘脉冲强度", state.u10s_buyers >= s2_cfg.min_u10s_buyers and state.net10s_sol >= s2_cfg.min_net10s_sol and state.buy_sell_ratio_10s >= s2_cfg.min_buy_sell_ratio_10s, f"u10s={state.u10s_buyers}, net={state.net10s_sol:+.2f}◎, B/S={state.buy_sell_ratio_10s:.2f}", f"u10s>={s2_cfg.min_u10s_buyers}, net>={s2_cfg.min_net10s_sol:.1f}◎, B/S>={s2_cfg.min_buy_sell_ratio_10s:.1f}")]),
        _sc("CROSS_POOL_OUTER_CARRY", "94% → 外盘 PumpSwap 顺移资格评估 (60% 保本 + 40% 外盘)", [("毕业进度 / 外盘状态", cp >= cfg.runtime.grad_watch_curve_min or state.is_graduated, "已毕业外盘" if state.is_graduated else f"内盘 {cp:.1f}%", f">= {cfg.runtime.grad_watch_curve_min:.0f}% 或已毕业"), ("无暗仓/老鼠仓超标 (非 Danger)", all_ok and state.cabal_hold_pct <= ex_cfg.danger_max_cabal_hold_pct and state.live_purity_score >= ex_cfg.danger_min_purity_score and wi["whale_offload_ratio"] < 0.25, f"纯度={state.live_purity_score:.1f}, 团伙={state.cabal_hold_pct:.1f}%", f"纯度>={ex_cfg.danger_min_purity_score:.0f} & 团伙<={ex_cfg.danger_max_cabal_hold_pct:.0f}%"), ("早期筹码充分换手", state.early_float_turnover >= ex_cfg.healthy_RuleA_min_turnover, f"{state.early_float_turnover * 100:.1f}%", f">= {ex_cfg.healthy_RuleA_min_turnover * 100:.0f}%"), ("主力大户 Cohort 锁仓顺移外盘", wi["whale_offload_ratio"] < 0.25, f"大户减仓 {wi['whale_offload_ratio'] * 100:.1f}%", "< 25% (顺移 40% 外盘仓)")]),
    ]
    matched_ids, failed_gates = [s["id"] for s in scorecards if s["matched"]], [g["code"] for g in gates_checklist if not g["passed"]]
    v_st, hl = ("BLOCKED_LETHAL_GATE", f"❌ 致死排雷门拦截 ({', '.join(failed_gates)}) — 严禁入场") if not all_ok else (("ACTIONABLE_ALPHA", f"✅ 排雷全过 · 命中正期望结构 ({', '.join(matched_ids)})") if matched_ids else ("CLEAN_WATCH", "🟡 筹码底子干净（8 道排雷门全过），当前未处于最佳买点区间，可观察等待结构触发"))
    return {
        "mint": mint, "inspected_ts": int(time.time()), "latency_ms": round((time.monotonic() - t0) * 1000.0, 1), "data_source": data_source, "replay_meta": rmeta,
        "verdict": {"status": v_st, "headline": hl, "all_gates_passed": all_ok, "failed_gates": failed_gates, "matched_structures": matched_ids, "mm_syndicate_badge": mm_badge},
        "overview": {"token_symbol": state.token_symbol or "", "token_name": state.token_name or "", "dev_wallet": state.dev_wallet, "token_program": tp, "phase": "GRADUATED_PUMPSWAP_AMM" if state.is_graduated else "INNER_BONDING_CURVE", "is_graduated": state.is_graduated, "has_genesis_mint": state.has_genesis_mint, "curve_pct": round(cp, 2), "peak_curve_pct": round(state.peak_curve_pct, 2), "inner_price_sol_per_m": round(state.last_price_sol_per_m, 6), "outer_price_sol_per_m": round(state.outer_last_price_sol_per_m, 6), "outer_quote_price_per_m": round(outer_q_p, 6), "quote_mint": "SOL" if is_sol_q else q_mint, "is_sol_quote": is_sol_q, "live_vwap_sol_per_m": round(state.live_vwap_sol_per_m, 6), "vwap_ratio": round(vwap_r, 3), "elapsed_sec": elapsed, "sec_since_peak": sec_pk, "valid_swap_count": state.valid_swap_count, "fee_bps_total": state.fee_bps_total or 125, "is_cashback": state.is_cashback, "is_mayhem": state.is_mayhem},
        "metrics": {"s01_wallets": len(state.s01_holdings), "s01_supply_pct": round(state.s01_supply_pct, 2), "s01_offload_ratio_pct": round(state.s01_offload_ratio * 100.0, 1), "s01_unexited_pct": round(state.s01_unexited_pct, 2), "s01_first_sell_fired": state.s01_first_sell_fired, "whale_count": int(wi["whale_count"]), "whale_supply_pct": wi["whale_supply_pct"], "whale_offload_ratio_pct": round(wi["whale_offload_ratio"] * 100.0, 1), "anchor_cohort_wallets": len(state.snapshot_anchor_cohort(min_whale_sol=1.0, max_wallets=8)), "top10_onchain_pct": top10_pct, "top5_observed_pct": wi["top5_observed_hold_pct"], "organic_buyers": org_n, "behavioral_mev_wallets": len(state.behavioral_mev_wallets), "buyer_dispersion": round(disp_val, 3), "live_purity_score": round(state.live_purity_score, 1), "early_float_turnover_pct": round(state.early_float_turnover * 100.0, 1), "cabal_hold_pct": round(state.cabal_hold_pct, 2), "u10s_buyers": state.u10s_buyers, "net10s_sol": round(state.net10s_sol, 3), "buy10s_sol": round(state.buy10s_sol, 3), "sell10s_sol": round(state.sell10s_sol, 3), "buy_sell_ratio_10s": round(state.buy_sell_ratio_10s, 2), "consec_inflow_slots": state.consec_inflow_slots},
        "gates_checklist": gates_checklist, "scorecards": scorecards, "top_holders": top_holders,
    }
