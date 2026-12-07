"""On-Demand Pump.fun Contract Address (CA) Inner-Pool Microstructure & 8-Gate Inspector.

Evaluates ANY Pump.fun CA (`...pump` or custom SPL/Token-2022 mint) against the exact live
Pump-Aegis filtering & structural arbitrage suite:
  1. Uses live `TokenLiveState` in RAM (`0ms`) when observed on stream;
  2. Otherwise reconstructs causal inner-pool state on-demand via free standard JSON-RPC
     (`getMultipleAccounts` + `getSignaturesForAddress(limit=1000)` + genesis/tail `getTransaction`
     replay + `getTokenLargestAccounts` Top-10 & stealth-SPL holder check + PumpSwap AMM outer quote).
"""

from __future__ import annotations

import asyncio
import copy
import time
from typing import Any, Dict, List, Optional, Tuple

from pump_aegis.chain.constants import (
    ACC_DISC_AMM_POOL,
    PUMP_PROGRAM,
    SOL_QUOTE_MINT_STRS,
    TOKEN_PROGRAM,
    WSOL_MINT,
    associated_token_address,
    bonding_curve_pda,
    canonical_pump_pool_pda,
    pk,
)
from pump_aegis.chain.rpc_client import MultiRpcClient
from pump_aegis.engine import PumpAegisEngine
from pump_aegis.execution.curve_math import amm_price_sol_per_m
from pump_aegis.execution.order_executor import decode_bonding_curve_meta
from pump_aegis.execution.pump_instructions import decode_amm_pool_account
from pump_aegis.ingest.live_sources import RawTxEnvelope, _parse_json_token_balances, extract_stealth_spl_transfers
from pump_aegis.ingest.pumpfun_decoder import (
    b58decode,
    decode_bonding_curve_pda_account,
    decode_program_logs,
)
from pump_aegis.models import ChainEvent, EventKind
from pump_aegis.state.token_live_state import TokenLiveState
from pump_aegis.strategy.lethal_gates import evaluate_lethal_gates


def _validate_pubkey(mint: str) -> bool:
    s = (mint or "").strip()
    if not (32 <= len(s) <= 44):
        return False
    try:
        raw = b58decode(s)
        return len(raw) == 32
    except Exception:  # noqa: BLE001
        return False


class _ReadOnlyReputationProxy:
    """Wraps `ReputationStore` so inspecting arbitrary historical CAs never mutates live dev launch counts."""

    def __init__(self, base: Any) -> None:
        self._base = base

    def register_new_genesis_dev(self, dev_wallet: str) -> int:
        return int(self._base.dev_launch_counts.get(dev_wallet, 0))

    def __getattr__(self, name: str) -> Any:
        return getattr(self._base, name)


async def _replay_ca_from_rpc(
    mint: str,
    eng: PumpAegisEngine,
    rpc: MultiRpcClient,
    creator_hint: str = "",
    max_tx_fetch: int = 64,
    max_sig_pages: int = 10,
) -> Tuple[TokenLiveState, Dict[str, Any]]:
    """Reconstruct `TokenLiveState` from on-chain BondingCurve transaction history (genesis + stratified lifecycle)."""
    ro_rep = _ReadOnlyReputationProxy(eng.reputation)
    st = TokenLiveState(mint, eng.cfg, ro_rep)  # type: ignore[arg-type]
    curve_addr = str(bonding_curve_pda(mint))
    replay_meta: Dict[str, Any] = {
        "total_curve_sigs": 0,
        "sampled_txs": 0,
        "fetched_txs": 0,
        "sig_pages": 0,
        "sig_history_capped": False,
        "full_genesis_covered": False,
        "init_v_quote_raw": 0,
    }

    # Paginate `getSignaturesForAddress` backwards so graduated 1,000+ tx curves still reach true Genesis Slot 0..1!
    all_sigs_raw: List[Dict[str, Any]] = []
    before_sig: Optional[str] = None
    t_sig_start = time.monotonic()
    for page_idx in range(max_sig_pages):
        if page_idx > 0 and (time.monotonic() - t_sig_start) > 3.8:
            replay_meta["sig_history_capped"] = True
            break
        try:
            batch = await asyncio.wait_for(
                rpc.get_signatures_for_address(curve_addr, limit=1000, before=before_sig),
                timeout=2.5,
            )
        except Exception as exc:  # noqa: BLE001
            if page_idx == 0:
                replay_meta["rpc_sig_error"] = str(exc)[:160]
                return st, replay_meta
            replay_meta["sig_history_capped"] = True
            break
        replay_meta["sig_pages"] = page_idx + 1
        if not batch:
            break
        all_sigs_raw.extend(batch)
        if len(batch) < 1000:
            break
        before_sig = str(batch[-1].get("signature") or "")
        if not before_sig:
            break
    else:
        if len(all_sigs_raw) >= max_sig_pages * 1000:
            replay_meta["sig_history_capped"] = True

    valid_sigs = [x for x in all_sigs_raw if isinstance(x, dict) and x.get("err") is None and x.get("signature")]
    replay_meta["total_curve_sigs"] = len(valid_sigs)
    if not valid_sigs:
        return st, replay_meta

    # `getSignaturesForAddress` returns newest -> oldest. Reverse to chronological oldest -> newest!
    chron_sigs = list(reversed(valid_sigs))
    full_covered = (not replay_meta["sig_history_capped"]) and len(chron_sigs) <= max_tx_fetch
    if len(chron_sigs) <= max_tx_fetch:
        selected = chron_sigs
    else:
        # Stratified lifecycle sampling:
        #   - first 22 txs: Genesis CreateEvent + Dev buy + Slot 0..1 S01 bundle
        #   - middle 26 txs: evenly strided across inner curve (organic buyers, whales, washout, peak, VWAP)
        #   - last 16 txs: latest active 10s pulse or graduation migration
        head_n = min(22, max_tx_fetch // 3 + 2)
        tail_n = min(16, max(12, max_tx_fetch // 4))
        mid_budget = max(8, max_tx_fetch - head_n - tail_n)
        mid_pool = chron_sigs[head_n : len(chron_sigs) - tail_n]
        if len(mid_pool) <= mid_budget:
            mid_sel = mid_pool
        else:
            step = (len(mid_pool) - 1) / float(max(1, mid_budget - 1))
            mid_sel = [mid_pool[int(round(i * step))] for i in range(mid_budget)]
        selected = chron_sigs[:head_n] + mid_sel + chron_sigs[-tail_n:]
    replay_meta["sampled_txs"] = len(selected)
    replay_meta["full_genesis_covered"] = full_covered

    sem = asyncio.Semaphore(6)

    async def _fetch_one(idx_order: int, item: Dict[str, Any]) -> Optional[Tuple[int, int, str, Dict[str, Any]]]:
        sig = str(item["signature"])
        slot = int(item.get("slot") or 0)
        async with sem:
            for attempt in range(2):
                try:
                    tx = await asyncio.wait_for(rpc.get_transaction(sig), timeout=2.8)
                    if tx:
                        return (idx_order, slot, sig, tx)
                except Exception:  # noqa: BLE001
                    if attempt == 0:
                        await asyncio.sleep(0.08)
        return None

    fetched = await asyncio.gather(*(_fetch_one(i, it) for i, it in enumerate(selected)))
    tx_items = sorted((x for x in fetched if x is not None), key=lambda row: row[0])
    replay_meta["fetched_txs"] = len(tx_items)

    v_sol_init = eng.cfg.protocol.virtual_sol_init
    init_v_quote_raw = 0
    seq_counter = 0
    for _ord, slot, sig, tx in tx_items:
        meta = tx.get("meta") or {}
        if meta.get("err") is not None:
            continue
        bt = int(tx.get("blockTime") or 0)
        fee = int(meta.get("fee") or 5000)
        logs = list(meta.get("logMessages") or [])
        evs = decode_program_logs(
            logs,
            slot=slot,
            tx_sig=sig,
            gas_lamports=fee,
            fallback_block_time=bt,
            seq_start=seq_counter,
        )
        seq_counter += len(evs) + 1
        for e in evs:
            if e.mint != mint:
                continue
            # Normalize non-SOL QuoteMint (`BuyV2`/`SellV2`) swaps into curve-equivalent SOL units for inspection
            if (
                e.kind in (EventKind.BUY, EventKind.SELL)
                and e.sol_amount <= 0.0
                and e.quote_amount_raw > 0
                and e.quote_mint not in SOL_QUOTE_MINT_STRS
            ):
                vq_diff = e.virtual_quote_reserves_raw - e.real_quote_reserves_raw
                if vq_diff > 0:
                    init_v_quote_raw = vq_diff
                denom_q = init_v_quote_raw if init_v_quote_raw > 0 else max(1, e.virtual_quote_reserves_raw)
                e.sol_amount = v_sol_init * (float(e.quote_amount_raw) / float(denom_q))
            # During historical curve replay, prevent post-graduation tail transfers from erasing inner metrics
            st.apply_event(e)
        # Also extract stealth SPL transfers via official RawTxEnvelope balance diff
        if not st.is_outer_pool:
            pre_b = _parse_json_token_balances(meta.get("preTokenBalances"))
            post_b = _parse_json_token_balances(meta.get("postTokenBalances"))
            if pre_b or post_b:
                env = RawTxEnvelope(
                    slot=slot,
                    signature=sig,
                    logs=logs,
                    fee_lamports=fee,
                    source="rpc_inspect",
                    recv_mono=time.monotonic(),
                    block_time=bt,
                    pre_token_balances=pre_b,
                    post_token_balances=post_b,
                )
                for sp_ev in extract_stealth_spl_transfers(env, evs, bt, seq_counter):
                    if sp_ev.mint == mint:
                        st.apply_event(sp_ev)

    replay_meta["init_v_quote_raw"] = init_v_quote_raw
    if creator_hint and (not st.dev_wallet or st.dev_wallet == "UNKNOWN_DEV"):
        st.dev_wallet = creator_hint
        st.dev_prior_launches = int(eng.reputation.dev_launch_counts.get(creator_hint, 0))
        st._check_syndicate_wallet(creator_hint)
        if eng.reputation.is_serial_rugger(creator_hint):
            st.seen_serial_rugger = True

    return st, replay_meta


async def inspect_token_ca(
    mint: str,
    eng: PumpAegisEngine,
    rpc: Optional[MultiRpcClient] = None,
) -> Dict[str, Any]:
    """Full inner-pool + cross-pool diagnostic scorecard for a single Pump.fun Contract Address (`mint`)."""
    t0 = time.monotonic()
    mint = (mint or "").strip()
    if not _validate_pubkey(mint):
        raise ValueError(f"无效的 Solana 合约地址 (CA): {mint!r}")

    cfg = eng.cfg
    mem_state = eng.active_pools.get(mint)
    state: Optional[TokenLiveState] = copy.copy(mem_state) if mem_state is not None else None
    data_source = "LIVE_STREAM_MEMORY" if state is not None else "OFFLINE_MEMORY_ONLY"
    replay_meta: Dict[str, Any] = {}

    curve_pda_decoded: Optional[Dict[str, Any]] = None
    curve_is_pump_owned = False
    mint_meta = None
    quote_mint_str = str(WSOL_MINT)
    quote_decimals = 9
    outer_amm_price = 0.0
    outer_quote_price_per_m = 0.0
    amm_base_vault_str = ""
    raw_amm_b_raw = 0
    raw_amm_q_raw = 0
    raw_amm_vq = 0
    largest_raw: List[Tuple[str, int]] = []

    if rpc is not None:
        curve_pda_str = str(bonding_curve_pda(mint))
        pool_pda_str = str(canonical_pump_pool_pda(mint))
        try:
            accs = await asyncio.wait_for(
                rpc.get_multiple_accounts([mint, curve_pda_str, pool_pda_str]),
                timeout=3.0,
            )
            mint_acc, curve_acc, pool_acc = accs[0], accs[1], accs[2]
            if curve_acc is not None and curve_acc.owner == str(PUMP_PROGRAM):
                curve_is_pump_owned = True
            mint_meta = decode_bonding_curve_meta(
                mint,
                mint_acc.owner if mint_acc else "",
                curve_acc.data if curve_acc else None,
            )
            if mint_meta.quote_mint and mint_meta.quote_mint not in SOL_QUOTE_MINT_STRS:
                quote_mint_str = mint_meta.quote_mint
                custom_pool_pda = str(canonical_pump_pool_pda(mint, pk(quote_mint_str)))
                q_accs = await asyncio.wait_for(
                    rpc.get_multiple_accounts([quote_mint_str, custom_pool_pda]),
                    timeout=2.5,
                )
                if q_accs[0] is not None and len(q_accs[0].data) > 44:
                    quote_decimals = int(q_accs[0].data[44])
                if q_accs[1] is not None:
                    pool_acc = q_accs[1]
                    pool_pda_str = custom_pool_pda
            if curve_acc is not None:
                curve_pda_decoded = decode_bonding_curve_pda_account(curve_acc.data)
            if pool_acc is not None and pool_acc.data[:8] == ACC_DISC_AMM_POOL:
                pinfo = decode_amm_pool_account(pk(pool_pda_str), pool_acc.data)
                amm_base_vault_str = str(pinfo.pool_base_token_account)
                vaults = await asyncio.wait_for(
                    rpc.get_multiple_accounts([amm_base_vault_str, str(pinfo.pool_quote_token_account)]),
                    timeout=2.5,
                )
                if vaults[0] is not None and vaults[1] is not None:
                    raw_amm_b_raw = int.from_bytes(vaults[0].data[64:72], "little")
                    raw_amm_q_raw = int.from_bytes(vaults[1].data[64:72], "little")
                    raw_amm_vq = int(pinfo.virtual_quote_reserves)
                    if quote_mint_str in SOL_QUOTE_MINT_STRS:
                        outer_amm_price = amm_price_sol_per_m(raw_amm_b_raw, raw_amm_q_raw, raw_amm_vq)
                    elif raw_amm_b_raw > 0:
                        eff_q_ui = float(raw_amm_q_raw + raw_amm_vq) / float(10 ** quote_decimals)
                        outer_quote_price_per_m = eff_q_ui / (float(raw_amm_b_raw) / 1_000_000_000_000.0)
        except Exception as exc:  # noqa: BLE001
            replay_meta["account_fetch_warning"] = str(exc)[:160]

        # Replay from RPC if pool wasn't in RAM (or RAM missed genesis and has very few swaps)
        if state is None or (not state.has_genesis_mint and state.valid_swap_count < 8):
            replayed, rmeta = await _replay_ca_from_rpc(
                mint,
                eng,
                rpc,
                creator_hint=(mint_meta.creator if mint_meta else ""),
            )
            replay_meta.update(rmeta)
            if state is None or replayed.valid_swap_count >= state.valid_swap_count:
                state = replayed
                data_source = "ONCHAIN_RPC_REPLAY" if rmeta.get("fetched_txs", 0) > 0 else "ONCHAIN_ACCOUNT_SNAPSHOT"

        # Convert custom-quote outer AMM price into curve-normalized SOL equivalent so outer/VWAP scales align!
        if outer_quote_price_per_m > 0.0 and outer_amm_price <= 0.0:
            init_vq_raw = int(replay_meta.get("init_v_quote_raw") or 0)
            if init_vq_raw > 0:
                init_vq_ui = float(init_vq_raw) / float(10 ** quote_decimals)
                if init_vq_ui > 0:
                    outer_amm_price = outer_quote_price_per_m * (cfg.protocol.virtual_sol_init / init_vq_ui)
            else:
                outer_amm_price = outer_quote_price_per_m

        try:
            largest_raw = await asyncio.wait_for(rpc.get_token_largest_accounts(mint), timeout=2.0)
        except Exception:  # noqa: BLE001
            largest_raw = []

    if state is None:
        ro_rep = _ReadOnlyReputationProxy(eng.reputation)
        state = TokenLiveState(mint, cfg, ro_rep)  # type: ignore[arg-type]

    # Overlay exact authoritative PDA reserves / creator / flags onto state copy for 100% precision
    if mint_meta is not None:
        if mint_meta.token_program and not state.token_program:
            state.token_program = mint_meta.token_program
        if mint_meta.is_cashback:
            state.is_cashback = True
        if mint_meta.is_mayhem:
            state.is_mayhem = True
        if mint_meta.complete:
            state.is_graduated = True
            state.is_outer_pool = True
            state.curve_pct = 100.0
            state.peak_curve_pct = 100.0
        if mint_meta.creator and (not state.dev_wallet or state.dev_wallet == "UNKNOWN_DEV"):
            state.dev_wallet = mint_meta.creator
            state.dev_prior_launches = int(eng.reputation.dev_launch_counts.get(mint_meta.creator, 0))
            state._check_syndicate_wallet(mint_meta.creator)
    if curve_pda_decoded is not None:
        if curve_pda_decoded["complete"]:
            state.is_graduated = True
            state.is_outer_pool = True
            state.curve_pct = 100.0
            state.peak_curve_pct = 100.0
        else:
            r_tok_ui = float(curve_pda_decoded["real_token_reserves_ui"])
            exact_cp = min(100.0, max(0.0, (1.0 - r_tok_ui / cfg.protocol.real_curve_tokens_init_ui) * 100.0))
            state.curve_pct = exact_cp
            state.peak_curve_pct = max(state.peak_curve_pct, exact_cp)
            v_tok_ui = float(curve_pda_decoded["virtual_token_reserves_ui"])
            v_sol = float(curve_pda_decoded["virtual_sol_reserves"])
            if v_tok_ui > 0 and v_sol > 0:
                state.last_price_sol_per_m = v_sol / (v_tok_ui / 1_000_000.0)
    if outer_amm_price > 0:
        state.outer_last_price_sol_per_m = outer_amm_price
        state.outer_peak_price_sol_per_m = max(state.outer_peak_price_sol_per_m, outer_amm_price)

    # Compute on-chain Top-10 non-curve holders & stealth white-wallet check
    tp = state.token_program or str(TOKEN_PROGRAM)
    curve_ata = str(associated_token_address(bonding_curve_pda(mint), mint, tp))
    excluded_pool_atas = {curve_ata}
    if amm_base_vault_str:
        excluded_pool_atas.add(amm_base_vault_str)
    try:
        q_pk = pk(quote_mint_str) if quote_mint_str not in SOL_QUOTE_MINT_STRS else WSOL_MINT
        pool_pda = canonical_pump_pool_pda(mint, q_pk)
        excluded_pool_atas.add(str(associated_token_address(pool_pda, mint, tp)))
    except Exception:  # noqa: BLE001
        pass

    buyer_ata_to_wallet: Dict[str, Tuple[str, float]] = {}
    for w_b, ui_b in state.wallet_cum_bought_tokens.items():
        if w_b and ui_b > 0:
            try:
                b_ata = str(associated_token_address(pk(w_b), pk(mint), pk(tp)))
                buyer_ata_to_wallet[b_ata] = (w_b, ui_b)
            except Exception:  # noqa: BLE001
                continue

    is_full_replay = bool(replay_meta.get("full_genesis_covered", data_source == "LIVE_STREAM_MEMORY"))
    total_supply_raw = 1_000_000_000 * 1_000_000
    top_holders: List[Dict[str, Any]] = []
    stealth_holders: List[Dict[str, Any]] = []
    for idx, (ata_addr, raw_amt) in enumerate(largest_raw):
        if ata_addr in excluded_pool_atas:
            continue
        if idx == 0 and raw_amt >= int(total_supply_raw * 0.18) and not any(a in excluded_pool_atas for a, _ in largest_raw):
            continue
        pct = round((raw_amt / total_supply_raw) * 100.0, 2)
        matched = buyer_ata_to_wallet.get(ata_addr)
        ui_amt = round(raw_amt / 1_000_000.0, 1)
        is_stealth = False
        tag = "OBSERVED_BUYER"
        wallet_owner = matched[0] if matched else ""
        # Only flag STEALTH_UNOBSERVED when ALL swaps were observed (avoid false stealth flags on sampled >64-tx curves or graduated outer pools!)
        if is_full_replay and not state.is_graduated and state.has_genesis_mint and state.valid_swap_count >= 5 and pct >= 1.5:
            bought_ui = matched[1] if matched else 0.0
            if ui_amt > max(bought_ui * 1.5, 15_000_000.0) and (ui_amt - bought_ui) >= 15_000_000.0:
                is_stealth = True
                tag = "STEALTH_UNOBSERVED"
        elif not matched:
            tag = "UNMATCHED_OR_OUTER_BUYER"
        rec_h = {
            "rank": len(top_holders) + 1,
            "token_account": ata_addr,
            "owner_wallet": wallet_owner,
            "tokens_ui": ui_amt,
            "supply_pct": pct,
            "tag": tag,
        }
        top_holders.append(rec_h)
        if is_stealth:
            stealth_holders.append(rec_h)
        if len(top_holders) >= 10:
            break

    top10_onchain_pct = round(sum(h["supply_pct"] for h in top_holders), 2)
    l2b_passed = (top10_onchain_pct <= 45.0) and (len(stealth_holders) == 0)
    l2b_detail = (
        f"Top10={top10_onchain_pct:.1f}% (<=45%), 隐身白号={len(stealth_holders)}"
        if l2b_passed
        else (
            f"检测到 {len(stealth_holders)} 个 >=1.5% 未买隐身暗仓 (最大 {stealth_holders[0]['supply_pct']:.1f}%)"
            if stealth_holders
            else f"前10大持仓过度集中 Top10={top10_onchain_pct:.1f}% > 45%"
        )
    )

    # Evaluate 8 Filtering Gates individually so user sees ALL 8 (not just short-circuited first failure!)
    g_cfg = cfg.gates
    is_sol_quote = quote_mint_str in SOL_QUOTE_MINT_STRS
    is_authentic_pump_curve = curve_is_pump_owned or mint.endswith(cfg.protocol.address_suffix)
    scope_ok = (
        is_authentic_pump_curve
        and is_sol_quote
        and (not state.is_cashback)
        and (not (cfg.protocol.reject_mayhem_coins and state.is_mayhem))
        and (state.fee_bps_total <= 250)
    )
    l1_ok = state.dev_prior_launches <= g_cfg.l1_max_prior_launches
    l1b_ok = not state.seen_burner_empire_bridge
    effective_zero_buy_dump = state.zero_buy_dump_seen if is_full_replay else False
    l2_ok = (state.spl_transfer_count == 0) and (not effective_zero_buy_dump)
    l3_ok = not state.seen_serial_rugger
    l4_ok = not state.s01_mid_bleed
    disp_val = state.buyer_dispersion
    l5_ok = (state.valid_swap_count < 5) or (disp_val >= cfg.s1.min_buyer_dispersion)

    mm_badge = (
        f"🌟 强庄做市桥接组在场 ({state.seen_mm_whitelist_syndicate.syndicate_id})"
        if state.seen_mm_whitelist_syndicate is not None
        else None
    )

    gates_checklist = [
        {
            "code": "G0_SCOPE",
            "name": "纯正 Pump.fun SOL 曲线守卫",
            "passed": scope_ok,
            "current": (
                f"curve={'Pump官方' if is_authentic_pump_curve else '非Pump'}, "
                f"quote={'SOL' if is_sol_quote else quote_mint_str[:6] + '…(非SOL池)'}, "
                f"suffix={'pump' if mint.endswith('pump') else 'custom'}, "
                f"fee={state.fee_bps_total or 125}bps, cashback={state.is_cashback}, mayhem={state.is_mayhem}"
            ),
            "threshold": "Pump官方曲线 & SOL计价池 & 非Cashback/Mayhem & fee<=250bps",
        },
        {
            "code": "L1_FACTORY_DEV",
            "name": "Gate L1 · 连发流水线 Dev 拦截",
            "passed": l1_ok,
            "current": f"历史发盘 {state.dev_prior_launches} 次 ({state.dev_wallet[:8] + '…' if state.dev_wallet else '未知'})",
            "threshold": f"<= {g_cfg.l1_max_prior_launches} 次",
        },
        {
            "code": "L1B_BURNER_BRIDGE",
            "name": "Gate L1b · Master 5 换壳烧录集团反查",
            "passed": l1b_ok,
            "current": (
                f"命中黑名单 {state.seen_burner_match.syndicate_id}"
                if state.seen_burner_empire_bridge and state.seen_burner_match
                else (mm_badge or "干净（未命中 1,505 换壳黑名单）")
            ),
            "threshold": "0 黑名单桥接号",
        },
        {
            "code": "L2_STEALTH_SPL",
            "name": "Gate L2 · 盘中 SPL 暗转分仓 & 零买白号砸盘",
            "passed": l2_ok,
            "current": (
                f"SPL暗转={state.spl_transfer_count} 次, 零买白号砸盘={effective_zero_buy_dump}"
                + ("" if is_full_replay else " (高频盘分层抽样免除跨笔漏买误判)")
            ),
            "threshold": "0 次暗转 & 无白号超卖",
        },
        {
            "code": "L2B_ONCHAIN_HOLDERS",
            "name": "Gate L2b · 链上真实 Top10 持仓照妖镜",
            "passed": l2b_passed,
            "current": l2b_detail,
            "threshold": "Top10 <= 45% 且无 >=1.5% 隐身白号",
        },
        {
            "code": "L3_RUGGER_CABAL",
            "name": "Gate L3 · Master 1 同块非标 Gas 惯犯团伙",
            "passed": l3_ok,
            "current": "命中 SERIAL_RUGGER 团伙" if state.seen_serial_rugger else "未发现同源非标 Gas 惯犯",
            "threshold": "Slot 0..5 无惯犯团伙抢筹",
        },
        {
            "code": "L4_MID_BLEED",
            "name": "Gate L4 · 双侧捆绑温水慢出死区 (5%-70%)",
            "passed": l4_ok,
            "current": f"S01初始={state.s01_supply_pct:.1f}%, 已卸载={state.s01_offload_ratio * 100:.1f}%, 残余={state.s01_unexited_pct:.1f}%",
            "threshold": "若捆绑>=12%，禁止停在 5%-70% 慢出区",
        },
        {
            "code": "L5_FAKE_WASH",
            "name": "Gate L5 · 真实散户买盘分散度 (防 BumpBot)",
            "passed": l5_ok,
            "current": f"分散度={disp_val:.3f} (独立有机买家 {len(state.organic_buyers_seen)} 人 / {state.organic_buy_tx_count} 笔)",
            "threshold": f">= {cfg.s1.min_buyer_dispersion:.2f} (S1) / >= {cfg.s2.min_buyer_dispersion:.2f} (S2)",
        },
    ]

    all_gates_passed = all(g["passed"] for g in gates_checklist)
    whale_info = state.wave_whale_metrics(min_whale_sol=1.0)
    now_ref = state.last_event_ts or int(time.time())
    elapsed = state.elapsed_sec(now_ref) if state.genesis_ts > 0 else 0
    sec_peak = state.sec_since_peak(now_ref)
    ref_price = (
        state.outer_last_price_sol_per_m
        if (state.is_graduated and state.outer_last_price_sol_per_m > 0)
        else state.last_price_sol_per_m
    )
    vwap_r = (ref_price / state.live_vwap_sol_per_m) if state.live_vwap_sol_per_m > 0 and ref_price > 0 else 1.0
    cp = state.curve_pct

    # Evaluate the 4 Actionable Structure Scorecards item-by-item
    alpha1_items = [
        {"label": "全部排雷门通过 (G0-L5)", "ok": all_gates_passed, "val": "PASS" if all_gates_passed else "BLOCKED", "req": "ALL PASS"},
        {"label": "主升段曲线区间", "ok": 34.0 <= cp <= 75.0, "val": f"{cp:.1f}%", "req": "34% - 75%"},
        {"label": "创世毒筹已洗净 (S01卸载率)", "ok": state.s01_offload_ratio >= 0.85 and state.s01_unexited_pct <= 6.0, "val": f"卸载 {state.s01_offload_ratio * 100:.0f}% / 残余 {state.s01_unexited_pct:.1f}%", "req": ">=85% 且残余<=6%"},
        {"label": "散户承接厚度 / 10s脉冲", "ok": len(state.organic_buyers_seen) >= 20 or state.u10s_buyers >= 6, "val": f"有机买家 {len(state.organic_buyers_seen)}人 / u10s={state.u10s_buyers}", "req": "买家>=20 或 u10s>=6"},
        {"label": "盘中大户 Cohort 未派发", "ok": whale_info["whale_offload_ratio"] < 0.20, "val": f"大户 {int(whale_info['whale_count'])}人 ({whale_info['whale_supply_pct']:.1f}%), 减仓 {whale_info['whale_offload_ratio'] * 100:.1f}%", "req": "减仓 < 20%"},
    ]
    alpha2_items = [
        {"label": "全部排雷门通过 (G0-L5)", "ok": all_gates_passed, "val": "PASS" if all_gates_passed else "BLOCKED", "req": "ALL PASS"},
        {"label": "90秒内快速起盘热度", "ok": 0 < elapsed <= 90, "val": f"{elapsed}s", "req": "<= 90s"},
        {"label": "均价上方缩量横盘 15-60s", "ok": (15 <= sec_peak <= 60) and vwap_r >= 1.02, "val": f"距前高 {sec_peak}s, VWAP比 {vwap_r:.2f}x", "req": "15-60s & >=1.02x VWAP"},
        {"label": "真实买家厚度 & 零内部砸盘", "ok": len(state.organic_buyers_seen) >= 20 and not state.s01_first_sell_fired, "val": f"买家 {len(state.organic_buyers_seen)}人, 首卖={state.s01_first_sell_fired}", "req": "买家>=20 & 首卖=False"},
    ]
    s2a_items = [
        {"label": "全部排雷门 + 分散度>=0.54", "ok": all_gates_passed and disp_val >= cfg.s2.min_buyer_dispersion, "val": f"disp={disp_val:.2f}", "req": ">= 0.54"},
        {"label": "黄金曲线带 & 近峰值突破", "ok": 34.0 <= cp <= 62.0 and cp >= state.peak_curve_pct * 0.98, "val": f"{cp:.1f}% (峰 {state.peak_curve_pct:.1f}%)", "req": "34%-62% & >=0.98x峰"},
        {"label": "10秒买盘脉冲强度", "ok": state.u10s_buyers >= 9 and state.net10s_sol >= 3.0 and state.buy_sell_ratio_10s >= 1.6, "val": f"u10s={state.u10s_buyers}, net={state.net10s_sol:+.2f}◎, B/S={state.buy_sell_ratio_10s:.2f}", "req": "u10s>=9, net>=3◎, B/S>=1.6"},
    ]
    grad_healthy_ok = (
        all_gates_passed
        and state.cabal_hold_pct <= cfg.exit.danger_max_cabal_hold_pct
        and state.live_purity_score >= cfg.exit.danger_min_purity_score
        and whale_info["whale_offload_ratio"] < 0.25
    )
    grad_items = [
        {"label": "毕业进度 / 外盘状态", "ok": cp >= 92.0 or state.is_graduated, "val": "已毕业外盘" if state.is_graduated else f"内盘 {cp:.1f}%", "req": ">= 92% 或已毕业"},
        {"label": "无暗仓/老鼠仓超标 (非 Danger)", "ok": grad_healthy_ok, "val": f"纯度={state.live_purity_score:.1f}, 团伙={state.cabal_hold_pct:.1f}%", "req": "纯度>=50 & 团伙<=15%"},
        {"label": "早期筹码充分换手", "ok": state.early_float_turnover >= 0.60, "val": f"{state.early_float_turnover * 100:.1f}%", "req": ">= 60%"},
        {"label": "主力大户 Cohort 锁仓顺移外盘", "ok": whale_info["whale_offload_ratio"] < 0.25, "val": f"大户减仓 {whale_info['whale_offload_ratio'] * 100:.1f}%", "req": "< 25% (顺移 40% 外盘仓)"},
    ]

    scorecards = [
        {
            "id": "ALPHA_1_WASHOUT_COHORT",
            "title": "Alpha-1 · 创世洗净换手 + 跟新大户 Cohort (47k 实证 #1, +9.8% EV)",
            "matched": all(x["ok"] for x in alpha1_items),
            "score": f"{sum(1 for x in alpha1_items if x['ok'])}/{len(alpha1_items)}",
            "items": alpha1_items,
        },
        {
            "id": "ALPHA_2_FAST_CONSOLIDATION",
            "title": "Alpha-2 · <=90s 快盘均价上方横盘 15-60s (47k 实证 #2, 50% OOS胜率)",
            "matched": all(x["ok"] for x in alpha2_items),
            "score": f"{sum(1 for x in alpha2_items if x['ok'])}/{len(alpha2_items)}",
            "items": alpha2_items,
        },
        {
            "id": "S2_VELOCITY_SURGE",
            "title": "S2-A · 主升段多买家动量脉冲突破",
            "matched": all(x["ok"] for x in s2a_items),
            "score": f"{sum(1 for x in s2a_items if x['ok'])}/{len(s2a_items)}",
            "items": s2a_items,
        },
        {
            "id": "CROSS_POOL_OUTER_CARRY",
            "title": "94% → 外盘 PumpSwap 顺移资格评估 (60% 保本 + 40% 跨池跟大户)",
            "matched": all(x["ok"] for x in grad_items),
            "score": f"{sum(1 for x in grad_items if x['ok'])}/{len(grad_items)}",
            "items": grad_items,
        },
    ]

    matched_ids = [s["id"] for s in scorecards if s["matched"]]
    failed_gates = [g["code"] for g in gates_checklist if not g["passed"]]
    if not all_gates_passed:
        verdict_status = "BLOCKED_LETHAL_GATE"
        headline = f"❌ 致死排雷门拦截 ({', '.join(failed_gates)}) — 严禁入场"
    elif matched_ids:
        verdict_status = "ACTIONABLE_ALPHA"
        headline = f"✅ 排雷全过 · 命中正期望结构 ({', '.join(matched_ids)})"
    else:
        verdict_status = "CLEAN_WATCH"
        headline = "🟡 筹码底子干净（8 道排雷门全过），当前未处于最佳买点区间，可观察等待结构触发"

    anchor_preview = state.snapshot_anchor_cohort(min_whale_sol=1.0, max_wallets=8)
    latency_ms = round((time.monotonic() - t0) * 1000.0, 1)

    return {
        "mint": mint,
        "inspected_ts": int(time.time()),
        "latency_ms": latency_ms,
        "data_source": data_source,
        "replay_meta": replay_meta,
        "verdict": {
            "status": verdict_status,
            "headline": headline,
            "all_gates_passed": all_gates_passed,
            "failed_gates": failed_gates,
            "matched_structures": matched_ids,
            "mm_syndicate_badge": mm_badge,
        },
        "overview": {
            "token_symbol": state.token_symbol or "",
            "token_name": state.token_name or "",
            "dev_wallet": state.dev_wallet,
            "token_program": tp,
            "phase": "GRADUATED_PUMPSWAP_AMM" if state.is_graduated else "INNER_BONDING_CURVE",
            "is_graduated": state.is_graduated,
            "has_genesis_mint": state.has_genesis_mint,
            "curve_pct": round(cp, 2),
            "peak_curve_pct": round(state.peak_curve_pct, 2),
            "inner_price_sol_per_m": round(state.last_price_sol_per_m, 6),
            "outer_price_sol_per_m": round(state.outer_last_price_sol_per_m, 6),
            "outer_quote_price_per_m": round(outer_quote_price_per_m, 6),
            "quote_mint": "SOL" if is_sol_quote else quote_mint_str,
            "is_sol_quote": is_sol_quote,
            "live_vwap_sol_per_m": round(state.live_vwap_sol_per_m, 6),
            "vwap_ratio": round(vwap_r, 3),
            "elapsed_sec": elapsed,
            "sec_since_peak": sec_peak,
            "valid_swap_count": state.valid_swap_count,
            "fee_bps_total": state.fee_bps_total or 125,
            "is_cashback": state.is_cashback,
            "is_mayhem": state.is_mayhem,
        },
        "metrics": {
            "s01_wallets": len(state.s01_holdings),
            "s01_supply_pct": round(state.s01_supply_pct, 2),
            "s01_offload_ratio_pct": round(state.s01_offload_ratio * 100.0, 1),
            "s01_unexited_pct": round(state.s01_unexited_pct, 2),
            "s01_first_sell_fired": state.s01_first_sell_fired,
            "whale_count": int(whale_info["whale_count"]),
            "whale_supply_pct": whale_info["whale_supply_pct"],
            "whale_offload_ratio_pct": round(whale_info["whale_offload_ratio"] * 100.0, 1),
            "anchor_cohort_wallets": len(anchor_preview),
            "top10_onchain_pct": top10_onchain_pct,
            "top5_observed_pct": whale_info["top5_observed_hold_pct"],
            "organic_buyers": len(state.organic_buyers_seen),
            "buyer_dispersion": round(disp_val, 3),
            "live_purity_score": round(state.live_purity_score, 1),
            "early_float_turnover_pct": round(state.early_float_turnover * 100.0, 1),
            "cabal_hold_pct": round(state.cabal_hold_pct, 2),
            "u10s_buyers": state.u10s_buyers,
            "net10s_sol": round(state.net10s_sol, 3),
            "buy10s_sol": round(state.buy10s_sol, 3),
            "sell10s_sol": round(state.sell10s_sol, 3),
            "buy_sell_ratio_10s": round(state.buy_sell_ratio_10s, 2),
            "consec_inflow_slots": state.consec_inflow_slots,
        },
        "gates_checklist": gates_checklist,
        "scorecards": scorecards,
        "top_holders": top_holders,
    }
