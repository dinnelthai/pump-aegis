# Pump-Aegis Phase-1 非 gRPC 稳健基线优化规范（SPEC）

## 背景与目标

基于主网 19.3 小时实盘影子运行日志（`runtime_data/`，111.5 万有效事件 / 3,017 评估代币 / 85 条错失信号 / 14 笔成交）的复盘分析，本次迭代围绕 **“风险可控、收益增加、避免小样本过拟合、低成本非 gRPC 稳定运行”** 四个原则进行机制级修复，不新增拍脑袋的硬阀门。

---

## 任务清单

### Task 1：恢复策略单一真相源，移除与主策略冲突的外挂阀门

**问题根因**：`config/live.example.toml` 叠加的执行层补丁阀门与经过 47,107 币验证的主策略（`config/strategy_v2_1.toml` + 原生 `ExitStateMachine.evaluate_tick`）存在冲突：
- `cohort_exit_enabled = true` 混入了 1 SOL 普通波段散户，导致 14 笔成交中有 13 笔被误触发 `EXIT_ALL_EMERGENCY`，0 笔走到 94% 毕业分流；
- `live_s1_s2_curve_max_pct = 62.0` 截断了 `S2` 在 `62%–78%` 的高胜率主升段；
- `max_negative_buy_slippage_pct = 0.012` 在正常曲线波动下误撤单；
- `max_entry_chase_pct = 0.075` 造成明显的逆向选择。

**改造要求**：
1. 修改 `config/live.example.toml`：
   - `[execution]` 下：
     - `cohort_exit_enabled = false`（回归 47,107 币验证过的原生四级退出 `evaluate_tick`）
     - `live_s1_s2_curve_min_pct = 34.0`（保持）
     - `live_s1_s2_curve_max_pct = 78.0`（保留 `>= 80%` 毕业前砸盘禁区，释放 `62%–78%` 主升段）
     - `max_entry_chase_pct = 0.10`（与 `strategy_v2_1.toml` 一致）
     - `max_negative_buy_slippage_pct = 0.0`（关闭 1.2% 噪音撤单）
     - 保持 `pre_buy_holder_check = true`、`reject_cashback_coins = true`、`reject_mayhem_coins = true`、`max_allowed_fee_bps = 250` 不变。
   - `[stream]` 下：
     - `stall_gap_sec = 4.0`（降低单 WS 偶发公网抖动误报）。
   - `[[stream_sources]]` 下：
     - `zan-ws` 默认 `enabled = true`；
     - `helius-ws` 默认 `enabled = false`（避免免费额度 429 重连风暴）。
2. 检查 `scripts/bootstrap_vps_config.py`，确保不会覆盖回旧的冲突默认值。

---

### Task 2：断流恢复升级为基于 `is_ledger_closed()` 的精准隔离

**问题根因**：单 WS 节点偶发断流触发 `PumpAegisEngine.mark_data_gap()` 时，当前实现会无差别将内存全部 500–700 个活跃池永久标废（`data_gap = True`），导致大量未受影响的池子错失进场机会。

**改造要求**：
1. 修改 `src/pump_aegis/engine.py` 中的 `mark_data_gap(self, tol_pct: float = 0.5) -> int`：
   - 仅对 **未闭合账本**（`not st.is_ledger_closed(tol_pct)`）的活跃池标记 `st.data_gap = True`；
   - 对于账本依然闭合（说明断流窗口内未漏掉该池关键成交）的活跃池，保持 `data_gap` 为原状态，不误杀；
   - 返回实际被标记为 `data_gap = True` 的池子数量（同时可记录 `total_active` 供日志观察）。
2. 同步核查 `src/pump_aegis/live_runner.py` 中 `_on_gap()` 的日志与 `risk_events` 记录，保持清晰可观测。
3. 新增单元测试：
   - 验证断流时账本闭合的池子不被标废、可继续产生有效信号；
   - 验证账本存在缺口（未闭合）的池子会被标记 `data_gap = True` 且在 `block_entries_after_gap=True` 时被正确拦截。

---

### Task 3：多 Key 主备轮换池（Active-Standby Rotation，支持 ZAN 多免费 Key）

**问题根因**：
- 若将同一厂商（如 ZAN）的多个免费 Key 同时放入 `MultiSourceStream` 并行竞速，所有连接会重复接收全网流量，总 Credit 消耗成倍放大；
- 单个免费 Key 触发 `HTTP 429` / `401` / `usage cap` 后，当前 `BaseSource.run()` 会无限以 5s 退避疯狂重连，产生数千条无效 WARNING 日志。

**改造要求**：
1. 在 `src/pump_aegis/live_config.py` 与 `.env.example` 中支持多 Key 展开：
   - `.env.example` 新增 `ZAN_API_KEYS=`（逗号分隔多个 API Key，向后兼容现有 `ZAN_API_KEY`）。
   - `StreamSourceCfg` 支持可选字段：
     - `urls: List[str]`（或 `api_keys_env: str` / `url_template: str`，当配置多个 Key 时按序生成候选 URL 列表，单 Key 保持 100% 向后兼容）；
     - `rate_limit_cooldown_sec: float = 3600.0`（触发 429/额度耗尽后的单 Key 冷却时长）；
     - `max_messages_per_key: int = 0`（可选，>0 时单 Key 达到消息阈值主动平滑轮换至下一个 Key，默认 0 不启用）。
   - `RpcEndpointCfg` / `load_live_config` 同样支持从 `ZAN_API_KEYS` 展开多个 HTTP RPC 端点交由现有 `MultiRpcClient` 自动健康排序与故障切换。
2. 在 `src/pump_aegis/ingest/live_sources.py` 中实现 **`RotatingWsLogsSource`**（或在 `WsLogsSource` 内原生支持多 URL 轮换）：
   - **严格主备模式（Active-Standby）**：同一时刻只维持 **1 条**活跃 WebSocket 连接，严禁并行消费同一批 Key；
   - 当连接抛出 `HTTP 429`、`HTTP 401`、`HTTP 403`、`usage cap`、`rate limit`、`quota` 等限流/额度异常时：
     - 将当前 URL 标记冷却（`cooldown_until = now + rate_limit_cooldown_sec`）；
     - 立即无缝切换至池中下一个未冷却的 URL；
   - 当达到 `max_messages_per_key`（若 >0）时，主动关闭当前连接并轮换至下一个可用 URL；
   - 若池中**所有** URL 均处于冷却状态，则 sleep 至最早解冻时间（或最大 60s 心跳检查），避免高频重连刷屏；
   - 在 `SourceStats` / `snapshot()` 中暴露当前活跃 Key 索引（脱敏，绝不打印明文 Key）、可用 Key 数、已冷却 Key 数与累计轮换次数。
3. 在 `config/live.example.toml` 中补充 `ZAN_API_KEYS` 轮换配置示例与清晰注释。
4. 新增单元测试（全部使用本地 mock，不访问外网）：
   - 验证同时仅建立 1 条连接；
   - 验证遇到 `429` / `usage cap` 时立刻切换至下一个 Key 且原 Key 进入冷却；
   - 验证所有 Key 冷却时不会触发高频重连；
   - 验证 `max_messages_per_key` 触发主动平滑轮换；
   - 验证日志与 `snapshot()` 中 API Key 已正确脱敏。

---

### Task 4：补齐平仓审计字段（支撑后续 50–100 笔样本归因）

**改造要求**：
1. 修改 `src/pump_aegis/execution/shadow_paper_trader.py` 与 `src/pump_aegis/execution/live_trader.py`：
   - 在 `POSITION_CLOSED` 决策审计日志中补齐：`exit_note`（精确触发子原因）、`entry_curve_pct`（进场曲线进度）、`exit_curve_pct`（离场曲线进度，若有）、`entry_purity`（进场纯净度）、`slot_lag`（信号到成交的 slot 差）。
2. 确保现有序列化与 `PositionRecord.from_dict()` 100% 向后兼容旧账本文件。

---

## 验收与约束

1. **测试验收**：运行全量 `pytest` 必须 100% 通过（若有既有单测显式断言 `live.example.toml` 旧默认值，同步更新对应断言）。
2. **CLI 验收**：运行 `python -m pump_aegis.cli check` 验证配置加载与脱敏无报错。
3. **安全约束**：严禁修改或提交 `.env`、`config/live.toml`、`secrets/`、`runtime_data/` 中的任何私钥或运行数据。
4. **代码风格**：保持项目既有简洁风格，不引入新的第三方依赖，不破坏 C99 `_accel.c` 接口兼容性。
