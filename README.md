# Pump-Aegis (`v2.2` Live Engine & Signal Terminal)

面向 Solana **Pure Pump.fun 内盘（Bonding Curve 联合曲线阶段）** 的毫秒级实盘自营风控机器人（`Auto-Bot`）与实时看盘共振信号终端（`Signal Terminal`）。

完整落地《Solana Pure Pump.fun 内盘量化实战系统工程设计文档（`v2.2` 跨 60 天三批次累计 `47,107` 币实证校准版）》全部六层架构与四条上线验收红线：
- **纯内盘四重准入守卫（`PurePumpScopeGuard`）**：合约 `6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P` + `...pump` 后缀 + 10 亿标准铸币量校验 + `[0.020, 0.550] SOL/M` 内盘开盘价校验 + 粉尘插针过滤（`<0.001 SOL` 或 `<100` 枚不更新最新价与 VWAP） + 默认拦截非标 `cashback` 与 `mayhem` 曲线。
- **Day-0 冷启动联合情报库 + SQLite 跨重启持久化（`ReputationStore`）**：开箱预加载双批次合并版 `burner_syndicate_watchlist.json`（`1,505` 个换壳集团与私有桥接号 `O(1)` 字典，含 `1,248` 个黑名单地址与 `583` 个核心桥接号）、`master_1_wallet_cabal_tags.parquet`（`1,672` 个同块非标 Gas 团伙钱包）与历史流水线 Dev 计数表；运行期新增 `dev_launch_counts`、`LIVE_SYN_*` 换壳集团与 `SERIAL_RUGGER` 每次刷新及停机自动落盘 SQLite `reputation_snapshots`，重启自动合并恢复。
- **六道前置致死过滤门（`L1 / L1b / L2 / L3 / L4 / L5`）**：拦截连发工厂 Dev、一次性换壳烧录帝国桥接号（含盘中 `Dev -> Slot0 捆绑号 -> SPL 白号` 二跳暗转反查）、SPL 暗仓分仓与零买白号砸盘、同块非标 Gas 惯犯团伙、`5%–70%` 半途慢出捆绑盘与低分散度 BumpBot 假量盘；对 `SYN_0001 / SYN_0005` 等高毕业率做市白名单打标 `🌟 强庄做市桥接组在场` 且严禁 Slot 0 盲狙。
- **三大特殊进场结构（`S1 / S2 + S2-B / 收紧版 S3`）与双模路由**：`Auto-Bot` 默认挂载 `S1 + S2`（补入 60 天 OOS 第 1 名 `S2_B_VWAP_CONSOLIDATION` 均价上方 `15–60s` 强势横盘二次点火，并按跨周期夏普倾斜仓位 `S1=0.8, S2=1.2`），`Signal Terminal` 面向真人下线原版 `76%–90%` 裸追高，主推 `S2 + S1_B（全栈换血）` 共振卡片与 `92%–96%` 毕业分流观察预警卡（`GRAD_WATCH`）。
- **四级自适应退出引擎（`ExitStateMachine`）**：优先级 1 内部人首卖/白号零买砸盘 `0ms` 抢跑清仓 → 优先级 2 `94%` 曲线毕业分流（危险池 `100%` 抢跑 / 高纯度健康池内盘卖 `60%` 留 `40%` 外盘底仓，外盘取消 `1.5x` 硬封顶，改为 `>=1.50x` 激活无上限移动止盈、峰值回撤 `22%` 平仓以完整捕获 `20x+` 右尾主升浪） → 优先级 3 固定止盈与移动保盈锁 → 优先级 4 `-15%/-14%` 硬止损与 `65s/75s/120s` 不涨时间止损 + `2 Slots` 未上链阶梯提费放宽滑点重试。
- **盘后图谱自进化（`SyndicateGraphUpdater`）**：完结或静默满 `15 分钟` 自动归档释放内存，每 `10 分钟` 增量更新 `Master 5` 专职桥接图谱，每 `30 分钟` 增量更新 `Master 1` 同区块非标 Gas 聚类，并实时同步 SQLite。

---

## 目录结构

```text
pump-aegis/
├── config/
│   ├── strategy_v2_1.toml              # 锁死 v2.1 全部风控与进出场参数（支持 mtime 零停机热重载）
│   └── mev_and_router_denylist.json    # 靓号夹子前缀、迁移权限地址与终端默认 Gas 剥离表
├── seed_data/                          # Day-0 冷启动情报种子库
│   ├── burner_syndicate_watchlist.json
│   ├── master_1_wallet_cabal_tags.parquet
│   ├── dev_launch_history.json
│   └── auto_bot_rules.json
├── src/pump_aegis/
│   ├── config.py                       # 强类型配置与热重载管理器
│   ├── models.py                       # 链上事件、信号卡片与持仓生命周期数据模型
│   ├── ingest/                         # Anchor TradeEvent/PDA 解码器、四重守卫与 >1500ms 断流熔断器
│   ├── state/                          # TokenLiveState O(1) 状态机与 ReputationStore 内存索引
│   ├── strategy/                       # L1-L5 致死门、S1/S2/S3 触发器与 4 级退出状态机
│   ├── execution/                      # Pump.fun buy/sell 指令编码、Jito/SWQoS 发送器与影子记账器
│   ├── signal_push/                    # WebSocket 实时广播中心与 Telegram 卡片推送
│   ├── graph_worker/                   # Master 5 与 Master 1 增量 Louvain 图谱自进化
│   ├── engine.py                       # L1 -> L6 单遍流式调度核心
│   ├── server.py                       # FastAPI + WebSocket 实时信号服务
│   └── cli.py                          # 命令行入口
├── web/index.html                      # 实时信号与六道排雷漏斗工作台前端
└── tests/                              # 四大上线验收红线与 3,992 盲测回放回归测试套件
```

---

## 快速启动

### 1. 安装环境与运行验收测试套件

```bash
uv venv .venv --python 3.12
uv pip install --python .venv/bin/python -e ".[dev]"
.venv/bin/pytest
```

### 2. 离线因果回放（Phase 1 对账）

```bash
.venv/bin/python -m pump_aegis.cli replay --parquet tests/fixtures/oos_sample_slice.parquet
```

### 3. 启动实时看盘信号终端与影子跑盘（Phase 2）

```bash
.venv/bin/python -m pump_aegis.cli serve --host 127.0.0.1 --port 8787 --preload-fixture
```

浏览器打开 `http://127.0.0.1:8787` 即可查看实时共振信号流、六道排雷门拦截漏斗与影子持仓结算账本；传入 `--ws-url wss://mainnet.helius-rpc.com/?api-key=...` 即可直接订阅 Solana 主网 Pump.fun 实时成交流。


## 自营 Bot：自动扫盘 + 真实下单（`pump-aegis run`）

完整链路：多源实时流（任意 RPC 组合竞速 + 签名去重）→ CreateEvent/TradeEvent 全量解码 → 6 道致命门 + S1/S2/S3
→ 资金风控 → `buy_exact_quote_in_v3`（链上强制最高价 = 信号价 × (1+滑点)）→ 确认 + 解析真实成交
→ 四级退出状态机（失败自动升级优先费/滑点重试）→ 94% 健康分流 → PumpSwap `sell_v2` 外盘 moonbag → SQLite 落账。

### 运行模式

| 模式 | 资金 | 用途 |
| --- | --- | --- |
| `shadow` | 0 | 实时数据 + 纸面成交（Phase 2，24–48h 对账信号分布） |
| `dryrun` | 0 | 真实签名交易仅 `simulateTransaction`（校验账户列表/余额，不花钱） |
| `canary` | 小额 | 单笔上限 `risk.canary_max_order_sol`（Phase 3） |
| `live` | 正式 | 按 `risk.order_sol` × 结构倍数下单 |

### 配置

```bash
cp config/live.example.toml config/live.toml   # gitignored
cp .env.example .env                            # 填 HELIUS_API_KEY / YELLOWSTONE_GRPC_URL ... 任意子集
mkdir -p secrets && solana-keygen new -o secrets/bot-keypair.json && chmod 600 secrets/bot-keypair.json
```

* `[[rpc_endpoints]]`：读写 HTTP RPC，按健康度/延迟自动排序与故障切换。
* `[[stream_sources]]`：`ws_logs`（任意 RPC 的 logsSubscribe）/ `helius_tx`（含手续费）/ `yellowstone`（gRPC，最低延迟），全部并行竞速。
* `[[senders]]`：Jito 各区域 / Helius Sender / 任意 RPC；同一笔签名交易广播到全部通道，不会重复成交。
* `[risk]`：单笔仓位、结构倍数、最大并发、总敞口、日亏损熔断、连亏冷却、钱包保留余额、每小时开仓上限、Kill Switch。
* `${VAR}` 为空的端点自动跳过；密钥只放 `.env` / `secrets/`，永不入库。

### 命令

```bash
pump-aegis check                          # 校验配置、加载钱包公钥、探测各 RPC 延迟与余额
pump-aegis run --mode shadow --serve      # Phase 2 影子盘 + 看盘终端 http://127.0.0.1:8787
pump-aegis run --mode dryrun              # 真实交易仅模拟
pump-aegis run --mode canary --yes        # 真金白银（必须 --yes）
pump-aegis kill-switch on|off|status      # 全局禁止开新仓（已有仓位继续按规则退出）
pump-aegis positions                      # 持仓 / 最近平仓 / 今日盈亏（SQLite）
pump-aegis flatten --mode live            # 紧急市价清仓
```

REST：`GET /api/live`（交易摘要、最近订单、流健康、风控事件）、`POST /api/kill-switch?on=true`、`POST /api/flatten`。

### 实盘安全机制

* 只自动进入**实时观测到 CreateEvent** 的池子（完整创世账本），流中断期间活跃的池子全部排除。
* 仅交易 SOL 计价、非 cashback 的曲线（v3 指令不支持 cashback 币）。
* PnL 以钱包真实 lamports 变化计算（含手续费、小费、ATA 租金；全仓卖出同时关闭 ATA 回收租金）。
* 重启自动从 SQLite 恢复未平仓位并链上对账代币余额；池子休眠/毕业后由维护循环继续强制退出，不会"纸面结算"。
* Pump.fun 账户布局来自官方 IDL（`config/idl/`），测试逐项校验账户顺序、可写/签名标志与判别符。
