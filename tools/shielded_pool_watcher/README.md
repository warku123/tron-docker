# Shielded Pool Watcher（匿名池净流出监控）

独立监控 ShieldedUSDT 匿名池的 USDT 净流入/净流出，按 **1 小时整点** 和 **每日 00:00（24 小时自然日）** 两个周期结算，超过阈值时发送 Slack Webhook 告警。

本工具位于 `tools/shielded_pool_watcher/`，与 `tools/pq_address_watcher/` 完全独立：独立目录、独立 `config.json`、独立 `Dockerfile`、独立 `docker-compose.yml`、独立容器、独立数据卷和日志卷。**不会修改或重启现有 PQ 容器。**

## 1. 统计口径

- **监控资产**：主网 USDT（`TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t`），精度 6 位，内部全部用整数（微 USDT）计算，不使用浮点数。
- **资金变动来源**：USDT 合约发出的 `Transfer` 事件日志（`topics[0] == keccak("Transfer(address,address,uint256)")`）。
  - `to == 池子地址` 且 `from != 池子地址`：记为存入（IN）。
  - `from == 池子地址` 且 `to != 池子地址`：记为取出（OUT）。
  - 池子转给池子自身：净变化为 0，忽略。
  - 与池子无关的转账、其他代币合约、Approval 事件：忽略。
  - 交易执行失败（区块 `ret.contractRet` 或回执 `receipt.result` 非 `SUCCESS`）：忽略。
  - 匿名池内部的 `mint` 后内部转账等不改变池子 USDT 余额的操作自然被上述规则过滤（`transfer` 只在池子内部流转，不触发池子地址的 USDT 转出）。
- **净流出公式**：`净流出 = 取出总额 − 存入总额`。存入 100 万、取出 120 万，净流出了 20 万，不算净流出超阈值；同一小时内存入又取出的钱会相互抵消。
- **阈值判断（严格大于 `>`）**：
  - `净流出 > critical_usdt` → 🔴 紧急（只发紧急，不再发提醒）。
  - `warning_usdt < 净流出 <= critical_usdt` → 🟡 提醒。
  - 恰好等于 30 万不报警；恰好等于 50 万发提醒（按默认阈值 30/50 万）。
- **笔数口径**：存入/取出笔数按该方向发生资金变动的**去重交易哈希（tx_id）数**统计；金额则累加所有匹配的 `Transfer` 日志。

## 2. 两个监控周期

默认时区为 `Asia/Shanghai`（北京时间，UTC+8），窗口一律左闭右开 `[开始时间, 结束时间)`：

| 周期 | 执行时间 | 统计范围 | 说明 |
|---|---|---|---|
| 1h | 每小时整点（例如 11:00） | 上一个完整小时 `[10:00, 11:00)` | 每个小时桶互不重叠，不需要冷却去重 |
| 24h | 每天本地时间 `00:00` | 上一个完整自然日 `[昨天 00:00, 今天 00:00)` | 北京时间 00:00 即 UTC 前一天 16:00 |

两个周期独立判断：

- 即使白天已经产生过 1h 报警，只要全天累计净流出仍超阈值，24h 依然报警。
- 每天 `00:00` 同时结算 `23:00~00:00` 的 1h 窗口和当天的 24h 窗口。**如果两者都达到阈值，合并成一条 Slack 消息**（标题取较高等级，正文展示两个周期各自的明细）。如果只有一个达到阈值，只发对应的那一条。
- 窗口只有确认已扫描到窗口结束时间之后的区块才结算（不是一到墙上整点就立刻发），默认扫描**已固化区块**，因此实际消息通常在整点后几十秒到几分钟内发出，晚到消息会标明实际统计时间。
- **首次上线跳过不完整周期**：例如 14:30 首次启动（无历史状态文件），则从 15:00 开始统计第一个完整小时（16:00 第一次结算 1h）；从次日 `00:00` 开始统计第一个完整自然日（再次日 `00:00` 第一次结算 24h）。此后正常重启/停机恢复均从持久化游标断点续扫，不跳过任何完整周期。
- **停机补算**：停机数小时后恢复，会从断点按顺序补扫、补算所有遗漏窗口；超阈值窗口照常补发告警，并在消息底部标注“本条为延迟补算告警”。不做合并吞掉中间超阈值小时。

### 历史回测参考

按北京时间、当前默认阈值 `>30 万 / >50 万` 对近一年历史 mint/burn 数据回测：

- 1h：全年触发 **19 次**（提醒 12 次、紧急 7 次），月均约 1.6 次，无相邻小时连续触发。
- 24h（每日 0 点看自然日净额）：全年 **0 次**触发（365 天自然日最大净流出约 12.54 万 USDT）。
  - 24h 档位仍保留作为“跨多小时分批流出”的补充视角；如希望 24h 更容易触发，可单独调低 `monitor.daily.warning_usdt` / `critical_usdt`（例如 5 万 / 10 万），不需要改代码。
  - 历史数据只能证明资金进出，不能据此认定哪些是大户正常调度、哪些一定是误报。

## 3. 链上数据与准确性保证

- **节点接口**：全部走 FullNode 标准 HTTP 端口（默认 `8090`），不依赖 `walletsolidity` 前缀，也不依赖 `triggerconstantcontract`（现有节点不支持 constant 调用）：
  - 固化高度与哈希：`POST /wallet/getnodeinfo` 的 `solidityBlock`（格式 `Num:<n>,ID:<hash>`）。
  - 区块：`POST /wallet/getblockbynum`（带 `detail: true`）。
  - 区块回执：`POST /wallet/gettransactioninfobyblocknum`。
- **固化后处理**：默认 `node.solidified_only = true`，只处理高度 `<= solidifiedNum` 且 `blockID` 与 `getnodeinfo` 返回值一致的区块，正常 DPoS 下不会分叉回滚。
- **减少节点压力并加速追块**：
  - 轮询固化高度默认每 15 秒一次（`poll_interval_seconds`）。
  - 早于本服务 `TrackingFromMS` 的启动跳过区间区块、以及不含任何智能合约调用的区块，不请求交易回执。
  - 已固化区块不会被回滚，且区块间通过 `parentHash` 连续串联到已验证的固化头，因此固化模式下不做冗余的“每块二次拉区块复核”；非固化模式（`solidified_only=false`）才额外二次拉区块确认 `blockID` 未变。
  - 追块时按 `batch_size`（默认 50 块）一批处理：批次内使用有界并发（`concurrency`，默认 4，可设 1~32）并行拉取区块和回执以降低跨地域网络往返延迟，**但游标推进、流水入账和窗口结算严格按区块高度从小到大串行执行**。一旦某区块回执缺失或失败，只提交它之前连续成功的区块，之后的区块不会入账。每批只做一次原子落盘；追平后按轮询间隔休眠。
  - 批次软时间窗为 20 秒：到时间后 worker 不再领取新块、在途请求正常完成，随后提交连续成功前缀并落盘心跳，避免大 `batch_size` 在慢节点上长时间不更新状态。`http.Transport` 保持最多 16 个空闲长连接并把单节点最大连接数限制在 32，兼顾连接复用和不压垮节点。实测跨洋访问该 FullNode 时并发 4 的吞吐最高且无误超时，并发过高反而会在节点侧排队超时，不建议调大。
  - 节点 incident 判定看游标是否持续前进：单批末尾个别块超时而前面块已推进游标的算存活；只有连续 60 秒游标零推进（或节点/回执持续失败超时）才打开本地 incident，游标恢复推进后自动清除并记录本地恢复日志。
- **回执完整性（重要）**：某区块需要回执时，若回执请求失败、返回 `{}` 或缺少块内任何一笔交易的回执：
  - **游标绝不越过该区块**，窗口也绝不会提前结算。
  - 回执重试状态写入 `state.json` 的 `receipt_retry`，带退避重试（5s 起步，封顶 60s）。
  - 补齐该区块回执后，重新拉取区块确认 `blockID` 未变化，再入账并推进游标。
  - 健康检查会暴露 `receipt_backlog` 和 `oldest_receipt_age_s`；持续卡住超过 900 秒时 `ok=false`。
- **原子持久化与重启恢复**：`state.json` 保存游标、未清理的 USDT 流水、各小时/自然日结算水位线、已结算窗口摘要、回执重试状态、告警计数器和待发送队列 `outbox`，通过“临时文件写入 + fsync + rename”一次提交。崩溃或重启不会出现“窗口标记已结算但钱没记上”的情况。
- **幂等与防重复**：
  - 每条流水用 `txID:logIndex` 去重。
  - 每条告警用窗口唯一键（如 `pool-alert:1h:<startUnix>`，合并消息用组合键）去重。
  - 已结算窗口水位线持久化，同一窗口只结算一次。
- **配置变更边界（配置指纹）**：
  - 修改 `warning_usdt`、`critical_usdt`、`enabled`、`poll_interval_seconds`、节点地址或 Webhook：**直接重启容器生效**，不影响已积累状态（新阈值作用于之后结算的窗口）。
  - 修改 `pool.address`、`pool.usdt_contract` 或 `monitor.timezone`：属于口径变更，启动时会**拒绝启动并报错**，要求换一个新的 `state_dir`（或清空匿名池专用数据卷 `pool-watcher-data` 后重新初始化），防止把不同口径的数据混在一起。
- **分叉处理（仅在 `solidified_only=false` 或极端链回滚时涉及）**：
  - 扫描时发现父哈希不连续、或读取回执前后区块哈希变化、或固化头哈希不一致，会回退到最近共同祖先区块（最多向前查找 256 个区块，找不到则保持游标并本地报 incident），删除祖先以上的流水，作废回退窗口中**尚未发出**的 `outbox` 告警，回退受影响的结算水位线并用保留的历史流水重算。
  - 流水保留宽限期：即使小时和自然日都已结算，流水也会保留至少 48 小时（远超最大回退深度 256 块约 13 分钟），保证分叉重算窗口时能拿到共同祖先之前的完整链上流水；过了宽限期且小时、日都已结算的流水才清理。
  - 重算后与原告警对比：均未超阈值不发送任何消息（即使金额有细微变化）；原告警存在而新结果未超阈值发 `告警撤销`；原先未超阈值而新结果超阈值发 `分叉重算后触发告警`；双方均超阈值但金额或级别变化发 `数据修正`。原告警仍在重发退避中但新旧结果一致时不重发。
  - `solidified_only=true` 下正常不会走到这条路径。
- **优雅停机与投递顺序**：收到 `SIGTERM`（如 `docker compose restart`）后先停止扫块，再等待正在投递中的 Webhook 请求完成并落盘（上限为 Webhook 超时 + 3 秒），避免正常重启把“已送达但 outbox 未落盘”的窗口拉大。同一批投递遇到首条失败即停止本批，保证按时间顺序生成的窗口告警不被后来的告警插队。`Store.Complete` 采用与 `Update` 相同的“克隆→原子写成功→替换内存”语义，磁盘写失败时不会改动内存状态。

## 4. 配置说明

`config.json` 为本地实际配置（已加入 `.gitignore` 和 `.dockerignore`，**不要提交 Git，也不会打进镜像**），通过 Compose 只读挂载到 `/app/conf/config.json`。

```json
{
  "node": {
    "url": "http://34.195.52.104:8090",
    "poll_interval_seconds": 15,
    "timeout_seconds": 20,
    "solidified_only": true,
    "start_block": 0,
    "batch_size": 50,
    "concurrency": 4
  },
  "pool": {
    "name": "ShieldedUSDT",
    "address": "TQEuSEVRk1GtfExm5q9T8a1w84GvgQJ13V",
    "usdt_contract": "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
  },
  "monitor": {
    "timezone": "Asia/Shanghai",
    "hourly": {
      "enabled": true,
      "warning_usdt": 300000,
      "critical_usdt": 500000
    },
    "daily": {
      "enabled": true,
      "warning_usdt": 300000,
      "critical_usdt": 500000
    }
  },
  "slack": {
    "webhook_url": "https://hooks.slack.com/services/REPLACE/REPLACE/REPLACE",
    "timeout_seconds": 10
  },
  "state_dir": "data",
  "log_dir": "logs"
}
```

| 字段 | 默认值 | 说明 |
|---|---|---|
| `node.url` | `http://127.0.0.1:8090` | FullNode HTTP 地址，与 PQ 的 `config.json` 独立，可填相同节点也可填不同节点 |
| `node.poll_interval_seconds` | `15` | 追平后固化高度轮询间隔（1~300 秒） |
| `node.timeout_seconds` | `20` | 单次节点 HTTP 请求超时（1~120 秒） |
| `node.solidified_only` | `true` | 是否只扫描固化区块（建议保持 `true`） |
| `node.start_block` | `0` | `0` 表示从下一个完整周期开始；大于 0 表示从指定区块开始补扫（跳过包含该区块的部分小时/自然日） |
| `node.batch_size` | `50` | 每批最多扫描区块数（1~200） |
| `node.concurrency` | `4` | 批次内并行拉取区块/回执的最大并发数（1~32；提交仍严格按高度串行，设为 1 即完全串行） |
| `pool.address` | 必填 | ShieldedUSDT 资金池地址 |
| `pool.usdt_contract` | 主网 USDT | USDT 合约地址 |
| `monitor.timezone` | `Asia/Shanghai` | 统计时区（镜像内含 tzdata，程序也内嵌 tzdata） |
| `monitor.hourly.*` / `monitor.daily.*` | `true`, `300000`, `500000` | 各周期独立开关和阈值，单位 USDT，支持整数或最多 6 位小数的字符串/普通十进制数（不支持科学计数法） |
| `slack.webhook_url` | 必填 | Slack Incoming Webhook；程序内独立配置，可指向与 PQ 相同或不同的频道 |
| `state_dir` / `log_dir` | `data` / `logs` | 相对容器工作目录 `/app` 解析，对应挂载的命名卷 |

## 5. 部署与日常运维

前置准备：

```bash
cd tools/shielded_pool_watcher
cp config.example.json config.json
# 编辑 config.json：填入真实的 slack.webhook_url，确认 node.url（可和 PQ 一样）
```

构建并启动（**不会影响正在运行的 `pq-address-watcher` 容器**）：

```bash
docker compose up -d --build
docker compose ps
docker compose logs -f --tail=100
```

修改配置后重启：

```bash
docker compose restart
```

> 修改了代码才需要 `docker compose up -d --build`；只改 `config.json` 用 `docker compose restart` 即可，状态和流水保留在命名卷中。

手动查看健康状态：

```bash
# 通过容器内 healthcheck 二进制直接执行（只读 state.json，不查节点、不发 Slack）
docker exec shielded-pool-watcher ./shielded_pool_watcher -config /app/conf/config.json -health

# 查看 Docker 原生健康状态
docker inspect --format '{{json .State.Health}}' shielded-pool-watcher
```

健康检查主要指标：

- `ok`：是否健康。要求已初始化、扫描心跳新鲜、固化头新鲜、落后块数在阈值内、无未恢复 incident、outbox 最老消息未超 600 秒、回执重试未超 900 秒。
- `last_block` / `head_block` / `lag_blocks`：本地扫描游标与当前固化高度及差距。
- `last_settled_hour` / `last_settled_day`：最近已结算的小时起点、自然日起点（含时区偏移）。
- `tracking_from`：本服务开始统计资金流水的起点。
- `receipt_backlog` / `oldest_receipt_age_s`：当前是否有区块因回执不完整而卡住及卡住时长。
- `outbox` / `oldest_outbox_age_s`：待发送 Slack 消息数及最老消息年龄。
- `alerts_1h_total` / `alerts_24h_total`：累计触发过超阈值的 1h、24h 窗口数。

### Slack 消息边界

- **只发送**：1h/24h 净流出告警、以及极端分叉回退导致的上述告警更正。
- **绝不自动发送到 Slack**：节点连接失败、回执缺失/补查、配置错误、磁盘错误、监控异常恢复。这些只写本地日志（`shielded_pool_watcher.log`，同时输出到容器 stdout）和 `state.json` / 健康检查结果。
- **不主动发测试消息**。只有运维人员显式执行下面命令时才会发一条标明“仅测试”的连通性消息（不读写游标或 outbox）：

  ```bash
  docker exec shielded-pool-watcher ./shielded_pool_watcher -config /app/conf/config.json -ping-webhook
  ```

- Webhook 发送失败会持久化在 `outbox` 中自动指数退避重试（5s 起步，封顶 5 分钟），直到投递成功。和 Slack 的一般语义一致：极端情况下若请求已送达但响应丢失，重试可能产生重复消息。
- Webhook URL 中的密钥不会打印到错误日志中（包括配置 URL 语法解析失败、请求构造失败和传输失败，均已剥离完整 URL 只保留内部原因）。

## 6. 本版边界与后续可选项

- 本版**不包含**“池子余额下降比例”和“余额低于 90 万实时报警”：
  - 当前共用 FullNode 不支持 `triggerconstantcontract`（返回 `this node does not support constant`），无法直接从该节点读取可靠的 `balanceOf` 周期初末余额。
  - 净流出与余额变化不同（例如外部直接转账、合约内部其他路径），用推算余额报警有误判风险。后续如提供支持 constant 调用的节点，可在独立迭代中增加余额快照和跌幅条件。
- 默认包含 USDT 合约对池子地址的所有正向 `Transfer`（包括用户直接转入 USDT 到池子地址），比只看 `mint/burn` 参数更贴近真实 USDT 收支。

## 7. 本地开发与测试

需要 Go 1.25+，无第三方 Go 依赖（仅标准库）：

```bash
go vet ./...
go test -race -count=1 ./...
go build ./...
```
