# PQ Address Watcher

Watches a list of high-value TRON accounts on one FullNode and sends a Slack
webhook alert for transfers, permission changes, USDT approvals and optional
dormant-account activity. Alerts go out on newly packed blocks before solidification.

## Features

- A hot-reloaded CSV assigns each address to a category. Each category defines
  per-event Slack messages, transfer thresholds and failure handling. Legacy
  lists with per-address thresholds remain supported.
- TRX transfers, including TRX attached to a contract call and internal TRX
  transfers when the node stores them.
- USDT `Transfer` logs matched on the log sender, so a third-party
  `transferFrom` debit of a watched account is reported even when the watched
  account did not initiate the transaction.
- Realtime ZeroMQ `transactionTrigger` for TRX transfers. The block scanner is the
  authoritative path and works with ZeroMQ disabled.
- When enabled, failed TRX transfers and direct USDT `transfer` or `transferFrom` calls
  with a known failure result are labelled as attempts. Amount thresholds
  still apply. A reverted indirect call may leave no observable token movement.
- Durable outbox with retries. An alert is delivered before its correction, and
  recent alerts are rechecked against the canonical chain.
- When transaction receipts are unavailable, the block is queued for retry and a
  coverage-gap note is written to the local log and health output instead of
  silently skipping USDT/internal-TRX coverage.
- Webhook messages are limited to account alerts and their fork corrections.
  Node errors, receipt gaps and recovery notices stay in the local log and are
  not posted to Slack or the phone hook.

## Build and Run

Native run (Go 1.25+):

```shell
cp config.example.json config.json
cp watchlist.categories.example.csv watchlist.csv
# replace the sample addresses and edit config.json and monitoring_policies.json

go run . -config config.json -watchlist watchlist.csv
```

Docker:

```shell
docker compose up -d --build
docker compose logs -f
```

State and logs are kept in the named volumes `watcher-data` and `watcher-logs`.
If an earlier deployment used `./data`, copy it into the volume first:

```shell
docker compose run --rm --entrypoint sh pq-address-watcher \
  -c 'cp -a /app/conf/data/. /app/data/'
```

## Configuration

`config.json` holds the node and webhook settings and is git-ignored.

| Field | Default | Meaning |
|---|---|---|
| `node_http` | `http://127.0.0.1:8090` | FullNode HTTP endpoint. In Docker use `http://host.docker.internal:8090` for a node on the same host. |
| `zmq_endpoint` | empty | Node ZeroMQ endpoint, for example `tcp://host.docker.internal:5555`. Empty disables realtime alerts. |
| `webhook_url` | required | Slack-compatible incoming webhook. Receives `{"text": "..."}`. |
| `phone_alert_url` | empty | Optional phone escalation endpoint. Receives `{"message": "..."}`; failures never block Slack. |
| `usdt_contract` | mainnet USDT | Base58 contract whose `Transfer` and `Approval` logs are decoded. |
| `start_block` | `0` | `0` follows the chain head. A positive height backfills from that block. |
| `poll_interval_seconds` | `1` | Scanner interval when caught up. |
| `webhook_timeout_seconds` | `10` | Per-attempt webhook timeout. |
| `node_timeout_seconds` | `15` | Timeout for each FullNode HTTP request. |
| `state_dir` | `data` | Directory for the cursor, dedupe index and outbox. |
| `log_dir` | `logs` | Directory for `pq_address_watcher.log`. |

## Watchlist

Use the `address,category` header and keep [monitoring_policies.json](monitoring_policies.json)
beside the CSV. Assign categories manually. A transaction never changes the
account's category. Replace both illustrative addresses before starting.

`label` is an optional third column with the same header for both columns and rows.
It appears in the title as `【label】` and in the body as `地址标签`. Use it to
separate groups such as `老板地址` from `沉睡候选地址` without changing rules:
all addresses in one category still share that category's thresholds and
switches. It must be one line of 1–32 characters without braces; blank or omitted
uses `普通监控地址`. Editing only labels keeps permission baselines and affects new
alerts; alerts already queued or later corrected keep their original text.

```csv
address,category,label
TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,C,老板地址
T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb,A,沉睡候选地址
```

Without labels, use `address,category` as the header and two columns per row.

| Category | TRX / USDT per movement | Other owner operations | Failed transactions |
|---|---|---|---|
| A · 沉睡候选 | Any positive amount | All, including contract calls | Report |
| B · 低频观察 | Any positive amount | Off | Skip |
| C · 近期活跃 | ≥ 100 TRX or ≥ 100 USDT | Off | Skip |
| D · 资源委托活跃 | Any positive amount | Off, including delegation | Skip |

All four presets monitor permission updates and USDT approvals regardless of
amount. B/C/D require `SUCCESS`; A labels missing results as unverified.
Category alerts and corrections use Slack only, even with a phone URL set.
Passive deposits alone never trigger alerts. Actual debits use the sender's
category, including third-party USDT debits.

Each category sets `name` (an informational label on alerts), optional
`description`, `notify_failed` and `events`. An omitted event is off. Set
`enabled` per event; `trx_transfer` and `usdt_transfer` also require `min_amount`
as a decimal string (up to six fractional digits). Other keys are
`permission_update`, `usdt_approval`, `delegate_resource`, `undelegate_resource`,
`stake`, `unstake`, `vote`, `contract_call` and `other_transactions`.

Categories do not define message text. Every category uses one Slack template:
title `【label】<告警类型><状态>`, lines for `地址标签`, `账户分类` (informational
only), `告警类型` and `命中规则`, then the transaction facts and result.
Only the label and the alert type change with the event; rules differ per
category, wording does not. Specific events take precedence over a generic
owner notice. If receipts are delayed, a generic contract alert can precede a
later detailed movement alert.

Edit the policy file before assigning a new category in the CSV. Both reload
together. Unknown categories or malformed rules leave the last valid rules
running and fail startup if still present on restart. Retries and corrections
retain the original context. Category mode needs no `alert_templates.json`.

### Legacy watchlists

`watchlist.csv` accepts the original three columns, an optional `dormant`
flag and an optional `template` name.

```text
address,min_trx,min_usdt,dormant,template
TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,100,1000,true,dormant
T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb,100000,1000000,false,resource
```

- `address` — base58 TRON address.
- `min_trx` — decimal TRX; outgoing TRX at or above it is reported.
- `min_usdt` — decimal USDT; outgoing USDT at or above it is reported.
- `dormant` — set to `true` for a manually identified dormant account.
  Blank or omitted means `false`. Each packed transaction initiated by that
  address qualifies, including below-threshold transfers, voting, staking and
  failed calls. A specific alert for that account in the same scan takes
  precedence. A delayed receipt can add a more specific alert later.
  Passive deposits and third-party debits do not qualify as active use.

- `template` — case-sensitive name in `alert_templates.json`. Blank or omitted
  selects `default`. Choosing a template never changes `dormant` or the thresholds.

To add just one column to a three-column CSV, use this explicit header.

```csv
address,min_trx,min_usdt,template
TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,100,1000,low_frequency
```

Without a header, column four always means `dormant`. Use `,,resource` after
`min_usdt` to leave the flag blank. Blank lines and `#` comments are ignored.

### Legacy notification templates

Edit [alert_templates.json](alert_templates.json) next to the CSV. Compose
mounts the whole directory. Each JSON array entry defines one named preset.

```json
[
  {
    "name": "resource",
    "slack": "*【资源业务账户】*\n{{message}}",
    "phone": "资源业务账户。{{message}}",
    "phone_events": ["permission_update", "usdt_approval"]
  }
]
```

| Preset | Slack | Phone when `phone_alert_url` is configured |
|---|---|---|
| `default` | Original message | All matched events |
| `dormant` | Priority review | All matched events |
| `low_frequency` | Check planned operations | Transfers, permissions and approvals |
| `active` | Active account label | Permissions and approvals |
| `resource` | Check planned resource operations | Permissions and approvals |

- `name` must be unique and use letters A–Z, a–z, digits, `_` or `-`.
- `slack` is required. `phone` defaults to `{{message}}`. Each pattern must
  include `{{message}}` exactly once to retain the original details and failure
  warnings. Other placeholders are `{{address}}`, `{{txid}}`, `{{block}}` and
  `{{kind}}`. Braces are reserved for placeholders. Values are inserted once.
- `phone_events` accepts `trx_transfer`, `usdt_transfer`, `permission_update`,
  `usdt_approval` and `active` (the dormant flag's fallback event). Omit the list
  for all matches or use `[]` for Slack only. Approvals include revocations.
  Templates use the global destinations and cannot enable a disabled phone hook.
  Slack receives all matched alerts.
- The watcher validates and reloads the CSV and templates together. Add a new
  template before referring to it in the CSV. An invalid edit keeps the last
  valid pair and logs the error. At startup an unknown name or invalid file
  stops loading. Older deployments without the JSON file have the built-in
  `default` preset. A template-only edit preserves permission snapshots.
- Edits affect new alerts. Retries keep the queued text. Fork corrections reuse
  the original formats and phone selection while the phone hook remains enabled.
  Reloading alone sends no notifications.

## Alerts

```text
:rotating_light: *PQ 候选账户 USDT 转出（已打包，未固化）*
> 地址: `T...`
> 账户名: 冷钱包
> 转出金额: 158 USDT
> 对方地址: `T...`
> 交易: <https://tronscan.org/#/transaction/...|a0ed494f...d419bc>
> 区块: 88,710,985  结果: SUCCESS
> 时间: 2026-12-09 09:12:21 UTC（来源: scan）
```

- The account name comes from `getaccount`; missing or unactivated accounts show
  `未设置`, `未激活` or `查询失败`.
- When another address initiated the transfer, the alert adds `交易发起方`. It
  says a historical approval was used only when the calldata is a direct USDT
  `transferFrom`; otherwise it asks the operator to verify.
- When failure alerts are enabled, the message identifies an unsuccessful attempt.
- An `Approval` log reports the owner's spender and allowance, including zero
  (revocation) and maximum uint256 (unlimited). It does not imply a transfer.
- Permission alerts compare Owner, Witness and Active thresholds, keys, weights
  and operation masks against a prior snapshot. When caught up the scanner
  samples one account per idle poll and checks that the tip stayed unchanged.
  Successful updates advance the baseline in transaction order. After a list
  change or rollback the baseline may be unavailable. The alert then explicitly
  labels the submitted configuration without claiming a historical comparison.
- An alert means "candidate account activity", not proof of a PQ attack.

## Node Requirements

The HTTP API must expose `wallet/getblock` with `detail=false`, `wallet/getblockbynum`,
`wallet/gettransactioninfobyblocknum` and `wallet/getaccount`. Transaction
receipts must be kept (`storage.transHistory.switch = "on"`, the default).

Internal TRX transfers require `vm.saveInternalTx = true`; enabling it does not
backfill earlier blocks. USDT and internal-TRX coverage is incomplete on a node
that cannot provide receipts. The watcher logs a coverage gap and exposes it in
the health output instead of claiming the block was clean or paging the channel.

ZeroMQ is optional. To enable realtime alerts, configure the FullNode:

```hocon
event.subscribe = {
  enable = true
  version = 1
  native = {
    useNativeQueue = true
    bindport = 5555
    sendqueuelength = 1000
  }
  topics = [
    {
      triggerName = "transaction"
      enable = true
      topic = "transaction"
      solidified = false
    }
  ]
}
```

java-tron v4.8.2 or newer is recommended for the `removed` flag.

## Operations

Health check:

```shell
./pq_address_watcher -config config.json -watchlist watchlist.csv -health
```

It reports the scan cursor, lag, outbox backlog and receipt backlog, and exits
non-zero when the watcher is stuck or a queue has been blocked for too long.

Send a test message:

```shell
./pq_address_watcher -config config.json -watchlist watchlist.csv -ping-webhook
```

The scanner checks block timestamps as well as height. A head older than
15 seconds, a scanned block older than 30 seconds, or continuous scan failures
for 15 seconds opens one incident. Evaluation runs after each step, so request
timeouts and polling affect timing. Check host clock synchronization. Backfills
can also open an incident. A fresh, fully caught-up scan sends one recovery.
A node reporting a lower height cannot by itself trigger a rewind. The watcher
uses a single FullNode. A stopped process cannot send its own outage alert.

Health output includes `head_age_seconds`, `scan_age_seconds`, `incident_since`
(Unix seconds, zero when closed), and `phone_pending`. The receipt backlog
includes overflow ranges. After 5,000 queued blocks, additional heights are
saved as ranges and promoted as slots free up. They are read from the current
canonical chain. Recovery requires the node to retain those receipts.

Slack and configured phone webhooks have independent delivery workers, backoff
and ordering. Outbox counts are per destination. Phone retries pause while
the endpoint is disabled. Delivery is at least once. JSON acknowledgements
with `ok: false` or `success: false` trigger retries, as do non-2xx responses.
Slack's plain `ok` is accepted. Verify paging at the receiver.

## Upgrade and rollback

Stop the old container and back up the data volume, configuration, CSV
and the policy or template files together. Keep the same volume when starting this build. It reads version 2
state, separates combined pending deliveries and writes version 3 state.
Before rolling back, drain pending deliveries and receipt retries if possible.
Stop the watcher and restore the pre-upgrade volume and CSV with the previous
image. Replaying from that cursor may repeat notifications. Older versions
cannot safely interpret independent phone deliveries or overflow ranges.
