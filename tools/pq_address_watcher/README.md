# PQ Address Watcher

Watches a list of high-value TRON accounts on one FullNode and sends a Slack
webhook alert as soon as one of them sends TRX or USDT, or changes account
permissions. Alerts are sent for newly packed blocks; the watcher does not wait
for solidification.

## Features

- Per-address thresholds in a hot-reloaded CSV (`min_trx`, `min_usdt`). `0`
  alerts on any outgoing transfer; permission updates ignore both thresholds.
- TRX transfers, including TRX attached to a contract call and internal TRX
  transfers when the node stores them.
- USDT `Transfer` logs matched on the log sender, so a third-party
  `transferFrom` debit of a watched account is reported even when the watched
  account did not initiate the transaction.
- Realtime ZeroMQ `transactionTrigger` for low latency; the block scanner is the
  authoritative path and works with ZeroMQ disabled.
- Failed TRX or USDT transactions are reported as attempts that did not take
  effect, not as completed transfers.
- Durable outbox with retries. An alert is delivered before its correction, and
  recent alerts are rechecked against the canonical chain.
- When transaction receipts are unavailable, the block is queued for retry and a
  coverage-gap alert is sent instead of silently skipping USDT/internal-TRX
  coverage.

## Build and Run

Native run (Go 1.25+):

```shell
cp config.example.json config.json
cp watchlist.example.csv watchlist.csv
# edit config.json and watchlist.csv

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
| `usdt_contract` | mainnet USDT | Base58 contract whose `Transfer` logs are decoded. |
| `start_block` | `0` | `0` follows the chain head. A positive height backfills from that block. |
| `poll_interval_seconds` | `1` | Scanner interval when caught up. |
| `webhook_timeout_seconds` | `10` | Per-attempt webhook timeout. |
| `node_timeout_seconds` | `15` | Timeout for each FullNode HTTP request. |
| `state_dir` | `data` | Directory for the cursor, dedupe index and outbox. |
| `log_dir` | `logs` | Directory for `pq_address_watcher.log`. |

## Watchlist

`watchlist.csv` has three columns:

```text
address,min_trx,min_usdt
TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,100,1000
T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb,100000,1000000
```

- `address` — base58 TRON address.
- `min_trx` — decimal TRX; outgoing TRX at or above it is reported.
- `min_usdt` — decimal USDT; outgoing USDT at or above it is reported.

A header row is optional; blank lines and lines starting with `#` are ignored.
A malformed file keeps the previous list in place and logs the error.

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
- A failed transaction keeps the alert but is labelled as an attempt that did not
  take effect.
- Incoming transfers, other TRC20 tokens, TRC10, staking, voting and fees are not
  reported.
- An alert means "candidate account activity", not proof of a PQ attack.

## Node Requirements

The HTTP API must expose `wallet/getnowblock`, `wallet/getblockbynum`,
`wallet/gettransactioninfobyblocknum` and `wallet/getaccount`. Transaction
receipts must be kept (`storage.transHistory.switch = "on"`, the default).

Internal TRX transfers require `vm.saveInternalTx = true`; enabling it does not
backfill earlier blocks. USDT and internal-TRX coverage is incomplete on a node
that cannot provide receipts, and the watcher reports a coverage gap instead of
claiming the block was clean.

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

Notifications are delivered at least once. A receiver that returns 200 after only
logging the alert counts as delivered, so point the webhook at a channel that
actually pages the on-call engineer.
