# PQ Address Watcher

Watches a list of high-value TRON accounts on a single FullNode and sends a
webhook alert as soon as one of them:

- sends TRX at or above its own `min_trx`, including TRX attached to a contract
  call and internal TRX transfers,
- sends USDT at or above its own `min_usdt`, including a debit made by a third
  party through a historical approval, or
- submits an account permission update.

Alerts are sent for newly packed blocks; the watcher does not wait for
solidification.

## How it works

1. **Realtime path** — subscribes to the FullNode native ZeroMQ
   `transactionTrigger` topic (`solidified = false`) and alerts on TRX transfers
   as soon as the block is packed.
2. **Block scanner** — follows every new block through
   `wallet/getnowblock` + `wallet/getblockbynum`. This is the authoritative path:
   it catches events lost to a slow ZeroMQ subscriber, restarts, and fork
   switches. It reads TRX transfers and permission updates directly from the
   block body and persists those alerts before doing any receipt work.
3. **Receipt scanner** — for every block that contains a contract call, reads
   all receipts with `wallet/gettransactioninfobyblocknum`, decodes every USDT
   `Transfer` log by its actual sender, and adds internal TRX transfers. This is
   what catches a watched account being debited by `transferFrom`. The block is
   re-read before any log is attributed to it, so a fork switch during the
   receipt request cannot attach the new block's logs to the old block. If
   receipts are not available yet, the block is queued and retried in the
   background; the block cursor still advances so TRX and permission alerts keep
   flowing.
4. **Coverage-gap alerts** — if a block keeps failing receipt lookup, the
   watcher sends one message saying that the block's USDT/internal-TRX coverage
   could not be verified. The message lists watched contract calls and any USDT
   `transfer`/`transferFrom` request decoded from calldata, so the transaction id
   and requested amount are visible before receipts exist. A silent watcher is
   never presented as proof that no funds moved.
5. **Reorg handling** — a `removed = true` event, a same-height block hash
   change, or a block whose `parentHash` does not extend the local tip rewinds
   the scanner to the common ancestor and sends corrections. Recent alerts are
   also rechecked continuously, so a realtime alert written after its height was
   scanned still gets corrected. A transaction re-included by the replacement
   fork alerts again on its new block.
6. **Durable outbox** — every notification is written to disk before delivery
   and retried with exponential backoff until the webhook accepts it. Notices
   for the same event are delivered in order: an alert always precedes its
   correction or verification.

Prometheus and Loki are not involved. The service exposes no metrics endpoint;
normal operation is silent, and a local health check reports progress.

### What is deliberately not monitored

Only the configured USDT contract, TRX transfers, and permission updates are
reported. Other TRC20 tokens, TRC10, staking, voting and other contract types
are ignored. Fee payments are not transfers. This keeps exchange hot wallets
from flooding the on-call channel with routine activity.

## Node requirements

java-tron **v4.8.2 or newer** is recommended, because that release adds the
`removed` flag to block and transaction events. Without it, reorgs are still
detected by the block scanner, but realtime rollback events are unavailable.

Enable the native event queue and the transaction topic in the FullNode
`config.conf`:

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

ZeroMQ is optional: leave `zmq_endpoint` empty and the watcher runs on block
scanning alone (TRX is typically one block behind, about 3 seconds).

The HTTP API must expose `wallet/getnowblock`, `wallet/getblockbynum`,
`wallet/gettransactioninfobyblocknum` and `wallet/getaccount`. Transaction
receipts must be kept (`storage.transHistory.switch = "on"`, the default);
without receipts the watcher reports a coverage gap instead of pretending the
block was clean.

Internal TRX transfers are only present when the node stores them. Enable
`vm.saveInternalTx = true` to cover TRX moved by a contract. Enabling it does
not backfill blocks that were processed before, so record the block height from
which internal transfers are complete.

`getaccount` supplies the account name shown in alerts.

## Configuration

Copy `config.example.json` to `config.json` and edit it. The file contains the
webhook secret, so `config.json` is git-ignored.

| Field | Default | Meaning |
|---|---|---|
| `node_http` | `http://127.0.0.1:8090` | FullNode HTTP endpoint. In Docker use `http://host.docker.internal:8090` for a node on the same host, or the node's LAN address. |
| `zmq_endpoint` | empty | Node ZeroMQ endpoint, for example `tcp://host.docker.internal:5555`. Empty disables the realtime path. |
| `webhook_url` | required | Slack-compatible incoming webhook. Receives `{"text": "..."}`. |
| `phone_alert_url` | empty | Optional escalation endpoint. Receives `{"message": "..."}` with a short Chinese summary. A phone failure never blocks the webhook alert. |
| `usdt_contract` | mainnet USDT | Base58 contract whose `Transfer` logs are decoded. |
| `start_block` | `0` | `0` starts at the current chain head (and processes that head block). A positive height backfills from that block. Wide backfills are slow because every contract-call block also needs its receipts. |
| `poll_interval_seconds` | `1` | Scanner interval when caught up. Catch-up runs without sleeping. |
| `webhook_timeout_seconds` | `10` | Per-attempt webhook timeout. |
| `node_timeout_seconds` | `15` | Timeout for each FullNode HTTP request. |
| `state_dir` | `data` | Directory for `state.json` (dedupe index and outbox) and `progress.json` (cursor). Must be persistent. |
| `log_dir` | `logs` | Directory for `pq_address_watcher.log`. |

### What is reported

| Event | Behaviour |
|---|---|
| Watched address sends TRX at or above its `min_trx` | Alert |
| Watched address sends TRX below its `min_trx` | Local log only |
| Watched address sends TRX by calling a contract (`call_value`) | Alert, labelled as attached to the call; a failed execution is reported as an attempt that did not move funds |
| Watched address sends TRX through an internal contract transfer | Alert when the node stores internal transactions |
| Watched address sends USDT at or above its `min_usdt` | Alert |
| Watched address sends USDT below its `min_usdt` | Local log only |
| Third party debits watched USDT via an approval (`transferFrom`) | Alert, showing the transaction initiator separately and confirming the approval only when the calldata is `transferFrom` |
| Another address triggers a contract that sends watched USDT | Alert; the message asks to verify instead of claiming an approval debit |
| Watched address submits an account permission update | Alert, regardless of amount |
| TRX or USDT transfer transaction fails on chain | Alert as an attempt, with `result` shown and a note that it did not take effect |
| Permission update transaction fails on chain | Alert, with `result` shown and a note that it did not take effect |
| Watched address only receives a transfer | Never reported |
| Other TRC20, TRC10, staking, voting, fees | Never reported |
| Receipts for a contract-call block cannot be read | Coverage-gap alert, block kept in the retry queue |

Alerts are in Chinese and include the account name from `getaccount` (or
`未设置`, `未激活`, `查询失败` when appropriate) together with the outgoing
amount, counterparty, transaction id, block height, execution result and time.
A failed TRX or USDT transaction is reported as an attempt and explicitly marked
as not effective. When another address initiated the transfer, the alert also
shows `交易发起方`; it states that a historical approval was used only when the
calldata is a direct USDT `transferFrom`, otherwise it asks the operator to
verify. Balance lookups are not performed.

An alert means "candidate account activity", not proof of a PQ attack.

### Queue behaviour

The notification outbox has a safety ceiling (`maxOutbox = 10000`). It exists to
bound the size of the state file and the per-alert rewrite cost if the webhook
is broken for a long time. It is not an alert-dropping mechanism: when the
ceiling is reached, the scanner stops advancing and keeps retrying the same
block, the health check fails, and no alert is lost. After the webhook drains,
the scanner catches up and delivers the backlog. `state.json` and
`progress.json` are written separately so a cursor update does not rewrite the
alert queue.

Receipt retries have their own ceiling (`maxReceiptTasks = 5000`) and are stored
with the cursor in `progress.json`. They never stop the block cursor. If the
ceiling is reached, the oldest unverified block is dropped and a single
`监控覆盖缺口` notice is sent (at most once per day) while the health check keeps
reporting the backlog. Per-block gap notices are rate limited to one per ten
minutes, so a node that cannot store receipts does not flood the channel. When
that happens, block-body TRX and permission alerts keep working and the gap
remains visible in the health output.

Notifications for the same event carry one event key. The outbox delivers only
the oldest entry of each event, so a correction or a verification can never
arrive before the alert it refers to, even when the alert is in retry backoff.

## Watchlist

`watchlist.csv` is a CSV file with three columns:

```text
address,min_trx,min_usdt
TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,100,1000
T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb,100000,1000000
```

- `address` — base58 TRON address.
- `min_trx` — decimal TRX; an outgoing TRX transfer is reported at or above it.
- `min_usdt` — decimal USDT; an outgoing USDT transfer is reported at or above it.
- Both thresholds are per address. `0` means alert on any transfer of that
  asset. A header row is optional; blank lines and lines starting with `#` are
  ignored.
- Permission updates ignore both thresholds and are always reported.

There is no label or account category: the address row is the only source of
its thresholds. A malformed CSV keeps the previous list in place and logs the
error, so a typo cannot blind the watcher. The file is reloaded automatically
when its mtime or size changes.

## Run

```shell
cp config.example.json config.json
cp watchlist.example.csv watchlist.csv
# edit config.json and watchlist.csv

docker compose up -d --build
docker compose logs -f
```

The Compose file mounts the tool directory at `/app/conf`, not the two files
individually, so replacing `watchlist.csv` atomically on the host is visible to
the container's hot reload. State and logs use the named volumes
`watcher-data` and `watcher-logs`: the container runs as a non-root user, and a
host bind mount that Docker creates as root would leave the cursor and outbox
unwritable. Inspect them with:

```shell
docker volume inspect pq_address_watcher_watcher-data
docker compose exec pq-address-watcher ls -l /app/data
```

If an earlier deployment used the bind-mounted `./data` and `./logs`, migrate
them before the first start with the named volumes. Otherwise the new volume is
empty and the watcher resumes from the chain head without its dedupe index or
queued notifications:

```shell
docker compose run --rm --entrypoint sh pq-address-watcher \
  -c 'cp -a /app/conf/data/. /app/data/'
```

The command runs as the container's `watcher` user, so the copied state remains
writable by the service.

Native run (Go 1.25+):

```shell
go run . -config config.json -watchlist watchlist.csv
```

In a native run, state lives in `data/state.json` and `data/progress.json`.
Deleting them makes the watcher start from the chain head again; it does not
reset webhook configuration or the watchlist.

## Health check

```shell
./pq_address_watcher -config config.json -watchlist watchlist.csv -health
```

It prints one JSON object and exits non-zero when:

- the cursor has not been updated for 90 seconds (or 30 poll intervals,
  whichever is larger),
- the scanner is more than 120 blocks behind the recorded head,
- a queued notification has waited more than 10 minutes,
- a receipt retry has waited more than 15 minutes, or
- the scanner has no block cursor yet.

The output also shows the watchlist version loaded by the running process and
the version currently in the file, so a pending reload is visible. It reports
`receipt_backlog` and `oldest_receipt_age_s`, so unverified USDT coverage is
visible even when no alert has fired. The Docker Compose service uses this as
its health check.

To verify webhook delivery without waiting for account activity:

```shell
./pq_address_watcher -config config.json -watchlist watchlist.csv -ping-webhook
```

It sends a message marked `仅测试` and exits without touching the cursor or
the outbox.

## Tests

```shell
go test ./...
```

The tests cover address encoding, CSV parsing, per-address thresholds and hot
reload, TRX and USDT activity classification, attached and internal TRX,
failed-transfer wording, third-party authorized USDT debits, receipt retry and
coverage gaps, receipt/block fork races, account enrichment and Chinese alert
formatting, dedupe, event delivery order, webhook retry and URL redaction,
outbox persistence and rollback, receipt-task persistence, gap backfill,
same-height forks, late realtime alerts and permission updates.

### Live webhook test

This test is skipped unless explicitly enabled, because it sends a real message
to the channel configured in `config.json`:

```shell
PQW_LIVE_WEBHOOK=1 go test -run TestSendTestMessageToWebhook -v
```

It reads `config.json` and `watchlist.csv` from the tool directory and sends the
same `仅测试` message as `-ping-webhook`.

## Limitations

- **USDT only.** The watcher decodes `Transfer` logs from the configured USDT
  contract. Other TRC20 tokens are ignored; add separate contract/decimals
  handling before relying on them.
- **USDT depends on receipts.** A node that prunes or does not store transaction
  receipts cannot produce USDT or internal-TRX alerts. The watcher then keeps
  block-body alerts working and reports a coverage gap; it does not claim the
  block was clean.
- **Internal TRX needs node support.** Internal transfers appear only with
  `vm.saveInternalTx = true` (or an equivalent archive node). Coverage before
  the switch was enabled is incomplete.
- **Six decimals.** Token amounts use the USDT six-decimal scale.
- **Single node.** The watcher trusts the configured FullNode. Point it at a
  node you control, not a public API.
- **Reorg window.** The scanner remembers 128 recent blocks for ancestor
  lookup. Deeper reorgs still converge by stepping back, but may send extra
  corrections.
- **Delivery semantics.** Webhook delivery is at-least-once. A receiver that
  returns 200 after only logging the alert still counts as delivered, so use a
  receiver that actually pages the on-call engineer.
- **False positives are preferred to silence.** A provisional coverage-gap
  notice says that verification failed; it does not assert that a specific
  account moved funds. Treat it as a prompt to check the node, not as an
  account alert.
