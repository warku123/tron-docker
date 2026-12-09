# PQ Address Watcher

Watches a list of high-value TRON accounts on a single FullNode and sends a
webhook alert as soon as one of them:

- sends TRX at or above its configured threshold, or
- submits an account permission update.

Alerts are sent for newly packed blocks; the watcher does not wait for
solidification.

## How it works

1. **Realtime path** — subscribes to the FullNode native ZeroMQ
   `transactionTrigger` topic (`solidified = false`) and alerts as soon as the
   block is packed. It covers TRX transfers.
2. **Block scanner** — follows every new block through
   `wallet/getnowblock` + `wallet/getblockbynum`. This is the authoritative path:
   it catches events lost to a slow ZeroMQ subscriber, restarts, and fork
   switches. It also covers permission updates, because java-tron does not fill
   `fromAddress` for `AccountPermissionUpdateContract` in the native event.
   Alerts from both paths are deduplicated by
   `txid + contract index + block hash`.
3. **Reorg handling** — a `removed = true` event, a same-height block hash
   change, or a block whose `parentHash` does not extend the local tip rewinds
   the scanner to the common ancestor and sends corrections. Realtime alerts
   above the scan cursor are reconciled when the scanner reaches that height. A
   transaction re-included by the replacement fork alerts again on its new block.
4. **Durable outbox** — every notification is written to disk before delivery
   and retried with exponential backoff until the webhook accepts it.

Prometheus and Loki are not involved. The service exposes no metrics endpoint;
normal operation is silent, and a local health check reports progress.

### What is deliberately not monitored

Only outgoing TRX transfers and permission updates are reported. TRC10,
TRC20/USDT calls, contract deployments, staking, voting and all other contract
types are ignored. This keeps exchange hot wallets from flooding the on-call
channel with routine activity. If USDT-sized movements become part of the
scope, add dedicated TRC20 `Transfer` log decoding and a separate threshold.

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
scanning alone (typically one block behind, about 3 seconds). Keep the HTTP API
enabled; `wallet/getnowblock` and `wallet/getblockbynum` must be reachable.

## Configuration

Copy `config.example.json` to `config.json` and edit it. The file contains the
webhook secret, so `config.json` is git-ignored.

| Field | Default | Meaning |
|---|---|---|
| `node_http` | `http://127.0.0.1:8090` | FullNode HTTP endpoint. In Docker use `http://host.docker.internal:8090` for a node on the same host, or the node's LAN address. |
| `zmq_endpoint` | empty | Node ZeroMQ endpoint, for example `tcp://host.docker.internal:5555`. Empty disables the realtime path. |
| `webhook_url` | required | Slack-compatible incoming webhook. Receives `{"text": "..."}`. |
| `phone_alert_url` | empty | Optional escalation endpoint. Receives `{"message": "..."}` with a short ASCII summary. A phone failure never blocks the webhook alert. |
| `min_trx` | required | Fallback threshold for watchlist lines that omit their own MIN_TRX column, in decimal TRX. Every address in the shipped list has an explicit per-address value. |
| `start_block` | `0` | `0` starts at the current chain head (and processes that head block). A positive height backfills from that block. |
| `poll_interval_seconds` | `1` | Scanner interval when caught up. Catch-up runs without sleeping. |
| `webhook_timeout_seconds` | `10` | Per-attempt webhook timeout. |
| `node_timeout_seconds` | `15` | Timeout for each FullNode HTTP request. |
| `state_dir` | `data` | Directory for `state.json` (dedupe index and outbox) and `progress.json` (cursor). Must be persistent. |
| `log_dir` | `logs` | Directory for `pq_address_watcher.log`. |

### What is reported

| Event | Behaviour |
|---|---|
| Watched address sends TRX at or above its threshold | Alert |
| Watched address sends TRX below its threshold | Local log only |
| Watched address submits an account permission update | Alert, regardless of amount |
| Permission update transaction fails on chain | Alert, with `result` shown and a note that it did not take effect |
| Watched address only receives a transfer | Never reported |
| TRC10, TRC20/USDT, contract call, staking, voting, other contract | Never reported |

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

## Watchlist

`watchlist.txt` holds one base58 TRON address per line. `#` starts a comment.
Each line has three columns: address, its own transfer threshold in TRX, and an
optional free-text label:

```text
# ADDRESS                              MIN_TRX   LABEL
TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t    100       dormant-cold-wallet
T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb    100000    exchange-cold-wallet
```

The second column is the per-address alert threshold: an outgoing TRX transfer
is reported only when it is at or above that address's value. Labels are notes
only; the code never derives a threshold from a label or from any account
category. Change one line to change one address.

If a line omits the threshold, the global `min_trx` from `config.json` is used
as a fallback. The shipped watchlist gives every address an explicit value. For
backward compatibility, `min_trx=<TRX>` is also accepted as a key-value token.

The file is validated (base58 checksum and `0x41` prefix, threshold syntax) and
reloaded automatically when its mtime or size changes. A malformed edit keeps
the previous list in place and logs the error, so a typo cannot blind the
watcher.

## Run

```shell
cp config.example.json config.json
cp watchlist.example.txt watchlist.txt
# edit config.json and watchlist.txt

docker compose up -d --build
docker compose logs -f
```

The Compose file mounts the tool directory at `/app/conf`, not the two files
individually, so replacing `watchlist.txt` atomically on the host is visible to
the container's hot reload.

Native run (Go 1.25+):

```shell
go run . -config config.json -watchlist watchlist.txt
```

State lives in `data/state.json` and `data/progress.json`. Deleting them makes
the watcher start from the chain head again; it does not reset webhook
configuration or the watchlist.

## Health check

```shell
./pq_address_watcher -config config.json -watchlist watchlist.txt -health
```

It prints one JSON object and exits non-zero when:

- the cursor has not been updated for 90 seconds (or 30 poll intervals,
  whichever is larger),
- the scanner is more than 120 blocks behind the recorded head,
- a queued notification has waited more than 10 minutes, or
- the scanner has no block cursor yet.

The output also shows the watchlist version loaded by the running process and
the version currently in the file, so a pending reload is visible. The Docker
Compose service uses this as its health check.

To verify webhook delivery without waiting for account activity:

```shell
./pq_address_watcher -config config.json -watchlist watchlist.txt -ping-webhook
```

It sends a message marked `TEST ONLY` and exits without touching the cursor or
the outbox.

## Tests

```shell
go test ./...
```

The tests cover address encoding, config and threshold parsing, watchlist
validation, per-address thresholds and hot reload, activity classification,
dedupe, webhook retry and URL redaction, outbox persistence and rollback,
gap backfill, same-height forks, realtime-only forks and permission updates.

## Limitations

- **No TRC20/USDT amount decoding.** USDT transfers are contract calls and are
  not reported at all in this version. Add per-token `Transfer` log decoding and
  a separate threshold before relying on this for USDT.
- **No contract-call or staking monitoring.** Only TRX transfers and permission
  updates are in scope.
- **Single node.** The watcher trusts the configured FullNode. Point it at a
  node you control, not a public API.
- **Reorg window.** The scanner remembers 128 recent blocks for ancestor
  lookup. Deeper reorgs still converge by stepping back, but may send extra
  corrections.
- **Delivery semantics.** Webhook delivery is at-least-once. A receiver that
  returns 200 after only logging the alert still counts as delivered, so use a
  receiver that actually pages the on-call engineer.
