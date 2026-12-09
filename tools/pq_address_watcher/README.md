# PQ Address Watcher

Watches a list of high-value, long-dormant TRON accounts on a single FullNode and
sends a webhook alert as soon as one of them initiates a transaction in a newly
packed block. It does not wait for solidification.

## How it works

1. **Realtime path** — subscribes to the FullNode native ZeroMQ
   `transactionTrigger` topic (`solidified = false`) and alerts as soon as the
   block is packed.
2. **Block scanner** — follows every new block through
   `wallet/getnowblock` + `wallet/getblockbynum`. This is the authoritative path:
   it catches events lost to a slow ZeroMQ subscriber, restarts, and fork
   switches. Alerts from both paths are deduplicated by
   `txid + contract index + block hash`.
3. **Reorg handling** — a `removed = true` event, or a block whose `parentHash`
   does not extend the local tip, rewinds the scanner to the common ancestor and
   resends corrections. A transaction that is re-included by the replacement
   fork alerts again on its new block.
4. **Durable outbox** — every notification is written to
   `data/state.json` before delivery and retried with exponential backoff until
   the webhook accepts it.

Prometheus and Loki are not involved. The service exposes no metrics endpoint;
normal operation is silent, and a local health check reports progress.

## Node requirements

java-tron **v4.8.2 or newer** is recommended, because that release adds the
`removed` flag to block and transaction events. Without it, reorgs are still
detected by the block scanner (parent hash mismatch), but realtime rollback
events are unavailable.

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
| `min_trx` | required | Alert threshold for **direct TRX transfers**, decimal TRX (for example `"100"` or `"0.5"`). Transfers below it are logged locally but not sent. |
| `start_block` | `0` | `0` starts at the current chain head (and processes that head block). A positive height backfills from that block. |
| `poll_interval_seconds` | `1` | Scanner interval when caught up. Catch-up runs without sleeping. |
| `webhook_timeout_seconds` | `10` | Per-attempt webhook timeout. |
| `node_timeout_seconds` | `15` | Timeout for each FullNode HTTP request. |
| `notify_contract_call` | `true` | Alert on contract calls and contract deployments initiated by a watched address. TRC20 amounts are not decoded in this version. |
| `notify_other_activity` | `true` | Alert on permission updates, staking, voting and other owner-initiated operations. |
| `state_dir` | `data` | Directory for `state.json` (cursor, dedupe index, outbox). Must be persistent. |
| `log_dir` | `logs` | Directory for `pq_address_watcher.log`. |

### What is reported

| Event | Behaviour |
|---|---|
| Watched address sends TRX at or above `min_trx` | Alert |
| Watched address sends TRX below `min_trx` | Local log only |
| Watched address sends TRC10 tokens | Alert (raw units are shown; no threshold) |
| Watched address calls or deploys a contract | Alert if `notify_contract_call` |
| Watched address updates permissions, stakes, votes, etc. | Alert if `notify_other_activity` |
| Watched address only receives a transfer | Never reported |
| Transaction packed but execution failed | Alert, with `result` shown |

An alert means "candidate account activity", not proof of a PQ attack.

## Watchlist

`watchlist.txt` holds one base58 TRON address per line. `#` starts a comment;
an optional label may follow the address:

```text
TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t  cold-wallet-1
T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb
```

The file is validated (base58 checksum and `0x41` prefix) and reloaded
automatically when its mtime or size changes. A malformed edit keeps the
previous list in place and logs the error, so a typo cannot blind the watcher.

## Run

```shell
cp config.example.json config.json
cp watchlist.example.txt watchlist.txt
# edit config.json and watchlist.txt

docker compose up -d --build
docker compose logs -f
```

Native run (Go 1.25+):

```shell
go run . -config config.json -watchlist watchlist.txt
```

State lives in `data/state.json`. Deleting it makes the watcher start from the
chain head again; it does not reset webhook configuration or the watchlist.

## Health check

```shell
./pq_address_watcher -config config.json -watchlist watchlist.txt -health
```

It prints one JSON object and exits non-zero when the state has not advanced for
90 seconds (or 30 poll intervals, whichever is larger) or when the oldest queued
notification has waited more than 10 minutes. The Docker Compose service uses
this as its health check.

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
validation and hot reload, block classification, dedupe, webhook retry, outbox
persistence, gap backfill and fork rollback with corrections.

## Limitations

- **TRC20 amounts are not decoded.** A token transfer is reported as a contract
  call, so `min_trx` does not apply to it. Add per-token decoding before using
  this as the only signal for USDT-sized transfers.
- **Single node.** The watcher trusts the configured FullNode. Point it at a
  node you control, not a public API.
- **Reorg window.** The scanner remembers 128 recent blocks for ancestor lookup.
  Deeper reorgs still converge by stepping back, but may send extra corrections.
- **Delivery semantics.** Webhook delivery is at-least-once. A receiver that
  returns 200 after only logging the alert still counts as delivered, so use a
  receiver that actually pages the on-call engineer.
