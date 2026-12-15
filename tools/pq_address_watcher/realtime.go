package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/go-zeromq/zmq4"
)

// EventTrigger mirrors TransactionLogTrigger as serialized by java-tron.
type EventTrigger struct {
	TriggerName       string `json:"triggerName"`
	TimeStamp         int64  `json:"timeStamp"`
	BlockNumber       int64  `json:"blockNumber"`
	BlockHash         string `json:"blockHash"`
	TransactionID     string `json:"transactionId"`
	ContractType      string `json:"contractType"`
	FromAddress       string `json:"fromAddress"`
	ToAddress         string `json:"toAddress"`
	AssetName         string `json:"assetName"`
	AssetAmount       int64  `json:"assetAmount"`
	ContractCallValue int64  `json:"contractCallValue"`
	Result            string `json:"result"`
	Removed           bool   `json:"removed"`
}

// RealtimeSubscriber consumes the node's native ZeroMQ transactionTrigger
// topic. It only reduces latency; the block scanner is still authoritative.
type RealtimeSubscriber struct {
	cfg   *Config
	wl    *Watchlist
	store *Store
	pipe  *Pipeline
	log   *log.Logger
}

func NewRealtimeSubscriber(cfg *Config, wl *Watchlist, store *Store, pipe *Pipeline, logger *log.Logger) *RealtimeSubscriber {
	return &RealtimeSubscriber{cfg: cfg, wl: wl, store: store, pipe: pipe, log: logger}
}

func (r *RealtimeSubscriber) Run(ctx context.Context) {
	var lastLog time.Time
	for ctx.Err() == nil {
		err := r.runOnce(ctx)
		if err != nil && ctx.Err() == nil && time.Since(lastLog) > time.Minute {
			r.log.Printf("zmq subscriber: %v; retrying every 2s", err)
			lastLog = time.Now()
		}
		sleepContext(ctx, 2*time.Second)
	}
}

func (r *RealtimeSubscriber) runOnce(ctx context.Context) error {
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	sub := zmq4.NewSub(subCtx)
	defer sub.Close()
	if err := sub.SetOption(zmq4.OptionSubscribe, "transactionTrigger"); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}
	if err := sub.Dial(r.cfg.ZMQEndpoint); err != nil {
		return fmt.Errorf("dial %s: %w", r.cfg.ZMQEndpoint, err)
	}
	r.log.Printf("subscribed to %s (topic transactionTrigger)", r.cfg.ZMQEndpoint)

	for {
		msg, err := sub.Recv()
		if err != nil {
			return err
		}
		r.handleFrames(msg.Frames)
	}
}

func (r *RealtimeSubscriber) handleFrames(frames [][]byte) {
	if len(frames) == 0 {
		return
	}
	payload := frames[len(frames)-1]
	if len(frames) >= 2 && string(frames[0]) != "transactionTrigger" {
		return
	}

	var ev EventTrigger
	if err := json.Unmarshal(payload, &ev); err != nil {
		r.log.Printf("zmq: cannot decode payload: %v", err)
		return
	}
	if ev.TriggerName != "" && ev.TriggerName != "transactionTrigger" {
		return
	}
	if ev.Removed {
		r.handleRemoved(ev)
		return
	}
	r.handleEvent(ev)
}

func (r *RealtimeSubscriber) handleEvent(ev EventTrigger) {
	// java-tron only fills fromAddress for a subset of contract types, and it
	// does not fill it for AccountPermissionUpdateContract. The scanner reads
	// owner_address from every raw contract, so it handles those cases.
	if ev.FromAddress == "" {
		return
	}
	if _, ok := r.wl.Lookup(ev.FromAddress); !ok {
		return
	}

	kind, amountSun, to := classifyEvent(ev)
	// Permission diffs require the complete update in the block body.
	if kind == "" || kind == KindPermissionUpdate {
		return
	}
	a := Activity{
		Key:           activityKey(ev.TransactionID, 0, ev.BlockHash),
		TxID:          ev.TransactionID,
		ContractIndex: 0,
		BlockNum:      ev.BlockNumber,
		BlockHash:     ev.BlockHash,
		BlockTimeMS:   ev.TimeStamp,
		Owner:         ev.FromAddress,
		To:            to,
		ContractType:  ev.ContractType,
		Kind:          kind,
		AmountSun:     amountSun,
		Result:        ev.Result,
		Source:        "realtime",
	}
	if err := r.pipe.Handle(a); err != nil {
		r.log.Printf("realtime alert not persisted; the scanner will retry at block %d: %v",
			ev.BlockNumber, err)
	}
}

func (r *RealtimeSubscriber) handleRemoved(ev EventTrigger) {
	key := activityKey(ev.TransactionID, 0, ev.BlockHash)
	rec, ok := r.store.NotifiedByKey(key)
	if !ok || rec.Corrected {
		return
	}
	queued, err := r.store.EnqueueCorrection(key, formatCorrection(rec), correctionPhone(r.cfg, rec))
	if err != nil {
		r.log.Printf("realtime rollback correction not persisted; the scanner will reconcile: %v", err)
		return
	}
	if queued {
		r.log.Printf("realtime rollback: queued correction for tx %s (block %d)", rec.TxID, rec.BlockNum)
		r.pipe.notifier.Kick()
	}
}

// classifyEvent reports only the two activity types the watcher alerts on.
// TRC10, TRC20/USDT calls and all other contract types return an empty kind.
func classifyEvent(ev EventTrigger) (kind string, amountSun int64, to string) {
	switch ev.ContractType {
	case "TransferContract":
		return KindTRXTransfer, ev.AssetAmount, ev.ToAddress
	case "AccountPermissionUpdateContract":
		return KindPermissionUpdate, 0, ""
	default:
		return "", 0, ""
	}
}
