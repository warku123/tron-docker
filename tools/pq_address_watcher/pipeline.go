package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"
)

// AccountReader is implemented by TRONClient. It is an interface so alert
// formatting can be tested without a node.
type AccountReader interface {
	Account(ctx context.Context, addr string) (*AccountInfo, error)
}

// accountSnapshot is the account context attached to one alert.
type accountSnapshot struct {
	Name string
}

// Pipeline applies the watchlist thresholds and notification dedupe to an
// activity found by either the realtime subscriber or the block scanner.
type Pipeline struct {
	cfg      *Config
	wl       *Watchlist
	store    *Store
	notifier *Notifier
	accounts AccountReader
	log      *log.Logger

	// Coverage gaps are operational diagnostics, not account alerts. They are
	// logged locally and never enter the webhook outbox. The in-memory set only
	// suppresses duplicate log lines.
	gapSeen map[string]struct{}
	gapMu   sync.Mutex
}

func NewPipeline(cfg *Config, wl *Watchlist, store *Store, notifier *Notifier, accounts AccountReader, logger *log.Logger) *Pipeline {
	return &Pipeline{
		cfg:      cfg,
		wl:       wl,
		store:    store,
		notifier: notifier,
		accounts: accounts,
		log:      logger,
		gapSeen:  map[string]struct{}{},
	}
}

// Handle returns an error when the alert could not be written to the durable
// outbox. Callers must not treat the block as processed in that case.
func (p *Pipeline) Handle(a Activity) error {
	entry, ok := p.wl.Lookup(a.Owner)
	if !ok {
		return nil
	}

	if entry.Policy == nil {
		switch a.Kind {
		case KindTRXTransfer:
			if a.AmountSun < entry.MinTRXSun {
				p.log.Printf("已抑制 %s，地址 %s 低于 min_trx=%s，金额=%s，tx=%s block=%d",
					a.Kind, a.Owner, formatTRX(entry.MinTRXSun), activityAmountText(a), a.TxID, a.BlockNum)
				return nil
			}
		case KindUSDTTransfer:
			if a.AmountUSDT < entry.MinUSDTRaw {
				p.log.Printf("已抑制 %s，地址 %s 低于 min_usdt=%s，金额=%s，tx=%s block=%d",
					a.Kind, a.Owner, formatUSDT(entry.MinUSDTRaw), activityAmountText(a), a.TxID, a.BlockNum)
				return nil
			}
		}
	}
	if !shouldNotify(a, entry) {
		return nil
	}

	tmpl := entry.Template
	format := &alertFormat{Slack: tmpl.Slack}
	rec := NotifiedRecord{Owner: a.Owner, TxID: a.TxID, Kind: a.Kind, BlockNum: a.BlockNum}
	body := formatAlert(a, p.snapshot(a))
	label := tmpl.Name
	phoneText := ""
	if p.cfg.PhoneAlertURL != "" && entry.Policy == nil && tmpl.callFor(a.Kind) {
		format.Phone = tmpl.Phone
		phoneText = renderTemplate(format.Phone, phoneAlertText(a), rec)
	}
	if entry.Policy != nil {
		format = policyFormat(a, entry)
		label = entry.Category + "/" + policyEvent(a)
		// The category title replaces the generic first line. Keep the
		// operation details, permission diff and transaction facts below it.
		_, body, _ = strings.Cut(body, "\n")
	}
	text := renderTemplate(format.Slack, body, rec)
	queued, err := p.store.enqueueAlert(a, text, phoneText, format)
	if err != nil {
		return fmt.Errorf("persist alert for tx %s: %w", a.TxID, err)
	}
	if !queued {
		return nil
	}
	p.log.Printf("告警已入队: %s，地址 %s，金额=%s，tx=%s block=%d source=%s template=%s",
		a.Kind, a.Owner, activityAmountText(a), a.TxID, a.BlockNum, a.Source, label)
	p.notifier.Kick()
	return nil
}

// EnqueueGap records that a block's contract receipts could not be read.
// Coverage gaps are not account alerts: they are written to the local log and
// exposed through the health check, never posted to the webhook. The method
// keeps its error-returning signature so callers can share the alert path.
func (p *Pipeline) EnqueueGap(num int64, hash string, txids, inferred []string, reason string) error {
	return p.EnqueueGapKeyed(fmt.Sprintf("receipt-gap:%d:%s", num, hash), num, hash, txids, inferred, reason)
}

// EnqueueGapKeyed is EnqueueGap with an explicit dedupe key, used to collapse a
// sustained backlog into one local notice instead of one log line per block.
func (p *Pipeline) EnqueueGapKeyed(key string, num int64, hash string, txids, inferred []string, reason string) error {
	p.gapMu.Lock()
	if _, ok := p.gapSeen[key]; ok {
		p.gapMu.Unlock()
		return nil
	}
	p.gapSeen[key] = struct{}{}
	p.gapMu.Unlock()

	p.log.Printf("监控覆盖缺口（仅本地日志，不推送 Webhook）:\n%s",
		formatReceiptGap(num, hash, txids, inferred, reason))
	return nil
}

// snapshot fetches the account name for the alert. A failed lookup must never
// suppress the alert; it is shown as unknown instead.
func (p *Pipeline) snapshot(a Activity) accountSnapshot {
	var snap accountSnapshot
	if p.accounts == nil {
		return snap
	}
	// Keep alert latency bounded even if the node HTTP API is degraded.
	timeout := 3 * time.Second
	if p.cfg.NodeTimeout() < timeout {
		timeout = p.cfg.NodeTimeout()
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	acc, err := p.accounts.Account(ctx, a.Owner)
	switch {
	case err == nil:
		snap.Name = acc.Name()
		if snap.Name == "" {
			snap.Name = "未设置"
		}
	case errors.Is(err, ErrAccountNotFound):
		snap.Name = "未激活"
	default:
		snap.Name = "查询失败"
		p.log.Printf("查询账户 %s 失败: %v", a.Owner, err)
	}
	return snap
}
