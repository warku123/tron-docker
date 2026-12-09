package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"
)

// AccountReader is implemented by TRONClient. It is an interface so alert
// formatting can be tested without a node.
type AccountReader interface {
	Account(ctx context.Context, addr string) (*AccountInfo, error)
	USDTBalance(ctx context.Context, owner, contract string) (int64, error)
}

// accountSnapshot is the account context attached to one alert.
type accountSnapshot struct {
	Name         string
	AccountKnown bool
	TRXSun       int64
	TRXKnown     bool
	USDTRaw      int64
	USDTKnown    bool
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
}

func NewPipeline(cfg *Config, wl *Watchlist, store *Store, notifier *Notifier, accounts AccountReader, logger *log.Logger) *Pipeline {
	return &Pipeline{cfg: cfg, wl: wl, store: store, notifier: notifier, accounts: accounts, log: logger}
}

// Handle returns an error when the alert could not be written to the durable
// outbox. Callers must not treat the block as processed in that case.
func (p *Pipeline) Handle(a Activity) error {
	entry, ok := p.wl.Lookup(a.Owner)
	if !ok {
		return nil
	}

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
	if !shouldNotify(a, entry) {
		return nil
	}

	snapshot := p.snapshot(a)
	phoneText := ""
	if p.cfg.PhoneAlertURL != "" {
		phoneText = phoneAlertText(a)
	}
	queued, err := p.store.EnqueueAlert(a, formatAlert(a, snapshot), phoneText)
	if err != nil {
		return fmt.Errorf("persist alert for tx %s: %w", a.TxID, err)
	}
	if !queued {
		return nil
	}
	p.log.Printf("告警已入队: %s，地址 %s，金额=%s，tx=%s block=%d source=%s",
		a.Kind, a.Owner, activityAmountText(a), a.TxID, a.BlockNum, a.Source)
	p.notifier.Kick()
	return nil
}

// snapshot fetches the account name and the relevant remaining balance. A
// failed lookup must never suppress the alert; it is shown as unknown instead.
func (p *Pipeline) snapshot(a Activity) accountSnapshot {
	var snap accountSnapshot
	if p.accounts == nil {
		return snap
	}
	// Keep the alert latency bounded even if the node HTTP API is degraded.
	timeout := 3 * time.Second
	if p.cfg.NodeTimeout() < timeout {
		timeout = p.cfg.NodeTimeout()
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	acc, err := p.accounts.Account(ctx, a.Owner)
	switch {
	case err == nil:
		snap.AccountKnown = true
		snap.TRXKnown = true
		snap.TRXSun = acc.Balance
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

	if a.Kind == KindUSDTTransfer || a.Kind == KindPermissionUpdate {
		raw, err := p.accounts.USDTBalance(ctx, a.Owner, p.cfg.USDTContract)
		if err != nil {
			p.log.Printf("查询地址 %s 的 USDT 余额失败: %v", a.Owner, err)
		} else {
			snap.USDTRaw = raw
			snap.USDTKnown = true
		}
	}
	return snap
}
