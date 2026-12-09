package main

import (
	"fmt"
	"log"
)

// Pipeline applies the watchlist thresholds and notification dedupe to an
// activity found by either the realtime subscriber or the block scanner.
type Pipeline struct {
	cfg      *Config
	wl       *Watchlist
	store    *Store
	notifier *Notifier
	log      *log.Logger
}

func NewPipeline(cfg *Config, wl *Watchlist, store *Store, notifier *Notifier, logger *log.Logger) *Pipeline {
	return &Pipeline{cfg: cfg, wl: wl, store: store, notifier: notifier, log: logger}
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
			p.log.Printf("suppressed %s from %s (below min_trx=%s, amount=%s) tx=%s block=%d",
				a.Kind, a.Owner, formatTRX(entry.MinTRXSun), activityAmountText(a), a.TxID, a.BlockNum)
			return nil
		}
	case KindUSDTTransfer:
		if a.AmountUSDT < entry.MinUSDTRaw {
			p.log.Printf("suppressed %s from %s (below min_usdt=%s, amount=%s) tx=%s block=%d",
				a.Kind, a.Owner, formatUSDT(entry.MinUSDTRaw), activityAmountText(a), a.TxID, a.BlockNum)
			return nil
		}
	}
	if !shouldNotify(a, entry) {
		return nil
	}

	phoneText := ""
	if p.cfg.PhoneAlertURL != "" {
		phoneText = phoneAlertText(a)
	}
	queued, err := p.store.EnqueueAlert(a, formatAlert(a), phoneText)
	if err != nil {
		return fmt.Errorf("persist alert for tx %s: %w", a.TxID, err)
	}
	if !queued {
		return nil
	}
	p.log.Printf("alert queued: %s from %s amount=%s tx=%s block=%d source=%s",
		a.Kind, a.Owner, activityAmountText(a), a.TxID, a.BlockNum, a.Source)
	p.notifier.Kick()
	return nil
}
