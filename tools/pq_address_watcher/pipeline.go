package main

import (
	"log"
)

// Pipeline applies the watchlist, thresholds and notification dedupe to an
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

func (p *Pipeline) Handle(a Activity) {
	entry, ok := p.wl.Lookup(a.Owner)
	if !ok {
		return
	}
	a.Label = entry.Label

	notify, reason := shouldNotify(p.cfg, a)
	if !notify {
		// Below-threshold transfers are kept as a local record; a disabled
		// category stays completely silent to keep exchange wallets from
		// flooding the log.
		if reason == "below min_trx" {
			p.log.Printf("suppressed %s from %s (%s, amount=%s) tx=%s block=%d",
				a.Kind, a.Owner, reason, activityAmountText(a), a.TxID, a.BlockNum)
		}
		return
	}

	phoneText := ""
	if p.cfg.PhoneAlertURL != "" {
		phoneText = phoneAlertText(a)
	}
	if !p.store.EnqueueAlert(a, formatAlert(a), phoneText) {
		return
	}
	p.log.Printf("alert queued: %s from %s tx=%s block=%d source=%s",
		a.Kind, a.Owner, a.TxID, a.BlockNum, a.Source)
	p.notifier.Kick()
}
