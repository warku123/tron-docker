package main

import (
	"os"
	"testing"
)

// TestSendTestMessageToWebhook is opt-in because it writes a real message to
// the configured Slack channel. Normal `go test ./...` runs skip it.
//
// Run it explicitly with:
//
//	PQW_LIVE_WEBHOOK=1 go test -run TestSendTestMessageToWebhook -v
func TestSendTestMessageToWebhook(t *testing.T) {
	if os.Getenv("PQW_LIVE_WEBHOOK") != "1" {
		t.Skip("set PQW_LIVE_WEBHOOK=1 to send a real test message")
	}

	cfg, err := LoadConfig("config.json")
	if err != nil {
		t.Fatalf("load config.json: %v", err)
	}
	wl, err := LoadWatchlist("watchlist.csv")
	if err != nil {
		t.Fatalf("load watchlist.csv: %v", err)
	}
	if code := runPingWebhook(cfg, wl); code != 0 {
		t.Fatalf("webhook test failed with exit code %d", code)
	}
	t.Logf("test message delivered for %d watchlist addresses (version %s)",
		wl.Len(), wl.Version())
}
