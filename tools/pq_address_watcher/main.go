package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

func main() {
	configPath := flag.String("config", "config.json", "path to the JSON config file")
	watchlistPath := flag.String("watchlist", "watchlist.csv", "path to the address watchlist")
	health := flag.Bool("health", false, "check local progress and exit")
	ping := flag.Bool("ping-webhook", false, "send a TEST message to the configured webhook and exit")
	flag.Parse()

	if *health {
		os.Exit(runHealth(*configPath, *watchlistPath))
	}

	cfg, err := LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	if *ping {
		wl, err := LoadWatchlist(*watchlistPath)
		if err != nil {
			log.Fatalf("watchlist error: %v", err)
		}
		os.Exit(runPingWebhook(cfg, wl))
	}

	logger, closeLog := setupLogging(cfg.LogDir)
	defer closeLog()

	wl, err := LoadWatchlist(*watchlistPath)
	if err != nil {
		logger.Fatalf("watchlist error: %v", err)
	}
	store, err := OpenStore(filepath.Join(cfg.StateDir, "state.json"), logger)
	if err != nil {
		logger.Fatalf("state error: %v", err)
	}
	if err := store.SetWatchlist(wl.Version(), wl.Len()); err != nil {
		logger.Printf("persist watchlist version: %v", err)
	}

	notifier := NewNotifier(cfg, store, logger)
	client := NewTRONClient(cfg.NodeHTTP, cfg.NodeTimeout())
	pipe := NewPipeline(cfg, wl, store, notifier, client, logger)
	scanner := NewScanner(cfg, client, client, wl, store, pipe, logger)
	receipts := NewReceiptWorker(cfg, client, wl, store, pipe, logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go notifier.Run(ctx)
	go receipts.Run(ctx)
	if cfg.ZMQEndpoint != "" {
		subscriber := NewRealtimeSubscriber(cfg, wl, store, pipe, logger)
		go subscriber.Run(ctx)
	} else {
		logger.Printf("zmq_endpoint is empty; relying on block scanning only")
	}

	logger.Printf("starting: node=%s watchlist=%d addresses version=%s usdt_contract=%s zmq=%s",
		cfg.NodeHTTP, wl.Len(), wl.Version(), cfg.USDTContract, orDisabled(cfg.ZMQEndpoint))
	scanner.Run(ctx)
	logger.Printf("stopped")
}

func orDisabled(s string) string {
	if s == "" {
		return "disabled"
	}
	return s
}

// runPingWebhook sends a clearly marked TEST message through the same delivery
// path used for real alerts. It does not touch state or the outbox.
func runPingWebhook(cfg *Config, wl *Watchlist) int {
	text := fmt.Sprintf(":test_tube: *仅测试 — pq-address-watcher 连通性检查*\n"+
		"> 名单: %d 个地址（版本 %s）\n"+
		"> 节点: %s\n"+
		"> 报警规则: 每个地址自己的 TRX/USDT 阈值，权限变更、USDT 授权及标记沉睡账户的主动交易\n"+
		"> 本消息不代表账户活动，仅验证 Webhook 投递。",
		wl.Len(), wl.Version(), cfg.NodeHTTP)

	client := &http.Client{Timeout: cfg.WebhookTimeout()}
	err := SendWebhook(context.Background(), client, cfg.WebhookURL, map[string]string{"text": text})

	result := map[string]any{
		"ok":                  err == nil,
		"watchlist_addresses": wl.Len(),
		"watchlist_version":   wl.Version(),
	}
	if err != nil {
		result["error"] = err.Error()
	}
	_ = json.NewEncoder(os.Stdout).Encode(result)
	if err != nil {
		return 1
	}
	return 0
}

func setupLogging(dir string) (*log.Logger, func()) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "cannot create log directory %s: %v\n", dir, err)
		return log.New(os.Stdout, "", log.LstdFlags), func() {}
	}
	file, err := os.OpenFile(filepath.Join(dir, "pq_address_watcher.log"),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot open log file: %v\n", err)
		return log.New(os.Stdout, "", log.LstdFlags), func() {}
	}
	logger := log.New(io.MultiWriter(os.Stdout, file), "", log.LstdFlags|log.LUTC)
	return logger, func() { _ = file.Close() }
}

// runHealth inspects the persisted state without contacting the node. It is
// meant for a Docker healthcheck: alerts can be silent, the watcher cannot.
func runHealth(configPath, watchlistPath string) int {
	fail := func(format string, args ...any) int {
		out := map[string]any{"ok": false, "error": fmt.Sprintf(format, args...)}
		_ = json.NewEncoder(os.Stdout).Encode(out)
		return 1
	}

	cfg, err := LoadConfig(configPath)
	if err != nil {
		return fail("config: %v", err)
	}
	wl, err := LoadWatchlist(watchlistPath)
	if err != nil {
		return fail("watchlist: %v", err)
	}
	store, err := OpenStore(filepath.Join(cfg.StateDir, "state.json"), log.New(io.Discard, "", 0))
	if err != nil {
		return fail("state: %v", err)
	}

	st := store.Snapshot()
	pending, oldest := store.Stats()
	receiptPending, receiptOldest := store.ReceiptStats()
	now := time.Now().Unix()
	lastScan := st.LastScanAt
	if lastScan == 0 {
		lastScan = st.UpdatedAt
	}
	stateAge := now - lastScan
	maxAge := int64(90)
	if 30*cfg.PollIntervalSeconds > int(maxAge) {
		maxAge = int64(30 * cfg.PollIntervalSeconds)
	}
	lag := int64(0)
	if st.HeadBlockNum > 0 && st.LastBlockNum > 0 {
		lag = st.HeadBlockNum - st.LastBlockNum
	}

	// A healthy watcher has a recent cursor update, a small lag and no
	// long-stuck outbox or receipt backlog. The state file's UpdatedAt is
	// deliberately not used: webhook retries also touch it.
	headAge, scanAge := blockAges(st, now)
	// An idle watcher may be sleeping for one configured poll interval.
	ok := st.LastBlockNum > 0 && stateAge <= maxAge && lag >= 0 && lag <= 120 &&
		st.IncidentSince == 0 && headAge <= staleHeadSeconds+int64(cfg.PollIntervalSeconds) && scanAge <= staleScanSeconds+int64(cfg.PollIntervalSeconds)
	phonePending := 0
	for _, p := range st.Outbox {
		if p.Phone {
			phonePending++
		}
	}
	if pending > 0 && oldest > 0 && now-oldest > 600 {
		ok = false
	}
	if receiptPending > 0 && receiptOldest > 0 && now-receiptOldest > 900 {
		ok = false
	}

	out := map[string]any{
		"ok":                     ok,
		"last_block":             st.LastBlockNum,
		"head_block":             st.HeadBlockNum,
		"lag_blocks":             lag,
		"last_scan_age_seconds":  stateAge,
		"head_age_seconds":       headAge,
		"scan_age_seconds":       scanAge,
		"incident_since":         st.IncidentSince,
		"phone_pending":          phonePending,
		"outbox":                 pending,
		"oldest_outbox_age_s":    oldestAge(now, oldest),
		"receipt_backlog":        receiptPending,
		"oldest_receipt_age_s":   oldestAge(now, receiptOldest),
		"watchlist_addresses":    st.WatchlistCount,
		"watchlist_version":      st.WatchlistVersion,
		"watchlist_file_version": wl.Version(),
		"watchlist_file_count":   wl.Len(),
		"watchlist_reload_pending": st.WatchlistVersion != "" &&
			st.WatchlistVersion != wl.Version(),
	}
	_ = json.NewEncoder(os.Stdout).Encode(out)
	if ok {
		return 0
	}
	return 1
}

func oldestAge(now, oldest int64) int64 {
	if oldest == 0 {
		return 0
	}
	return now - oldest
}
