package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

func main() {
	configPath := flag.String("config", "config.json", "path to the JSON config file")
	watchlistPath := flag.String("watchlist", "watchlist.txt", "path to the address watchlist")
	health := flag.Bool("health", false, "check local progress and exit")
	flag.Parse()

	if *health {
		os.Exit(runHealth(*configPath, *watchlistPath))
	}

	cfg, err := LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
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

	notifier := NewNotifier(cfg, store, logger)
	pipe := NewPipeline(cfg, wl, store, notifier, logger)
	client := NewTRONClient(cfg.NodeHTTP, 15*time.Second)
	scanner := NewScanner(cfg, client, wl, store, pipe, logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go notifier.Run(ctx)
	if cfg.ZMQEndpoint != "" {
		subscriber := NewRealtimeSubscriber(cfg, wl, store, pipe, logger)
		go subscriber.Run(ctx)
	} else {
		logger.Printf("zmq_endpoint is empty; relying on block scanning only")
	}

	logger.Printf("starting: node=%s watchlist=%d addresses version=%s min_trx=%s TRX zmq=%s",
		cfg.NodeHTTP, wl.Len(), wl.Version(), cfg.MinTRX, orDisabled(cfg.ZMQEndpoint))
	scanner.Run(ctx)
	logger.Printf("stopped")
}

func orDisabled(s string) string {
	if s == "" {
		return "disabled"
	}
	return s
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
	now := time.Now().Unix()
	stateAge := now - st.UpdatedAt
	maxAge := int64(90)
	if 30*cfg.PollIntervalSeconds > int(maxAge) {
		maxAge = int64(30 * cfg.PollIntervalSeconds)
	}

	ok := st.LastBlockNum > 0 && stateAge <= maxAge
	if pending > 0 && oldest > 0 && now-oldest > 600 {
		ok = false
	}

	out := map[string]any{
		"ok":                  ok,
		"last_block":          st.LastBlockNum,
		"state_age_seconds":   stateAge,
		"outbox":              pending,
		"oldest_outbox_age_s": oldestAge(now, oldest),
		"watchlist_addresses": wl.Len(),
		"watchlist_version":   wl.Version(),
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
