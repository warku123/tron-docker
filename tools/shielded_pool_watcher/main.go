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
	_ "time/tzdata"
)

func main() {
	configPath := flag.String("config", "config.json", "path to the JSON config file")
	health := flag.Bool("health", false, "check persisted local state and exit without contacting node or Slack")
	ping := flag.Bool("ping-webhook", false, "send an explicit TEST message to the configured webhook and exit")
	flag.Parse()

	if *health {
		os.Exit(runHealth(*configPath))
	}

	cfg, err := LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	if *ping {
		os.Exit(runPingWebhook(cfg))
	}

	logger, closeLog := setupLogging(cfg.LogDir)
	defer closeLog()

	store, err := OpenStore(stateFilePath(cfg), cfg, logger)
	if err != nil {
		logger.Fatalf("state error: %v", err)
	}
	if st := store.Snapshot(); st.Started {
		logger.Printf("resuming from persisted state: block=%d last_settled_hour=%d last_settled_day=%d",
			st.LastBlockNum, st.LastSettledHour, st.LastSettledDay)
	}

	client := NewTRONClient(cfg.Node.URL, cfg.NodeTimeout())
	notifier := NewNotifier(cfg, store, logger)
	scanner := NewScanner(cfg, client, store, notifier, logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logStartupSummary(logger, cfg)
	// Notifier uses its own context so SIGTERM first stops scanning, then lets
	// an in-flight webhook delivery finish and persist its outbox removal
	// (bounded by Shutdown's timeout) before cancelling it.
	notifyCtx, cancelNotify := context.WithCancel(context.Background())
	defer cancelNotify()
	go notifier.Run(notifyCtx)
	scanner.Run(ctx)
	notifier.Shutdown(cfg.WebhookTimeout() + 3*time.Second)
	logger.Printf("stopped")
}

func writeHealthResult(out map[string]any, ok bool) int {
	_ = json.NewEncoder(os.Stdout).Encode(out)
	if ok {
		return 0
	}
	return 1
}

// runPingWebhook sends a clearly marked TEST message only when an operator
// explicitly passes -ping-webhook. It never touches scan state or the outbox.
func runPingWebhook(cfg *Config) int {
	text := fmt.Sprintf(":test_tube: *仅测试 — shielded-pool-watcher 连通性检查*\n"+
		"> 资金池: %s\n"+
		"> 节点: %s\n"+
		"> 规则: 1h / 24h 整点净流出告警\n"+
		"> 本消息不代表资金池异常，仅验证 Webhook 投递。",
		cfg.Pool.Address, cfg.Node.URL)
	err := SendWebhook(context.Background(), &http.Client{Timeout: cfg.WebhookTimeout()}, cfg.Slack.WebhookURL, map[string]string{"text": text})
	result := map[string]any{"ok": err == nil}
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
	file, err := os.OpenFile(filepath.Join(dir, "shielded_pool_watcher.log"),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot open log file: %v\n", err)
		return log.New(os.Stdout, "", log.LstdFlags), func() {}
	}
	logger := log.New(io.MultiWriter(os.Stdout, file), "", log.LstdFlags|log.LUTC)
	return logger, func() { _ = file.Close() }
}
