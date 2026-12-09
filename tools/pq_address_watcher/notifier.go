package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Notifier drains the durable outbox. A failed webhook call stays in the
// outbox and is retried with exponential backoff.
type Notifier struct {
	cfg   *Config
	store *Store
	log   *log.Logger
	http  *http.Client
	kick  chan struct{}
}

func NewNotifier(cfg *Config, store *Store, logger *log.Logger) *Notifier {
	return &Notifier{
		cfg:   cfg,
		store: store,
		log:   logger,
		http:  &http.Client{Timeout: cfg.WebhookTimeout()},
		kick:  make(chan struct{}, 1),
	}
}

func (n *Notifier) Kick() {
	select {
	case n.kick <- struct{}{}:
	default:
	}
}

func (n *Notifier) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-n.kick:
		}
		n.Flush(ctx)
	}
}

func (n *Notifier) Flush(ctx context.Context) {
	for _, p := range n.store.Due(time.Now().Unix(), 20) {
		if ctx.Err() != nil {
			return
		}
		if err := n.deliver(ctx, p); err != nil {
			n.log.Printf("webhook delivery failed for %s (attempt %d): %v", p.Key, p.Attempts+1, err)
			n.store.Complete(p.ID, err)
			continue
		}
		n.store.Complete(p.ID, nil)
	}
}

func (n *Notifier) deliver(ctx context.Context, p Pending) error {
	if err := n.postJSON(ctx, n.cfg.WebhookURL, map[string]string{"text": p.Text}); err != nil {
		return err
	}
	if p.PhoneText != "" && n.cfg.PhoneAlertURL != "" {
		if err := n.postJSON(ctx, n.cfg.PhoneAlertURL, map[string]string{"message": p.PhoneText}); err != nil {
			// Phone escalation is best effort and never blocks the Slack alert.
			n.log.Printf("phone alert failed for %s: %v", p.Key, err)
		}
	}
	return nil
}

func (n *Notifier) postJSON(ctx context.Context, url string, payload any) error {
	return SendWebhook(ctx, n.http, url, payload)
}

// SendWebhook posts one JSON payload and treats any 2xx without an explicit
// receiver-side failure as success.
func SendWebhook(ctx context.Context, client *http.Client, endpoint string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		// net/http wraps the full URL (including the webhook secret) in
		// *url.Error. Keep the operation and the underlying cause only.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			return fmt.Errorf("%s: %w", urlErr.Op, urlErr.Err)
		}
		return err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, truncate(string(respBody), 200))
	}
	if strings.Contains(string(respBody), `"ok":false`) {
		return fmt.Errorf("receiver rejected the payload: %s", truncate(string(respBody), 200))
	}
	return nil
}
