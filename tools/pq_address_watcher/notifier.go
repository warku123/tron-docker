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
	"sync"
	"time"
)

// Notifier drains the durable outbox. A failed webhook call stays in the
// outbox and is retried with exponential backoff.
type Notifier struct {
	cfg       *Config
	store     *Store
	log       *log.Logger
	http      *http.Client
	kick      chan struct{}
	phoneKick chan struct{}
}

func NewNotifier(cfg *Config, store *Store, logger *log.Logger) *Notifier {
	return &Notifier{
		cfg:       cfg,
		store:     store,
		log:       logger,
		http:      &http.Client{Timeout: cfg.WebhookTimeout()},
		phoneKick: make(chan struct{}, 1),
		kick:      make(chan struct{}, 1),
	}
}

func (n *Notifier) Kick() {
	select {
	case n.kick <- struct{}{}:
	default:
	}
	select {
	case n.phoneKick <- struct{}{}:
	default:
	}
}

func (n *Notifier) Run(ctx context.Context) {
	if n.cfg.PhoneAlertURL != "" {
		go n.runChannel(ctx, true, n.phoneKick)
	}
	n.runChannel(ctx, false, n.kick)
}

func (n *Notifier) runChannel(ctx context.Context, phone bool, kick <-chan struct{}) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-kick:
		}
		n.flushChannel(ctx, phone)
	}
}

func (n *Notifier) Flush(ctx context.Context) {
	var wg sync.WaitGroup
	if n.cfg.PhoneAlertURL != "" {
		wg.Go(func() { n.flushChannel(ctx, true) })
	}
	n.flushChannel(ctx, false)
	wg.Wait()
}

func (n *Notifier) flushChannel(ctx context.Context, phone bool) {
	for _, p := range n.store.dueChannel(time.Now().Unix(), 20, phone) {
		if ctx.Err() != nil {
			return
		}
		if err := n.deliver(ctx, p); err != nil {
			n.log.Printf("webhook delivery failed for %s (phone=%t attempt %d): %v", p.Key, p.Phone, p.Attempts+1, err)
			n.store.Complete(p.ID, err)
			continue
		}
		n.store.Complete(p.ID, nil)
	}
}

func (n *Notifier) deliver(ctx context.Context, p Pending) error {
	if p.Phone {
		return n.postJSON(ctx, n.cfg.PhoneAlertURL, map[string]string{"message": p.PhoneText})
	}
	return n.postJSON(ctx, n.cfg.WebhookURL, map[string]string{"text": p.Text})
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
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("webhook HTTP %d", resp.StatusCode)
	}
	const maxResponse = 64 << 10
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil || len(data) > maxResponse {
		return errors.New("invalid webhook response size or read failure")
	}
	data = bytes.TrimSpace(data)
	// Plain Slack "ok", empty HTTP 204, and legacy non-JSON acknowledgements.
	if len(data) > 0 && data[0] == '{' {
		var reply struct {
			OK      *bool `json:"ok"`
			Success *bool `json:"success"`
		}
		if json.Unmarshal(data, &reply) != nil {
			return errors.New("malformed webhook acknowledgement")
		}
		if (reply.OK != nil && !*reply.OK) || (reply.Success != nil && !*reply.Success) {
			return errors.New("webhook rejected payload")
		}
	}
	return nil
}
