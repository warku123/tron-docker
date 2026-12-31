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

type Notifier struct {
	cfg      *Config
	store    *Store
	log      *log.Logger
	http     *http.Client
	kick     chan struct{}
	stopCh   chan struct{}
	doneCh   chan struct{}
	stopOnce sync.Once
}

func NewNotifier(cfg *Config, store *Store, logger *log.Logger) *Notifier {
	return &Notifier{
		cfg:    cfg,
		store:  store,
		log:    logger,
		http:   &http.Client{Timeout: cfg.WebhookTimeout()},
		kick:   make(chan struct{}, 1),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
}

func (n *Notifier) Kick() {
	select {
	case n.kick <- struct{}{}:
	default:
	}
}

func (n *Notifier) Run(ctx context.Context) {
	defer close(n.doneCh)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-n.stopCh:
			return
		case <-ticker.C:
		case <-n.kick:
		}
		n.flush(ctx)
	}
}

// Shutdown stops picking up new deliveries and waits up to timeout for an
// in-flight delivery and its outbox persistence to finish.
func (n *Notifier) Shutdown(timeout time.Duration) {
	n.stopOnce.Do(func() { close(n.stopCh) })
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-n.doneCh:
	case <-timer.C:
	}
}

func (n *Notifier) flush(ctx context.Context) {
	for _, p := range n.store.Due(time.Now().Unix(), 20) {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-n.stopCh:
			return
		default:
		}
		if err := n.deliver(ctx, p); err != nil {
			// Only pool net-outflow alerts (and corrections) live in this
			// outbox. Operational errors never reach this queue. Stop on the
			// first failure so chronological window alerts stay in order.
			n.log.Printf("webhook delivery failed for %s (attempt %d): %v", p.Key, p.Attempts+1, err)
			n.store.Complete(p.ID, err)
			return
		}
		n.log.Printf("alert delivered: %s", p.Key)
		n.store.Complete(p.ID, nil)
	}
}

func (n *Notifier) deliver(ctx context.Context, p Pending) error {
	return SendWebhook(ctx, n.http, n.cfg.Slack.WebhookURL, map[string]string{"text": p.Text})
}

// SendWebhook posts one JSON payload to Slack and treats 2xx with no explicit
// receiver-side failure as success. Webhook URL secrets are never included in
// returned errors.
func SendWebhook(ctx context.Context, client *http.Client, endpoint string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return safeURLError(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return safeURLError(err)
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

// safeURLError strips *url.Error.URL because webhook secrets live in the URL path.
func safeURLError(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		if urlErr.Err != nil {
			return fmt.Errorf("%s: %v", urlErr.Op, urlErr.Err)
		}
		return errors.New(urlErr.Op)
	}
	return err
}
