package main

import (
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func discardLogger() *log.Logger {
	return log.New(io.Discard, "", 0)
}

func TestNotifierRetriesUntilSuccess(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n < 3 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("slack down"))
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	cfg := defaultTestConfig(t)
	cfg.Slack.WebhookURL = srv.URL + "/services/SECRETTOKEN"
	s, err := OpenStore(stateFilePath(cfg), cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(tx *txState) error {
		tx.enqueue(Pending{Key: "k1", Text: "alert text", CreatedAt: time.Now().Unix(), NextAttempt: time.Now().Unix()})
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	n := NewNotifier(cfg, s, discardLogger())
	// Attempt 1 fails.
	n.flush(t.Context())
	if calls.Load() != 1 {
		t.Fatalf("expected 1 call, got %d", calls.Load())
	}
	st := s.Snapshot()
	if len(st.Outbox) != 1 || st.Outbox[0].Attempts != 1 {
		t.Fatalf("failed message must remain in outbox with attempts=1: %+v", st.Outbox)
	}
	// Force due immediately to test retry logic without waiting 5s backoff.
	_ = s.Update(func(tx *txState) error {
		tx.st.Outbox[0].NextAttempt = time.Now().Unix()
		return nil
	})
	n.flush(t.Context())
	_ = s.Update(func(tx *txState) error {
		tx.st.Outbox[0].NextAttempt = time.Now().Unix()
		return nil
	})
	n.flush(t.Context())

	if calls.Load() != 3 {
		t.Fatalf("expected 3 calls total, got %d", calls.Load())
	}
	if len(s.Snapshot().Outbox) != 0 {
		t.Fatal("outbox must be empty after successful delivery")
	}
}

func TestWebhookURLNeverLeakedInParseOrRequestErrors(t *testing.T) {
	secret := "T123/B456/SECRET_TOKEN_SHOULD_NEVER_APPEAR"
	// Invalid escape sequence inside URL path triggers url.Parse *url.Error.
	badURL := "https://hooks.slack.com/services/" + secret + "%zz"

	// 1. Config validation error must not contain secret.
	body := strings.Replace(validConfigJSON(), "https://hooks.slack.com/services/A/B/C", badURL, 1)
	_, err := LoadConfig(writeTempConfig(t, body))
	if err == nil {
		t.Fatal("expected config error for invalid escape in webhook URL")
	}
	if strings.Contains(err.Error(), "SECRET_TOKEN_SHOULD_NEVER_APPEAR") || strings.Contains(err.Error(), secret) {
		t.Fatalf("config error leaked webhook secret: %v", err)
	}

	// 2. SendWebhook errors must not contain secret either.
	err = SendWebhook(t.Context(), &http.Client{Timeout: time.Second}, badURL, map[string]string{"text": "x"})
	if err == nil {
		t.Fatal("expected SendWebhook error")
	}
	if strings.Contains(err.Error(), "SECRET_TOKEN_SHOULD_NEVER_APPEAR") || strings.Contains(err.Error(), secret) {
		t.Fatalf("SendWebhook error leaked webhook secret: %v", err)
	}
}

func TestNotifierPreservesOrderOnFirstFailure(t *testing.T) {
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "first-window") {
			got = append(got, "first")
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		got = append(got, "second")
		w.Write([]byte("ok"))
	}))
	defer srv.Close()

	cfg := defaultTestConfig(t)
	cfg.Slack.WebhookURL = srv.URL
	s, _ := OpenStore(stateFilePath(cfg), cfg, discardLogger())
	_ = s.Update(func(tx *txState) error {
		tx.enqueue(Pending{Key: "k1", Text: "first-window", NextAttempt: time.Now().Unix()})
		tx.enqueue(Pending{Key: "k2", Text: "second-window", NextAttempt: time.Now().Unix()})
		return nil
	})
	n := NewNotifier(cfg, s, discardLogger())
	n.flush(t.Context())
	if len(got) != 1 || got[0] != "first" {
		t.Fatalf("second alert must not overtake failed earlier alert: %v", got)
	}
}

func TestNotifierShutdownWaitsForInFlightDelivery(t *testing.T) {
	started := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		time.Sleep(200 * time.Millisecond)
		w.Write([]byte("ok"))
	}))
	defer srv.Close()

	cfg := defaultTestConfig(t)
	cfg.Slack.WebhookURL = srv.URL
	s, _ := OpenStore(stateFilePath(cfg), cfg, discardLogger())
	_ = s.Update(func(tx *txState) error {
		tx.enqueue(Pending{Key: "k1", Text: "in-flight", NextAttempt: time.Now().Unix()})
		return nil
	})
	n := NewNotifier(cfg, s, discardLogger())
	n.kick <- struct{}{}
	go n.Run(t.Context())

	<-started
	n.Shutdown(3 * time.Second)
	if len(s.Snapshot().Outbox) != 0 {
		t.Fatal("in-flight delivery and its outbox removal should complete during Shutdown")
	}
}

func TestSendWebhookRejectsSlackFailureAndScrubsSecret(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok": false, "error": "invalid_payload"}`))
	}))
	secretURL := srv.URL + "/services/T123/B456/SECRET_TOKEN"
	err := SendWebhook(t.Context(), srv.Client(), secretURL, map[string]string{"text": "hi"})
	if err == nil {
		t.Fatal("expected webhook rejection error")
	}
	if strings.Contains(err.Error(), "SECRET_TOKEN") || strings.Contains(err.Error(), secretURL) {
		t.Fatalf("webhook secret leaked in error: %v", err)
	}
	srv.Close()

	// Connection refused error must also scrub URL path (where Slack tokens live).
	err = SendWebhook(t.Context(), &http.Client{Timeout: 200 * time.Millisecond}, secretURL, map[string]string{"text": "hi"})
	if err == nil {
		t.Fatal("expected connection error")
	}
	if strings.Contains(err.Error(), "SECRET_TOKEN") {
		t.Fatalf("webhook secret leaked in transport error: %v", err)
	}
}
