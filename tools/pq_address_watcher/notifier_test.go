package main

import (
	"context"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func testNotifierConfig(webhook, phone string) *Config {
	return &Config{
		WebhookURL:          webhook,
		PhoneAlertURL:       phone,
		USDTContract:        DefaultUSDTContract,
		PollIntervalSeconds: 1,
		WebhookTimeoutSecs:  5,
		StateDir:            "data",
		LogDir:              "logs",
	}
}

func TestNotifierDeliversAndClearsPending(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	store := testStore(t)
	if _, err := store.EnqueueAlert(Activity{Key: "k", TxID: "tx", BlockNum: 1, BlockHash: "h"}, "text", ""); err != nil {
		t.Fatal(err)
	}
	n := NewNotifier(testNotifierConfig(srv.URL, ""), store, log.New(io.Discard, "", 0))

	n.Flush(context.Background())

	if pending, _ := store.Stats(); pending != 0 {
		t.Fatalf("pending = %d, want 0", pending)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("webhook calls = %d, want 1", got)
	}
}

func TestNotifierKeepsPendingOnFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()

	store := testStore(t)
	if _, err := store.EnqueueAlert(Activity{Key: "k", TxID: "tx", BlockNum: 1, BlockHash: "h"}, "text", ""); err != nil {
		t.Fatal(err)
	}
	n := NewNotifier(testNotifierConfig(srv.URL, ""), store, log.New(io.Discard, "", 0))

	n.Flush(context.Background())

	st := store.Snapshot()
	if len(st.Outbox) != 1 {
		t.Fatalf("outbox = %d, want 1", len(st.Outbox))
	}
	if st.Outbox[0].Attempts != 1 || st.Outbox[0].NextAttempt == 0 {
		t.Fatalf("unexpected retry state: %+v", st.Outbox[0])
	}
}

func TestNotifierPhoneFailureDoesNotBlockSlack(t *testing.T) {
	slack := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	defer slack.Close()
	phone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "no route", http.StatusBadGateway)
	}))
	defer phone.Close()

	store := testStore(t)
	if _, err := store.EnqueueAlert(Activity{Key: "k", TxID: "tx", BlockNum: 1, BlockHash: "h"}, "text", "phone text"); err != nil {
		t.Fatal(err)
	}
	n := NewNotifier(testNotifierConfig(slack.URL, phone.URL), store, log.New(io.Discard, "", 0))

	n.Flush(context.Background())

	if pending := store.Snapshot().Outbox; len(pending) != 1 || !pending[0].Phone || pending[0].Attempts != 1 {
		t.Fatalf("only phone should be retrying: %+v", pending)
	}
}

func TestNotifierRejectsReceiverErrorPayload(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok": false,"error":"invalid_payload"}`))
	}))
	defer srv.Close()

	store := testStore(t)
	if _, err := store.EnqueueAlert(Activity{Key: "k", TxID: "tx", BlockNum: 1, BlockHash: "h"}, "text", ""); err != nil {
		t.Fatal(err)
	}
	n := NewNotifier(testNotifierConfig(srv.URL, ""), store, log.New(io.Discard, "", 0))

	n.Flush(context.Background())

	if pending, _ := store.Stats(); pending != 1 {
		t.Fatalf("pending = %d, want the notification to stay queued", pending)
	}
}

func TestSendWebhookErrorDoesNotLeakURL(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	hookURL := srv.URL + "/secret-hook-path"
	srv.Close()

	client := &http.Client{Timeout: time.Second}
	err := SendWebhook(context.Background(), client, hookURL, map[string]string{"text": "x"})
	if err == nil {
		t.Fatal("expected a connection error")
	}
	for _, secret := range []string{"secret-hook-path", "http://", "https://"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("webhook error leaked the URL: %v", err)
		}
	}
}

func TestIndependentDestinationsAfterRestart(t *testing.T) {
	for _, failPhone := range []bool{true, false} {
		var slackCalls, phoneCalls atomic.Int32
		receiver := func(calls *atomic.Int32, fail bool) *httptest.Server {
			return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 && fail {
					_, _ = w.Write([]byte(`{ "ok" : false }`))
					return
				}
				_, _ = w.Write([]byte("ok"))
			}))
		}
		slack := receiver(&slackCalls, !failPhone)
		phone := receiver(&phoneCalls, failPhone)
		cfg := testNotifierConfig(slack.URL, phone.URL)
		store := testStore(t)
		if _, err := store.EnqueueAlert(Activity{Key: "id"}, "alert", "call"); err != nil {
			t.Fatal(err)
		}
		if _, err := store.EnqueueCorrection("id", "correction", "correct call"); err != nil {
			t.Fatal(err)
		}
		n := NewNotifier(cfg, store, store.log)
		n.Flush(context.Background())
		store = reopenStore(t, store)
		n = NewNotifier(cfg, store, store.log)
		n.Flush(context.Background())
		st := store.Snapshot()
		if len(st.Outbox) != 2 || st.Outbox[0].Phone != failPhone || st.Outbox[1].Phone != failPhone || st.Outbox[0].Attempts != 1 {
			t.Fatal("incorrect independent ordering")
		}
		store.st.Outbox[0].NextAttempt = 0
		n.Flush(context.Background())
		n.Flush(context.Background())
		if n, _ := store.Stats(); n != 0 {
			t.Fatal("deliveries not cleared")
		}
		if failPhone && (phoneCalls.Load() != 3 || slackCalls.Load() != 2) || !failPhone && (phoneCalls.Load() != 2 || slackCalls.Load() != 3) {
			t.Fatal("successful channel repeated")
		}
		slack.Close()
		phone.Close()
	}
}

func TestLegacyCombinedOutbox(t *testing.T) {
	s := testStore(t)
	s.st.Outbox = []Pending{{ID: "legacy", Key: "tx", Text: "slack", PhoneText: "call", Attempts: 2}}
	if err := s.saveAlertsLocked(); err != nil {
		t.Fatal(err)
	}
	st := reopenStore(t, s).Snapshot()
	if len(st.Outbox) != 2 || st.Outbox[0].Attempts != 2 || !st.Outbox[1].Phone || st.Outbox[1].Attempts != 0 || st.Outbox[1].PhoneText != "call" {
		t.Fatal("legacy retry migration failed")
	}
}
