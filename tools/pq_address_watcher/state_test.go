package main

import (
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	s, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestStoreDeduplicatesByKey(t *testing.T) {
	s := testStore(t)
	a := Activity{Key: "tx:0:hash", TxID: "tx", BlockNum: 1, BlockHash: "hash", Owner: "T", Kind: KindTRXTransfer}
	queued, err := s.EnqueueAlert(a, "text", "")
	if err != nil || !queued {
		t.Fatalf("first alert should be queued (queued=%v err=%v)", queued, err)
	}
	queued, err = s.EnqueueAlert(a, "text", "")
	if err != nil || queued {
		t.Fatalf("duplicate alert should be suppressed (queued=%v err=%v)", queued, err)
	}
	pending, _ := s.Stats()
	if pending != 1 {
		t.Fatalf("pending = %d, want 1", pending)
	}
}

func TestStoreCorrectionOnlyOnce(t *testing.T) {
	s := testStore(t)
	a := Activity{Key: "tx:0:hash", TxID: "tx", BlockNum: 9, BlockHash: "hash"}
	if _, err := s.EnqueueAlert(a, "text", ""); err != nil {
		t.Fatal(err)
	}
	queued, err := s.EnqueueCorrection(a.Key, "correction", "")
	if err != nil || !queued {
		t.Fatalf("first correction should be queued (queued=%v err=%v)", queued, err)
	}
	queued, err = s.EnqueueCorrection(a.Key, "correction", "")
	if err != nil || queued {
		t.Fatalf("second correction should be suppressed (queued=%v err=%v)", queued, err)
	}
	if !s.NotifiedInRange(9, 9)[0].Corrected {
		t.Fatal("record should be marked corrected")
	}
}

func TestStoreRetryBackoff(t *testing.T) {
	s := testStore(t)
	a := Activity{Key: "tx:0:hash", TxID: "tx", BlockNum: 1, BlockHash: "hash"}
	if _, err := s.EnqueueAlert(a, "text", ""); err != nil {
		t.Fatal(err)
	}
	p := s.Due(time.Now().Unix(), 1)
	if len(p) != 1 {
		t.Fatal("expected one due notification")
	}
	s.Complete(p[0].ID, io.ErrUnexpectedEOF)
	if got := s.Due(time.Now().Unix(), 1); len(got) != 0 {
		t.Fatal("failed notification should be delayed")
	}
	got := s.Due(time.Now().Add(10*time.Second).Unix(), 1)
	if len(got) != 1 || got[0].Attempts != 1 {
		t.Fatal("retry should become due after the backoff")
	}
	s.Complete(got[0].ID, nil)
	if pending, _ := s.Stats(); pending != 0 {
		t.Fatalf("pending = %d, want 0", pending)
	}
}

func TestStorePersistsAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	logger := log.New(io.Discard, "", 0)
	s, err := OpenStore(path, logger)
	if err != nil {
		t.Fatal(err)
	}
	a := Activity{Key: "tx:0:hash", TxID: "tx", BlockNum: 3, BlockHash: "hash"}
	if _, err := s.EnqueueAlert(a, "text", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.SetCursor(3, "hash", []BlockRef{{Num: 3, Hash: "hash"}}, 5); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenStore(path, logger)
	if err != nil {
		t.Fatal(err)
	}
	num, hash, recent := reopened.Cursor()
	if num != 3 || hash != "hash" || len(recent) != 1 {
		t.Fatalf("cursor not restored: %d %s %v", num, hash, recent)
	}
	st := reopened.Snapshot()
	if st.HeadBlockNum != 5 || st.LastScanAt == 0 {
		t.Fatalf("progress not restored: %+v", st)
	}
	if queued, err := reopened.EnqueueAlert(a, "text", ""); err != nil || queued {
		t.Fatalf("dedupe index was not restored (queued=%v err=%v)", queued, err)
	}
}

func TestStoreWritesProgressSeparately(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	s, err := OpenStore(path, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetCursor(7, "hash", []BlockRef{{Num: 7, Hash: "hash"}}, 9); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "progress.json")); err != nil {
		t.Fatalf("progress file missing: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("alert state should not be written for a cursor update, got err=%v", err)
	}
}

func TestStoreRollsBackWhenAlertCannotBePersisted(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	s, err := OpenStore(path, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	// Make the alert file unwritable without relying on user permissions:
	// rename(2) of a file over a non-empty directory fails even for root.
	if err := os.MkdirAll(filepath.Join(path, "blocker"), 0o755); err != nil {
		t.Fatal(err)
	}

	queued, err := s.EnqueueAlert(Activity{
		Key: "tx:0:hash", TxID: "tx", BlockNum: 1, BlockHash: "hash",
		Owner: testAddrA, Kind: KindTRXTransfer, AmountSun: 200_000_000,
	}, "text", "")
	if err == nil || queued {
		t.Fatalf("expected a persistence error, got queued=%v err=%v", queued, err)
	}
	if pending, _ := s.Stats(); pending != 0 {
		t.Fatalf("pending = %d, want a rolled-back empty outbox", pending)
	}
	if len(s.Snapshot().Notified) != 0 {
		t.Fatal("failed alert must not remain in the notified index")
	}
}

func TestStoreRejectsWhenOutboxIsFull(t *testing.T) {
	s := testStore(t)
	s.st.Outbox = make([]Pending, maxOutbox)
	queued, err := s.EnqueueAlert(Activity{
		Key: "tx:0:hash", TxID: "tx", BlockNum: 1, BlockHash: "hash",
		Owner: testAddrA, Kind: KindTRXTransfer, AmountSun: 200_000_000,
	}, "text", "")
	if queued || !errors.Is(err, ErrOutboxFull) {
		t.Fatalf("expected ErrOutboxFull, got queued=%v err=%v", queued, err)
	}
	if len(s.Snapshot().Notified) != 0 {
		t.Fatal("rejected alert must not be recorded")
	}
}

func TestStoreOrdersEventNotifications(t *testing.T) {
	s := testStore(t)
	a := Activity{Key: "tx:0:hash", TxID: "tx", BlockNum: 1, BlockHash: "hash", Kind: KindTRXTransfer}
	if _, err := s.EnqueueAlert(a, "alert", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnqueueCorrection(a.Key, "correction", ""); err != nil {
		t.Fatal(err)
	}

	// Only the original alert is eligible; the correction must wait even when
	// the alert keeps failing.
	due := s.Due(time.Now().Unix(), 10)
	if len(due) != 1 || due[0].Kind != "alert" {
		t.Fatalf("due = %+v, want only the alert", due)
	}
	s.Complete(due[0].ID, io.ErrUnexpectedEOF)
	if due = s.Due(time.Now().Add(time.Second).Unix(), 10); len(due) != 0 {
		t.Fatalf("correction overtook an alert in backoff: %+v", due)
	}
	due = s.Due(time.Now().Add(time.Hour).Unix(), 10)
	if len(due) != 1 || due[0].Kind != "alert" {
		t.Fatalf("due = %+v, want the alert's retry", due)
	}
	s.Complete(due[0].ID, nil)
	due = s.Due(time.Now().Add(time.Hour).Unix(), 10)
	if len(due) != 1 || due[0].Kind != "correction" {
		t.Fatalf("due = %+v, want the correction after delivery", due)
	}
}

func TestStoreReceiptTasksPersistAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	logger := log.New(io.Discard, "", 0)
	s, err := OpenStore(path, logger)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.EnqueueReceiptTask(42, "hash42"); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenStore(path, logger)
	if err != nil {
		t.Fatal(err)
	}
	tasks := reopened.DueReceiptTasks(time.Now().Unix(), 10)
	if len(tasks) != 1 || tasks[0].BlockNum != 42 || tasks[0].BlockHash != "hash42" {
		t.Fatalf("receipt task not restored: %+v", tasks)
	}
}

func TestOpenStoreDropsOperationalNotices(t *testing.T) {
	s := testStore(t)
	s.st.Outbox = []Pending{
		{ID: "monitor-1", Key: "monitor:1", EventKey: "monitor", Kind: "monitor"},
		{ID: "alert-1", Key: "tx:0:hash", EventKey: "tx:0:hash", Kind: "alert"},
		{ID: "gap-1", Key: "receipt-gap:1:hash", Kind: KindReceiptGap},
	}
	if err := s.saveAlertsLocked(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenStore(s.path, s.log)
	if err != nil {
		t.Fatal(err)
	}
	outbox := reopened.Snapshot().Outbox
	if len(outbox) != 1 || outbox[0].ID != "alert-1" {
		t.Fatalf("operational notices should be dropped on upgrade: %+v", outbox)
	}
}
