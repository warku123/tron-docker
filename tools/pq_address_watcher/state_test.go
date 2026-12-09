package main

import (
	"io"
	"log"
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
	if !s.EnqueueAlert(a, "text", "") {
		t.Fatal("first alert should be queued")
	}
	if s.EnqueueAlert(a, "text", "") {
		t.Fatal("duplicate alert should be suppressed")
	}
	pending, _ := s.Stats()
	if pending != 1 {
		t.Fatalf("pending = %d, want 1", pending)
	}
}

func TestStoreCorrectionOnlyOnce(t *testing.T) {
	s := testStore(t)
	a := Activity{Key: "tx:0:hash", TxID: "tx", BlockNum: 9, BlockHash: "hash"}
	s.EnqueueAlert(a, "text", "")
	if !s.EnqueueCorrection(a.Key, "correction", "") {
		t.Fatal("first correction should be queued")
	}
	if s.EnqueueCorrection(a.Key, "correction", "") {
		t.Fatal("second correction should be suppressed")
	}
	if !s.NotifiedInRange(9, 9)[0].Corrected {
		t.Fatal("record should be marked corrected")
	}
}

func TestStoreRetryBackoff(t *testing.T) {
	s := testStore(t)
	a := Activity{Key: "tx:0:hash", TxID: "tx", BlockNum: 1, BlockHash: "hash"}
	s.EnqueueAlert(a, "text", "")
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
	s.EnqueueAlert(a, "text", "")
	if err := s.SetCursor(3, "hash", []BlockRef{{Num: 3, Hash: "hash"}}); err != nil {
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
	if reopened.EnqueueAlert(a, "text", "") {
		t.Fatal("dedupe index was not restored")
	}
}
