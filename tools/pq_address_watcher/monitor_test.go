package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func reopenStore(t *testing.T, s *Store) *Store {
	t.Helper()
	reopened, err := OpenStore(s.path, s.log)
	if err != nil {
		t.Fatal(err)
	}
	return reopened
}

func TestRecoveringNodeDoesNotRewind(t *testing.T) {
	c := newFakeChain()
	c.put(makeChain(88852966, 88852984, "A", "A", nil)...)
	store := testStore(t)
	scan := newTestScanner(t, c, store, &Config{PollIntervalSeconds: 1})
	scanUntilCaughtUp(t, scan)
	now := time.UnixMilli(c.blocks[88852984].TimestampMS())
	scan.monitor(now, nil)
	outage := errors.New("connection refused")
	scan.monitor(now.Add(2*time.Second), outage)
	if n, _ := store.Stats(); n != 0 {
		t.Fatal("paged on transient failure")
	}
	scan.monitor(now.Add(18*time.Second), outage)
	for i := int64(88852967); i <= 88852984; i++ {
		delete(c.blocks, i)
	}
	_, err := scan.Step(context.Background())
	if err == nil || scan.cursor != 88852984 || scan.recheck != nil {
		t.Fatalf("stale node triggered rewind: %v, cursor %d", err, scan.cursor)
	}
	scan.monitor(now.Add(195*time.Second), err)
	st := store.Snapshot()
	age, _ := blockAges(st, now.Unix()+195)
	if age != 249 || len(st.Outbox) != 0 || st.IncidentSince == 0 {
		t.Fatalf("age=%d, notices=%d, incident=%d", age, len(st.Outbox), st.IncidentSince)
	}
	store = reopenStore(t, store)
	scan = newTestScanner(t, c, store, &Config{PollIntervalSeconds: 1})
	c.put(makeChain(88852967, 88852984, "A", "A", nil)...)
	scanUntilCaughtUp(t, scan)
	scan.monitor(now.Add(195*time.Second), nil)
	if n, _ := store.Stats(); n != 0 {
		t.Fatal("operational incident was queued for webhook delivery")
	}
	c.put(makeChain(88852985, 88853049, "A", "A", nil)...)
	scanUntilCaughtUp(t, scan)
	scan.monitor(now.Add(195*time.Second), nil)
	scan.monitor(now.Add(196*time.Second), nil)
	st = store.Snapshot()
	if len(st.Outbox) != 0 || st.IncidentSince != 0 {
		t.Fatalf("recovery should only update local state: outbox=%d incident=%d", len(st.Outbox), st.IncidentSince)
	}
	if due := store.Due(now.Unix()+300, 10); len(due) != 0 {
		t.Fatal("operational recovery must not enter the webhook queue")
	}
}

func TestStaleBlockTimeAtZeroLag(t *testing.T) {
	c := newFakeChain()
	b := makeBlock(500, "A", "A")
	c.put(b)
	store := testStore(t)
	s := newTestScanner(t, c, store, &Config{})
	scanUntilCaughtUp(t, s)
	s.monitor(time.UnixMilli(b.TimestampMS()).Add(16*time.Second), nil)
	st := reopenStore(t, store).Snapshot()
	if st.LastBlockNum != st.HeadBlockNum || len(st.Outbox) != 0 || st.IncidentSince == 0 {
		t.Fatal("frozen tip not recorded locally without a webhook notice")
	}
}

func TestPollHeaderOnly(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var params map[string]any
		if r.URL.Path != "/wallet/getblock" || json.NewDecoder(r.Body).Decode(&params) != nil || params["detail"] != false {
			t.Error("expected lightweight getblock")
		}
		_ = json.NewEncoder(w).Encode(makeBlock(88, "A", "A"))
	}))
	defer srv.Close()
	head, err := NewTRONClient(srv.URL, time.Second).NowBlock(context.Background())
	if err != nil || head.Number() != 88 {
		t.Fatal(err)
	}
}

func TestReceiptOverflowSurvivesRestart(t *testing.T) {
	store := testStore(t)
	for i := int64(1); i <= maxReceiptTasks; i++ {
		store.st.ReceiptTasks = append(store.st.ReceiptTasks, ReceiptTask{BlockNum: i, BlockHash: "old", FirstSeen: 1})
	}
	for _, n := range []int64{5001, 5002, 5002, 5004} {
		if err := store.EnqueueReceiptTask(n, "overflow"); err != nil {
			t.Fatal(err)
		}
	}
	store = reopenStore(t, store)
	if n, _ := store.ReceiptStats(); n != maxReceiptTasks+3 || len(store.st.ReceiptRanges) != 2 || store.st.ReceiptTasks[0].BlockNum != 1 {
		t.Fatalf("overflow lost or duplicated work: %d", n)
	}
	store.CompleteReceiptTask(1, "old", false)
	store = reopenStore(t, store)
	task := store.st.ReceiptTasks[maxReceiptTasks-1]
	if task.BlockNum != 5001 || task.BlockHash != "" {
		t.Fatalf("bad promotion: %+v", task)
	}
	c := newFakeChain()
	c.put(makeBlock(5001, "B", "A", smartContractCall("tx", testHexA, testHexB)))
	c.infos["tx"] = &TransactionInfo{ID: "tx", BlockNumber: 5001, Log: []Log{usdtLog(testHexA, testHexB, 123)}}
	cfg := &Config{USDTContract: testAddrA, NodeTimeoutSecs: 5}
	wl := testWatchlist(t)
	worker := NewReceiptWorker(cfg, c, wl, store, receiptTestPipeline(cfg, wl, store), store.log)
	worker.process(context.Background(), task)
	st := reopenStore(t, store).Snapshot()
	if len(st.Notified) != 1 || st.Notified[0].BlockHash != fakeHash(5001, "B") || st.ReceiptTasks[maxReceiptTasks-1].BlockNum != 5002 {
		t.Fatal("canonical overflow task not processed")
	}
}
