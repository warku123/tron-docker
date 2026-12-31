package main

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestBuildHealthStates(t *testing.T) {
	cfg := defaultTestConfig(t)
	now := time.Now()
	base := State{
		Started:         true,
		LastBlockNum:    10000,
		LastBlockTimeMS: now.UnixMilli() - 5000,
		HeadBlockNum:    10005,
		HeadTimeMS:      now.UnixMilli() - 30000, // solidified head typically lags 30s
		LastScanAt:      now.Unix() - 5,
	}
	_, ok := buildHealth(base, cfg, now)
	if !ok {
		t.Fatal("expected healthy state")
	}

	staleScan := base
	staleScan.LastScanAt = now.Unix() - 1000
	if _, ok := buildHealth(staleScan, cfg, now); ok {
		t.Fatal("stale scan heartbeat must be unhealthy")
	}

	lagged := base
	lagged.HeadBlockNum = 10500
	if _, ok := buildHealth(lagged, cfg, now); ok {
		t.Fatal("large block lag must be unhealthy")
	}

	stuckReceipt := base
	stuckReceipt.ReceiptRetry = &ReceiptRetry{BlockNum: 10001, FirstSeen: now.Unix() - 1000}
	if _, ok := buildHealth(stuckReceipt, cfg, now); ok {
		t.Fatal("receipt retry stuck >900s must be unhealthy")
	}

	stuckOutbox := base
	stuckOutbox.Outbox = []Pending{{CreatedAt: now.Unix() - 1000}}
	if _, ok := buildHealth(stuckOutbox, cfg, now); ok {
		t.Fatal("outbox stuck >600s must be unhealthy")
	}

	incident := base
	incident.IncidentSince = now.Unix() - 100
	if _, ok := buildHealth(incident, cfg, now); ok {
		t.Fatal("open incident must be unhealthy")
	}
}

func TestOperationalErrorsNeverEnterSlackOutbox(t *testing.T) {
	cfg := defaultTestConfig(t)
	s, err := OpenStore(stateFilePath(cfg), cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	src := newFakeChain(1000, time.Now().UnixMilli()-30_000)
	sc := NewScanner(cfg, src, s, nil, discardLogger())

	// First Step initializes cursor (success).
	if _, _, err := sc.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Simulate persistent node outage beyond grace period: advance lastSuccess backwards.
	sc.lastSuccess = time.Now().Add(-5 * time.Minute)
	sc.lastProgressBlock = s.Snapshot().LastBlockNum
	src.err = errTestNodeDown
	for i := 0; i < 3; i++ {
		_, _, err := sc.Step(t.Context())
		sc.monitor(time.Now(), err)
	}
	st := s.Snapshot()
	if st.IncidentSince == 0 {
		t.Fatal("expected incident recorded locally after prolonged outage")
	}
	if len(st.Outbox) != 0 {
		t.Fatalf("operational incident must never enter Slack outbox, got %+v", st.Outbox)
	}

	// Recovery clears incident, also without Slack message.
	src.err = nil
	_, _, err = sc.Step(t.Context())
	sc.monitor(time.Now(), err)
	st = s.Snapshot()
	if st.IncidentSince != 0 {
		t.Fatal("incident must clear after successful scan")
	}
	if len(st.Outbox) != 0 {
		t.Fatal("recovery notice must not enter Slack outbox")
	}
}

func TestScannerPartialBatchProgressDoesNotOpenIncident(t *testing.T) {
	cfg := defaultTestConfig(t)
	s, err := OpenStore(stateFilePath(cfg), cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	base := hourFloor(time.Now(), shanghaiLoc(t)).Add(2 * time.Hour).UnixMilli()
	src := newFakeChain(1000, base)

	sc := NewScanner(cfg, src, s, nil, discardLogger())
	if _, _, err := sc.Step(t.Context()); err != nil { // init cursor at block 1000
		t.Fatal(err)
	}
	trackingStart := s.Snapshot().TrackingFromMS
	for i := 1; i <= 10; i++ {
		src.Add(trackingStart+int64(i*3000), poolOut(t, fmt.Sprintf("tx%d", i), 100))
	}
	// Poison block at cursor+3 so earlier blocks in batch succeed and cursor advances.
	poison := s.Snapshot().LastBlockNum + 3
	src.infoErr[poison] = errors.New("injected receipt timeout")
	_, _, err = sc.Step(t.Context())
	sc.monitor(time.Now(), err)
	st := s.Snapshot()
	if st.LastBlockNum != poison-1 {
		t.Fatalf("expected contiguous progress to %d, got %d", poison-1, st.LastBlockNum)
	}
	if st.IncidentSince != 0 {
		t.Fatal("partial batch progress must not open scan incident")
	}
	if st.ReceiptRetry == nil || st.ReceiptRetry.BlockNum != poison {
		t.Fatal("expected ReceiptRetry recorded for stuck block")
	}
}
