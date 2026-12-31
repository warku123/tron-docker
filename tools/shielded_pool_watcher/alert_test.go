package main

import (
	"strings"
	"testing"
	"time"
)

func newTestTxState(st State) *txState {
	if st.SettledWindows == nil {
		st.SettledWindows = map[string]SettledWindow{}
	}
	tx := &txState{
		st:         &st,
		flowKeys:   map[string]struct{}{},
		outboxKeys: map[string]struct{}{},
	}
	for _, f := range st.Flows {
		tx.flowKeys[f.Key] = struct{}{}
	}
	return tx
}

func TestMidnightMergeAndSeparation(t *testing.T) {
	cfg := defaultTestConfig(t)
	loc := shanghaiLoc(t)
	dayStart := time.Date(2026, 12, 31, 0, 0, 0, 0, loc)
	nextMidnight := dayStart.AddDate(0, 0, 1)
	lastHour := hourFloor(dayStart.Add(22*time.Hour), loc).Unix() // 22:00 -> next hour to settle is 23:00

	prevDay := dayStart.AddDate(0, 0, -1).Unix()
	baseState := func(flows []Flow) State {
		return State{
			Started:            true,
			TrackingFromMS:     dayStart.UnixMilli(),
			InitialSettledHour: dayStart.Unix(),
			InitialSettledDay:  prevDay,
			LastSettledHour:    lastHour,
			LastSettledDay:     prevDay,
			LastBlockTimeMS:    nextMidnight.UnixMilli() + 5000,
			LastBlockNum:       999,
			Flows:              flows,
		}
	}

	t.Run("both breach merge into one critical", func(t *testing.T) {
		// Hour 23:00 net = 350,000 (warning).
		// Day net = (550,000 + 350,000) - 50,000 = 850,000 (critical).
		st := baseState([]Flow{
			{Key: "in", TxID: "in", BlockTimeMS: dayStart.Add(2 * time.Hour).UnixMilli(), Direction: "IN", Amount: 50_000_000000},
			{Key: "out1", TxID: "out1", BlockTimeMS: dayStart.Add(5 * time.Hour).UnixMilli(), Direction: "OUT", Amount: 550_000_000000},
			{Key: "out2", TxID: "out2", BlockTimeMS: dayStart.Add(23*time.Hour + time.Minute).UnixMilli(), Direction: "OUT", Amount: 350_000_000000},
		})
		tx := newTestTxState(st)
		evaluateDueWindows(tx, cfg, nextMidnight)

		if len(tx.st.Outbox) != 1 {
			t.Fatalf("expected 1 merged outbox item, got %d: %+v", len(tx.st.Outbox), tx.st.Outbox)
		}
		p := tx.st.Outbox[0]
		if !strings.Contains(p.Key, "pool-alert:1h:") || !strings.Contains(p.Key, "+24h:") {
			t.Fatalf("unexpected combined key: %s", p.Key)
		}
		if !strings.Contains(p.Text, "🔴") || !strings.Contains(p.Text, "1h + 24h") {
			t.Fatalf("expected critical combined title, got:\n%s", p.Text)
		}
		if !strings.Contains(p.Text, "850,000 USDT") || !strings.Contains(p.Text, "350,000 USDT") {
			t.Fatalf("combined amounts missing:\n%s", p.Text)
		}

		evaluateDueWindows(tx, cfg, nextMidnight.Add(time.Minute))
		if len(tx.st.Outbox) != 1 {
			t.Fatalf("duplicate emitted on re-evaluation: %d", len(tx.st.Outbox))
		}
	})

	t.Run("both below threshold no message", func(t *testing.T) {
		st := baseState([]Flow{
			{Key: "out", TxID: "out", BlockTimeMS: dayStart.Add(23*time.Hour + time.Minute).UnixMilli(), Direction: "OUT", Amount: 100_000_000000},
		})
		tx := newTestTxState(st)
		evaluateDueWindows(tx, cfg, nextMidnight)
		if len(tx.st.Outbox) != 0 {
			t.Fatalf("expected no alert, got %d", len(tx.st.Outbox))
		}
	})
}

func TestCatchUpMultipleHoursSeparateAndDelayedMarker(t *testing.T) {
	cfg := defaultTestConfig(t)
	loc := shanghaiLoc(t)
	dayStart := time.Date(2026, 12, 31, 0, 0, 0, 0, loc)

	// Three consecutive hours (01:00, 02:00, 03:00) each net out 400k USDT.
	h0 := dayStart.Add(time.Hour)
	st := State{
		Started:            true,
		TrackingFromMS:     dayStart.UnixMilli(),
		InitialSettledHour: dayStart.Unix(),
		InitialSettledDay:  dayStart.Unix(),
		LastSettledHour:    dayStart.Unix(),
		LastSettledDay:     dayStart.Unix(),
		LastBlockTimeMS:    dayStart.Add(5 * time.Hour).UnixMilli(), // scanned past 05:00
		LastBlockNum:       5000,
		Flows: []Flow{
			{Key: "f1", TxID: "tx1", BlockTimeMS: h0.Add(10 * time.Minute).UnixMilli(), Direction: "OUT", Amount: 400_000_000000},
			{Key: "f2", TxID: "tx2", BlockTimeMS: h0.Add(time.Hour + 20*time.Minute).UnixMilli(), Direction: "OUT", Amount: 400_000_000000},
			{Key: "f3", TxID: "tx3", BlockTimeMS: h0.Add(2*time.Hour + 30*time.Minute).UnixMilli(), Direction: "OUT", Amount: 400_000_000000},
		},
	}
	tx := newTestTxState(st)
	now := dayStart.Add(10 * time.Hour) // evaluated 7 hours after 01:00-02:00 ended
	evaluateDueWindows(tx, cfg, now)

	if len(tx.st.Outbox) != 3 {
		t.Fatalf("expected 3 separate hourly alerts for 3 distinct breached hours, got %d", len(tx.st.Outbox))
	}
	if tx.st.Alerts1hTotal != 3 {
		t.Fatalf("Alerts1hTotal = %d, want 3", tx.st.Alerts1hTotal)
	}
	for i, p := range tx.st.Outbox {
		if !strings.Contains(p.Text, "400,000 USDT") || !strings.Contains(p.Text, "🟡") {
			t.Fatalf("alert %d content wrong:\n%s", i, p.Text)
		}
		if !strings.Contains(p.Text, "延迟补算告警") {
			t.Fatalf("expected delayed catch-up marker in alert %d:\n%s", i, p.Text)
		}
	}
}

func TestTimelyAlertHasNoDelayedMarkerAndExactBoundary(t *testing.T) {
	cfg := defaultTestConfig(t)
	loc := shanghaiLoc(t)
	dayStart := time.Date(2026, 12, 31, 0, 0, 0, 0, loc)
	// Window 10:00~11:00, ends 11:00. Evaluated at 11:00:30 (within 10m).
	wStart := dayStart.Add(10 * time.Hour)
	wEnd := wStart.Add(time.Hour)
	st := State{
		Started:            true,
		TrackingFromMS:     dayStart.UnixMilli(),
		InitialSettledHour: wStart.Add(-time.Hour).Unix(),
		LastSettledHour:    wStart.Add(-time.Hour).Unix(),
		LastSettledDay:     dayStart.Unix(),
		LastBlockTimeMS:    wEnd.UnixMilli(), // exact end timestamp block scanned -> hour complete
		LastBlockNum:       100,
		Flows: []Flow{
			{Key: "exactcrit", TxID: "tc", BlockTimeMS: wEnd.UnixMilli() - 1, Direction: "OUT", Amount: 500_000_000001},
			{Key: "nexthour", TxID: "tn", BlockTimeMS: wEnd.UnixMilli(), Direction: "OUT", Amount: 900_000_000000},
		},
	}
	tx := newTestTxState(st)
	evaluateDueWindows(tx, cfg, wEnd.Add(30*time.Second))
	if len(tx.st.Outbox) != 1 {
		t.Fatalf("expected 1 alert, got %d", len(tx.st.Outbox))
	}
	p := tx.st.Outbox[0]
	if !strings.Contains(p.Text, "🔴") || !strings.Contains(p.Text, "500,000.000001 USDT") {
		t.Fatalf("expected critical with exact micro amount, got:\n%s", p.Text)
	}
	if strings.Contains(p.Text, "延迟补算告警") {
		t.Fatalf("timely alert must not have delayed marker:\n%s", p.Text)
	}
	// Only 1 hour settled (10:00); 11:00 hour not complete yet.
	if time.Unix(tx.st.LastSettledHour, 0).In(loc).Hour() != 10 {
		t.Fatalf("settled hour watermark wrong: %s", time.Unix(tx.st.LastSettledHour, 0).In(loc))
	}
}

func TestNoneToNoneCorrectionSendsNothing(t *testing.T) {
	cfg := defaultTestConfig(t)
	loc := shanghaiLoc(t)
	dayStart := time.Date(2026, 12, 31, 0, 0, 0, 0, loc)
	h10 := dayStart.Add(10 * time.Hour)
	h11 := h10.Add(time.Hour)
	key := windowMapKey(PeriodHourly, h10.Unix())

	st := State{
		Started:            true,
		TrackingFromMS:     dayStart.UnixMilli(),
		InitialSettledHour: dayStart.Unix(),
		LastSettledHour:    h10.Add(-time.Hour).Unix(),
		LastSettledDay:     dayStart.Unix(),
		LastBlockTimeMS:    h11.UnixMilli(),
		LastBlockNum:       100,
		Flows: []Flow{
			{Key: "f", TxID: "t", BlockTimeMS: h10.Add(time.Minute).UnixMilli(), Direction: "OUT", Amount: 100_001_000000},
		},
		PendingCorrections: map[string]SettledWindow{
			key: {Period: PeriodHourly, StartSec: h10.Unix(), EndSec: h11.Unix(), NetOutflowRaw: 100_000_000000, Level: LevelNone},
		},
	}
	tx := newTestTxState(st)
	evaluateDueWindows(tx, cfg, h11.Add(time.Minute))

	if len(tx.st.Outbox) != 0 {
		t.Fatalf("none -> none amount-only change must NOT send a correction to Slack, got: %+v", tx.st.Outbox)
	}
	if _, ok := tx.st.PendingCorrections[key]; ok {
		t.Fatal("PendingCorrections entry must be cleared")
	}
}

func TestDSTFallBackHourlyWindowsTerminateAndCoverBothHours(t *testing.T) {
	cfg := defaultTestConfig(t)
	cfg.Monitor.Timezone = "America/New_York"
	loc := cfg.Location()

	// US Eastern DST ended on 2026-11-01 at 06:00 UTC (02:00 EDT -> 01:00 EST):
	// 01:00 EDT = 05:00 UTC, second 01:00 EST = 06:00 UTC.
	utc0 := time.Date(2026, 11, 1, 4, 0, 0, 0, time.UTC) // 00:00 EDT
	start0 := hourFloor(utc0, loc)
	if start0.Unix() != utc0.Unix() {
		t.Fatalf("unexpected hourFloor for 00:00 EDT: %s vs %s", start0, utc0)
	}
	first1AM := hourFloor(time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC), loc)
	second1AM := hourFloor(time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC), loc)
	if first1AM.Unix() != time.Date(2026, 11, 1, 5, 0, 0, 0, time.UTC).Unix() {
		t.Fatalf("first 1AM floor wrong: %s", first1AM)
	}
	if second1AM.Unix() != time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC).Unix() {
		t.Fatalf("second 1AM floor wrong: %s", second1AM)
	}

	st := State{
		Started:            true,
		TrackingFromMS:     start0.UnixMilli(),
		InitialSettledHour: start0.Add(-time.Hour).Unix(),
		LastSettledHour:    start0.Unix(), // next windows start at 05:00 UTC and 06:00 UTC
		LastSettledDay:     dayFloor(utc0, loc).Unix(),
		LastBlockTimeMS:    time.Date(2026, 11, 1, 7, 30, 0, 0, time.UTC).UnixMilli(), // past 07:00 UTC
		LastBlockNum:       100,
		Flows: []Flow{
			{Key: "a", TxID: "ta", BlockTimeMS: time.Date(2026, 11, 1, 5, 15, 0, 0, time.UTC).UnixMilli(), Direction: "OUT", Amount: 350_000_000000},
			{Key: "b", TxID: "tb", BlockTimeMS: time.Date(2026, 11, 1, 6, 15, 0, 0, time.UTC).UnixMilli(), Direction: "OUT", Amount: 350_000_000000},
		},
	}
	tx := newTestTxState(st)
	done := make(chan struct{})
	go func() {
		evaluateDueWindows(tx, cfg, time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("evaluateDueWindows deadlocked on DST fall-back repeated hour")
	}

	// Both 05:00 UTC and 06:00 UTC windows must settle separately (02:00 UTC->...):
	// settled hours: 05:00 UTC (ends 06:00) and 06:00 UTC (ends 07:00) -> 2 alerts.
	if len(tx.st.Outbox) != 2 {
		t.Fatalf("expected 2 distinct hourly alerts covering both repeated 1AM hours, got %d", len(tx.st.Outbox))
	}
	if tx.st.LastSettledHour != time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC).Unix() {
		t.Fatalf("LastSettledHour should be 06:00 UTC, got %s", time.Unix(tx.st.LastSettledHour, 0).UTC())
	}
}

func TestDisabledHourlyAdvancesWatermarkSilently(t *testing.T) {
	cfg := defaultTestConfig(t)
	off := false
	cfg.Monitor.Hourly.Enabled = &off

	loc := shanghaiLoc(t)
	dayStart := time.Date(2026, 12, 31, 0, 0, 0, 0, loc)
	h0 := dayStart.Add(time.Hour)
	st := State{
		Started:            true,
		TrackingFromMS:     dayStart.UnixMilli(),
		InitialSettledHour: dayStart.Unix(),
		InitialSettledDay:  dayStart.Unix(),
		LastSettledHour:    dayStart.Unix(),
		LastSettledDay:     dayStart.Unix(),
		LastBlockTimeMS:    dayStart.Add(3 * time.Hour).UnixMilli(),
		LastBlockNum:       100,
		Flows: []Flow{
			{Key: "f1", TxID: "t1", BlockTimeMS: h0.UnixMilli(), Direction: "OUT", Amount: 900_000_000000},
		},
	}
	tx := newTestTxState(st)
	evaluateDueWindows(tx, cfg, dayStart.Add(3*time.Hour))
	if len(tx.st.Outbox) != 0 {
		t.Fatal("disabled hourly must not alert")
	}
	if tx.st.LastSettledHour != h0.Add(time.Hour).Unix() {
		t.Fatal("disabled hourly should still advance watermark")
	}
}
