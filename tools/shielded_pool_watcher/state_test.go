package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestStorePersistenceAndConfigFingerprint(t *testing.T) {
	cfg := defaultTestConfig(t)
	path := filepath.Join(cfg.StateDir, "state.json")
	s, err := OpenStore(path, cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	err = s.Update(func(tx *txState) error {
		tx.st.Started = true
		tx.st.LastBlockNum = 12345
		tx.st.LastBlockHash = "abc"
		tx.addFlow(Flow{Key: "k1", TxID: "t1", BlockNum: 12345, BlockTimeMS: 1767196800000, Direction: "OUT", Amount: 50_000000})
		tx.enqueue(Pending{Key: "alert-1", Text: "hello", CreatedAt: time.Now().Unix(), NextAttempt: time.Now().Unix()})
		tx.enqueue(Pending{Key: "alert-1", Text: "duplicate", CreatedAt: time.Now().Unix()}) // dedup by key
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Snapshot().Outbox) != 1 {
		t.Fatalf("expected outbox dedup to 1, got %d", len(s.Snapshot().Outbox))
	}

	// Reopen with identical config: state preserved.
	s2, err := OpenStore(path, cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	st := s2.Snapshot()
	if st.LastBlockNum != 12345 || len(st.Flows) != 1 || len(st.Outbox) != 1 {
		t.Fatalf("persisted state mismatch: %+v", st)
	}

	// Threshold-only change allowed.
	changed := *cfg
	changed.Monitor = cfg.Monitor
	changed.Monitor.Hourly.WarningUSDT = 200_000
	if _, err := OpenStore(path, &changed, discardLogger()); err != nil {
		t.Fatalf("threshold change must be allowed: %v", err)
	}

	// Pool address change rejected.
	badPool := *cfg
	badPool.Pool = cfg.Pool
	badPool.Pool.Address = testCounterparty(t)
	if _, err := OpenStore(path, &badPool, discardLogger()); err == nil {
		t.Fatal("pool address change must be rejected")
	}

	// Timezone change rejected.
	badTZ := *cfg
	badTZ.Monitor = cfg.Monitor
	badTZ.Monitor.Timezone = "UTC"
	if _, err := OpenStore(path, &badTZ, discardLogger()); err == nil {
		t.Fatal("timezone change must be rejected")
	}
}

func TestStoreUpdateRollbackOnErrorOrWriteFailure(t *testing.T) {
	cfg := defaultTestConfig(t)
	dir := t.TempDir()
	s, err := OpenStore(filepath.Join(dir, "state.json"), cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("boom")
	if err := s.Update(func(tx *txState) error {
		tx.st.LastBlockNum = 999
		return boom
	}); !errors.Is(err, boom) {
		t.Fatalf("expected boom error, got %v", err)
	}
	if s.Snapshot().LastBlockNum != 0 {
		t.Fatal("failed callback must not mutate memory")
	}
	if _, err := os.Stat(filepath.Join(dir, "state.json")); !os.IsNotExist(err) {
		t.Fatal("failed callback must not write state file")
	}

	// Make path's parent a file so MkdirAll fails.
	blocker := filepath.Join(dir, "blocker")
	if err := os.WriteFile(blocker, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	sBad := &Store{path: filepath.Join(blocker, "sub", "state.json"), cfg: cfg, log: discardLogger()}
	if err := sBad.Update(func(tx *txState) error {
		tx.st.LastBlockNum = 777
		return nil
	}); err == nil {
		t.Fatal("expected write failure")
	}
	if sBad.Snapshot().LastBlockNum != 0 {
		t.Fatal("failed write must not update in-memory state")
	}
}

func TestPruneOnlyAfterBothHourDaySettledAndGracePeriod(t *testing.T) {
	loc := shanghaiLoc(t)
	dayStart := time.Date(2026, 12, 31, 0, 0, 0, 0, loc)
	f := Flow{
		Key: "f", TxID: "t", BlockNum: 10,
		BlockTimeMS: dayStart.Add(90 * time.Minute).UnixMilli(),
		Direction:   "OUT", Amount: 1000,
	}
	st := State{
		LastSettledHour: dayStart.Add(time.Hour).Unix(),    // hour 01:00 settled
		LastSettledDay:  dayStart.AddDate(0, 0, -1).Unix(), // day Dec 31 NOT settled
		LastBlockTimeMS: dayStart.Add(2 * time.Hour).UnixMilli(),
		Flows:           []Flow{f},
	}
	pruneSettledFlows(&st, loc)
	if len(st.Flows) != 1 {
		t.Fatal("flow must be retained while its 24h day window is still unsettled")
	}

	// Even after day settles, flow must remain within the 48h rewind grace period.
	st.LastSettledDay = dayStart.Unix()
	st.LastBlockTimeMS = dayStart.AddDate(0, 0, 1).Add(5 * time.Minute).UnixMilli()
	pruneSettledFlows(&st, loc)
	if len(st.Flows) != 1 {
		t.Fatal("flow within 48h retention grace must not be pruned after day settlement")
	}

	// Once past grace period (and both watermarks passed), flow can be pruned.
	st.LastBlockTimeMS = f.BlockTimeMS + flowRetentionGrace.Milliseconds() + 3600_000
	pruneSettledFlows(&st, loc)
	if len(st.Flows) != 0 {
		t.Fatal("flow should be pruned once both watermarks and grace period have passed")
	}
}

func TestRewindForReorgMovesSettledWindowsToCorrectionsAndDropsUnsentAlerts(t *testing.T) {
	loc := shanghaiLoc(t)
	dayStart := time.Date(2026, 12, 31, 0, 0, 0, 0, loc)
	h10 := dayStart.Add(10 * time.Hour)
	h11 := h10.Add(time.Hour)
	key10 := windowMapKey(PeriodHourly, h10.Unix())
	keyOther := windowMapKey(PeriodHourly, h10.Add(-2*time.Hour).Unix())

	st := State{
		TrackingFromMS:     dayStart.UnixMilli(),
		InitialSettledHour: dayStart.Unix(),
		InitialSettledDay:  dayStart.Unix(),
		LastSettledHour:    h11.Unix(), // hours 01..11 settled
		LastSettledDay:     dayStart.Unix(),
		LastBlockNum:       200,
		LastBlockTimeMS:    h11.Add(30 * time.Minute).UnixMilli(),
		RecentBlocks: []BlockRef{
			{Num: 100, Hash: "h100", TimeMS: h10.Add(10 * time.Minute).UnixMilli()},
			{Num: 200, Hash: "h200", TimeMS: h11.Add(30 * time.Minute).UnixMilli()},
		},
		Flows: []Flow{
			{Key: "old", TxID: "old", BlockNum: 100, BlockTimeMS: h10.Add(10 * time.Minute).UnixMilli(), Direction: "OUT", Amount: 1},
			{Key: "new", TxID: "new", BlockNum: 200, BlockTimeMS: h11.Add(20 * time.Minute).UnixMilli(), Direction: "OUT", Amount: 2},
		},
		Outbox: []Pending{
			{ID: "p1", Key: "alert10", WindowKeys: []string{key10}, Text: "unsent alert for rewound window"},
			{ID: "p2", Key: "alertOther", WindowKeys: []string{keyOther}, Text: "unrelated alert"},
		},
		SettledWindows: map[string]SettledWindow{
			key10: {Period: PeriodHourly, StartSec: h10.Unix(), EndSec: h11.Unix(), NetOutflowRaw: 999, Level: LevelWarning},
		},
	}
	tx := newTestTxState(st)
	tx.rewindForReorg(100, "h100", h10.Add(10*time.Minute).UnixMilli(), loc)

	if tx.st.LastBlockNum != 100 || tx.st.LastBlockHash != "h100" {
		t.Fatalf("cursor not rewound: %+v", tx.st)
	}
	if len(tx.st.Flows) != 1 || tx.st.Flows[0].Key != "old" {
		t.Fatalf("flows above ancestor not removed: %+v", tx.st.Flows)
	}
	if _, ok := tx.st.SettledWindows[key10]; ok {
		t.Fatal("affected settled window must be removed from SettledWindows")
	}
	if _, ok := tx.st.PendingCorrections[key10]; !ok {
		t.Fatal("affected settled window must move to PendingCorrections")
	}
	if tx.st.LastSettledHour >= h10.Unix() {
		t.Fatalf("LastSettledHour must rewind before 10:00, got %s", time.Unix(st.LastSettledHour, 0).In(loc))
	}
	if len(tx.st.Outbox) != 1 || tx.st.Outbox[0].ID != "p2" {
		t.Fatalf("unsent alert for rewound window must be dropped, unrelated kept: %+v", tx.st.Outbox)
	}
	if !tx.enqueue(Pending{Key: "alert10", Text: "new alert"}) {
		t.Fatal("outboxKeys was not cleaned when dropping outbox item on rewind")
	}
}

func TestCrossMidnightRewindPreservesCanonicalAmounts(t *testing.T) {
	cfg := defaultTestConfig(t)
	loc := shanghaiLoc(t)
	dayStart := time.Date(2026, 12, 31, 0, 0, 0, 0, loc)
	nextMidnight := dayStart.AddDate(0, 0, 1)
	dayKey := windowMapKey(PeriodDaily, dayStart.Unix())
	h23Key := windowMapKey(PeriodHourly, dayStart.Add(23*time.Hour).Unix())

	flowAt10 := Flow{Key: "morning", TxID: "m10", BlockNum: 50, BlockTimeMS: dayStart.Add(10 * time.Hour).UnixMilli(), Direction: "OUT", Amount: 600_000_000000}
	s, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(tx *txState) error {
		tx.st.Started = true
		tx.st.TrackingFromMS = dayStart.UnixMilli()
		tx.st.InitialSettledHour = dayStart.Unix()
		tx.st.InitialSettledDay = dayStart.AddDate(0, 0, -1).Unix()
		tx.st.LastSettledHour = dayStart.Add(23 * time.Hour).Unix() // all hours of Dec 31 settled
		tx.st.LastSettledDay = dayStart.Unix()                      // Dec 31 day settled too
		tx.st.LastBlockNum = 200
		tx.st.LastBlockTimeMS = nextMidnight.Add(5 * time.Minute).UnixMilli() // Jan 1 00:05
		tx.addFlow(flowAt10)
		tx.st.SettledWindows[dayKey] = SettledWindow{Period: PeriodDaily, StartSec: dayStart.Unix(), EndSec: nextMidnight.Unix(), WithdrawRaw: 600_000_000000, NetOutflowRaw: 600_000_000000, Level: LevelCritical}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(s.Snapshot().Flows) != 1 {
		t.Fatal("canonical flow pruned before rewind grace elapsed")
	}

	// Rewind to an ancestor at D 23:59:57 (3 seconds before midnight).
	ancTime := nextMidnight.Add(-3 * time.Second).UnixMilli()
	if err := s.Update(func(tx *txState) error {
		tx.rewindForReorg(150, "anc150", ancTime, loc)
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := s.Update(func(tx *txState) error {
		tx.st.LastBlockNum = 180
		tx.st.LastBlockTimeMS = nextMidnight.Add(time.Minute).UnixMilli()
		evaluateDueWindows(tx, cfg, nextMidnight.Add(time.Minute))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	st := s.Snapshot()
	if len(st.Outbox) != 0 {
		t.Fatalf("expected NO correction when recomputed amount matches original 600k, got %+v", st.Outbox)
	}
	if got := st.SettledWindows[dayKey].NetOutflowRaw; got != 600_000_000000 {
		t.Fatalf("recomputed daily net outflow lost pre-ancestor flows: got %d, want 600000000000", got)
	}
	if _, ok := st.PendingCorrections[dayKey]; ok {
		t.Fatal("PendingCorrections entry for daily window must be consumed")
	}
	if _, ok := st.PendingCorrections[h23Key]; ok {
		t.Fatal("PendingCorrections entry for hour window must be consumed")
	}
}

func TestCompleteWriteFailureKeepsMemoryConsistent(t *testing.T) {
	cfg := defaultTestConfig(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	s, err := OpenStore(path, cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(tx *txState) error {
		tx.enqueue(Pending{ID: "p1", Key: "k1", Text: "a", CreatedAt: 1, NextAttempt: 1})
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Turn state.json path into a directory so atomic rename fails.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}

	s.Complete("p1", nil)
	if len(s.Snapshot().Outbox) != 1 {
		t.Fatal("Complete must not remove from memory when disk write fails")
	}

	s.Complete("p1", errors.New("webhook 500"))
	if s.Snapshot().Outbox[0].Attempts != 0 {
		t.Fatal("Complete must not bump attempts in memory when disk write fails")
	}

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	s.Complete("p1", nil)
	if len(s.Snapshot().Outbox) != 0 {
		t.Fatal("expected outbox removal to persist once disk recovered")
	}
	reloaded, err := loadStateFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(reloaded.Outbox) != 0 {
		t.Fatal("disk state should have outbox removed")
	}
}
