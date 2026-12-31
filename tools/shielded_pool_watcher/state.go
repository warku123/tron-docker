package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

const (
	stateVersion  = 1
	maxRecent     = 512
	maxOutbox     = 10000
	settledRetain = 7 * 24 * time.Hour

	// flowRetentionGrace keeps already-settled flows long enough to cover any
	// possible fork rewind (rewind searches at most maxRewindBlocks = 256
	// blocks, roughly 13 minutes on TRON). Pruning immediately after a daily
	// settlement would otherwise discard canonical flows needed to recompute
	// an affected window after a cross-midnight fork.
	flowRetentionGrace = 48 * time.Hour
	maxRewindBlocks    = 256
)

var ErrOutboxFull = errors.New("notification outbox is full")

type BlockRef struct {
	Num    int64  `json:"num"`
	Hash   string `json:"hash"`
	TimeMS int64  `json:"time_ms"`
}

type Flow struct {
	Key         string `json:"key"`
	TxID        string `json:"tx_id"`
	BlockNum    int64  `json:"block_num"`
	BlockHash   string `json:"block_hash"`
	BlockTimeMS int64  `json:"block_time_ms"`
	Direction   string `json:"direction"` // IN or OUT
	Amount      int64  `json:"amount"`    // micro-USDT, always positive
}

type SettledWindow struct {
	Period        string `json:"period"`
	StartSec      int64  `json:"start_sec"`
	EndSec        int64  `json:"end_sec"`
	DepositRaw    int64  `json:"deposit_raw"`
	WithdrawRaw   int64  `json:"withdraw_raw"`
	NetOutflowRaw int64  `json:"net_outflow_raw"`
	Level         string `json:"level"`
}

func windowMapKey(period string, startSec int64) string {
	return period + ":" + strconv.FormatInt(startSec, 10)
}

func summaryToSettled(s WindowSummary) SettledWindow {
	return SettledWindow{
		Period:        s.Period,
		StartSec:      s.Start.Unix(),
		EndSec:        s.End.Unix(),
		DepositRaw:    s.DepositRaw,
		WithdrawRaw:   s.WithdrawRaw,
		NetOutflowRaw: s.NetOutflowRaw,
		Level:         s.Level,
	}
}

type Pending struct {
	ID          string   `json:"id"`
	Key         string   `json:"key"`
	Text        string   `json:"text"`
	WindowKeys  []string `json:"window_keys,omitempty"`
	CreatedAt   int64    `json:"created_at"`
	Attempts    int      `json:"attempts"`
	NextAttempt int64    `json:"next_attempt"`
}

type ReceiptRetry struct {
	BlockNum    int64  `json:"block_num"`
	BlockHash   string `json:"block_hash"`
	Attempts    int    `json:"attempts"`
	FirstSeen   int64  `json:"first_seen"`
	NextAttempt int64  `json:"next_attempt"`
	LastError   string `json:"last_error,omitempty"`
}

type State struct {
	Version            int                      `json:"version"`
	Started            bool                     `json:"started"`
	ConfigFingerprint  string                   `json:"config_fingerprint"`
	LastBlockNum       int64                    `json:"last_block_num"`
	LastBlockHash      string                   `json:"last_block_hash"`
	LastBlockTimeMS    int64                    `json:"last_block_time_ms"`
	RecentBlocks       []BlockRef               `json:"recent_blocks"`
	TrackingFromMS     int64                    `json:"tracking_from_ms"`
	InitialSettledHour int64                    `json:"initial_settled_hour"`
	InitialSettledDay  int64                    `json:"initial_settled_day"`
	LastSettledHour    int64                    `json:"last_settled_hour"`
	LastSettledDay     int64                    `json:"last_settled_day"`
	Flows              []Flow                   `json:"flows"`
	SettledWindows     map[string]SettledWindow `json:"settled_windows,omitempty"`
	PendingCorrections map[string]SettledWindow `json:"pending_corrections,omitempty"`
	Outbox             []Pending                `json:"outbox"`
	ReceiptRetry       *ReceiptRetry            `json:"receipt_retry,omitempty"`
	HeadBlockNum       int64                    `json:"head_block_num"`
	HeadBlockHash      string                   `json:"head_block_hash"`
	HeadTimeMS         int64                    `json:"head_time_ms"`
	LastScanAt         int64                    `json:"last_scan_at"`
	IncidentSince      int64                    `json:"incident_since,omitempty"`
	LastIncident       string                   `json:"last_incident,omitempty"`
	Alerts1hTotal      int64                    `json:"alerts_1h_total"`
	Alerts24hTotal     int64                    `json:"alerts_24h_total"`
	UpdatedAt          int64                    `json:"updated_at"`
}

func (st State) clone() State {
	out := st
	out.RecentBlocks = append([]BlockRef(nil), st.RecentBlocks...)
	out.Flows = append([]Flow(nil), st.Flows...)
	out.Outbox = append([]Pending(nil), st.Outbox...)
	if st.SettledWindows != nil {
		out.SettledWindows = make(map[string]SettledWindow, len(st.SettledWindows))
		for k, v := range st.SettledWindows {
			out.SettledWindows[k] = v
		}
	}
	if st.PendingCorrections != nil {
		out.PendingCorrections = make(map[string]SettledWindow, len(st.PendingCorrections))
		for k, v := range st.PendingCorrections {
			out.PendingCorrections[k] = v
		}
	}
	if st.ReceiptRetry != nil {
		rr := *st.ReceiptRetry
		out.ReceiptRetry = &rr
	}
	return out
}

type Store struct {
	mu   sync.Mutex
	path string
	cfg  *Config
	log  *log.Logger
	st   State
}

func OpenStore(path string, cfg *Config, logger *log.Logger) (*Store, error) {
	st, err := loadStateFile(path)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		st = State{Version: stateVersion, SettledWindows: map[string]SettledWindow{}}
	}
	if st.Version > stateVersion {
		return nil, fmt.Errorf("state version %d is newer than supported %d", st.Version, stateVersion)
	}
	if st.Started && st.ConfigFingerprint != "" && st.ConfigFingerprint != cfg.ConfigFingerprint() {
		return nil, errors.New("pool address, usdt_contract or monitor.timezone differs from saved state; use a fresh state_dir to avoid mixing statistics (threshold changes are safe)")
	}
	st.Flows = dedupFlows(st.Flows)
	st.Outbox = dedupOutbox(st.Outbox)
	if st.SettledWindows == nil {
		st.SettledWindows = map[string]SettledWindow{}
	}
	return &Store{
		path: path,
		cfg:  cfg,
		log:  logger,
		st:   st,
	}, nil
}

func loadStateFile(path string) (State, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return State{}, err
	}
	var st State
	if err := json.Unmarshal(raw, &st); err != nil {
		return State{}, fmt.Errorf("parse state %s: %w", path, err)
	}
	if st.Version == 0 {
		st.Version = stateVersion
	}
	return st, nil
}

func dedupFlows(flows []Flow) []Flow {
	seen := make(map[string]struct{}, len(flows))
	out := flows[:0]
	for _, f := range flows {
		if _, ok := seen[f.Key]; ok {
			continue
		}
		seen[f.Key] = struct{}{}
		out = append(out, f)
	}
	return out
}

func dedupOutbox(items []Pending) []Pending {
	seen := make(map[string]struct{}, len(items))
	out := items[:0]
	for _, p := range items {
		if _, ok := seen[p.Key]; ok {
			continue
		}
		seen[p.Key] = struct{}{}
		out = append(out, p)
	}
	return out
}

func (s *Store) Snapshot() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.clone()
}

type txState struct {
	st         *State
	flowKeys   map[string]struct{}
	outboxKeys map[string]struct{}
}

func (tx *txState) addFlow(f Flow) bool {
	if _, ok := tx.flowKeys[f.Key]; ok {
		return false
	}
	tx.flowKeys[f.Key] = struct{}{}
	tx.st.Flows = append(tx.st.Flows, f)
	return true
}

func (tx *txState) enqueue(p Pending) bool {
	if _, ok := tx.outboxKeys[p.Key]; ok {
		return false
	}
	if len(tx.st.Outbox) >= maxOutbox {
		return false
	}
	if p.ID == "" {
		p.ID = newID()
	}
	tx.outboxKeys[p.Key] = struct{}{}
	tx.st.Outbox = append(tx.st.Outbox, p)
	return true
}

// Update applies fn to a private copy of the state and atomically replaces
// state.json before publishing the new in-memory state. A failed fn or failed
// write leaves both the file and memory untouched.
func (s *Store) Update(fn func(*txState) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := s.st.clone()
	tx := &txState{
		st:         &next,
		flowKeys:   make(map[string]struct{}, len(next.Flows)),
		outboxKeys: make(map[string]struct{}, len(next.Outbox)),
	}
	for _, f := range next.Flows {
		tx.flowKeys[f.Key] = struct{}{}
	}
	for _, p := range next.Outbox {
		tx.outboxKeys[p.Key] = struct{}{}
	}
	if err := fn(tx); err != nil {
		return err
	}
	pruneSettledFlows(&next, s.cfg.Location())
	next.ConfigFingerprint = s.cfg.ConfigFingerprint()
	next.Version = stateVersion
	next.UpdatedAt = time.Now().Unix()
	if next.Flows == nil {
		next.Flows = []Flow{}
	}
	if next.Outbox == nil {
		next.Outbox = []Pending{}
	}
	if next.RecentBlocks == nil {
		next.RecentBlocks = []BlockRef{}
	}
	if err := writeFileAtomicJSON(s.path, &next); err != nil {
		return err
	}
	s.st = next
	return nil
}

// pruneSettledFlows drops flows only after both their hour window and their
// calendar day window have been settled AND a grace period exceeding the
// maximum possible fork rewind has elapsed. This keeps historical flows
// available to recompute any window that a fork rewind invalidates.
func pruneSettledFlows(st *State, loc *time.Location) {
	if len(st.Flows) == 0 || st.LastBlockTimeMS <= 0 {
		return
	}
	retainAfterMS := st.LastBlockTimeMS - flowRetentionGrace.Milliseconds()
	out := st.Flows[:0]
	for _, f := range st.Flows {
		t := time.UnixMilli(f.BlockTimeMS)
		h := hourFloor(t, loc).Unix()
		d := dayFloor(t, loc).Unix()
		if h <= st.LastSettledHour && d <= st.LastSettledDay && f.BlockTimeMS < retainAfterMS {
			continue
		}
		out = append(out, f)
	}
	st.Flows = out

	if st.LastBlockTimeMS > 0 {
		cutoffSec := time.UnixMilli(st.LastBlockTimeMS).Add(-settledRetain).Unix()
		for k, w := range st.SettledWindows {
			if w.EndSec < cutoffSec {
				delete(st.SettledWindows, k)
			}
		}
	}
}

// rewindForReorg removes flows from blocks above an ancestor height, drops
// still-undelivered outbox alerts for invalidated windows, and rewinds settled
// watermarks over windows whose end is after ancestorTimeMS so they will be
// re-evaluated from the retained canonical flows plus rescan. Old settled
// results are moved to PendingCorrections for comparison.
func (tx *txState) rewindForReorg(ancestorNum int64, ancestorHash string, ancestorTimeMS int64, loc *time.Location) {
	st := tx.st
	flows := st.Flows[:0]
	for _, f := range st.Flows {
		if f.BlockNum <= ancestorNum {
			flows = append(flows, f)
		}
	}
	st.Flows = flows

	cutoffMS := ancestorTimeMS
	if st.PendingCorrections == nil {
		st.PendingCorrections = map[string]SettledWindow{}
	}
	invalidated := make(map[string]struct{})
	for k, w := range st.SettledWindows {
		if w.EndSec*1000 > cutoffMS {
			st.PendingCorrections[k] = w
			invalidated[k] = struct{}{}
			delete(st.SettledWindows, k)
		}
	}

	// Drop still-unsent alerts for windows being recomputed so a stale alert
	// from the orphaned branch is not delivered after its own rollback.
	if len(invalidated) > 0 && len(st.Outbox) > 0 {
		kept := st.Outbox[:0]
		for _, p := range st.Outbox {
			drop := false
			for _, wk := range p.WindowKeys {
				if _, ok := invalidated[wk]; ok {
					drop = true
					break
				}
			}
			if drop {
				delete(tx.outboxKeys, p.Key)
			} else {
				kept = append(kept, p)
			}
		}
		st.Outbox = kept
	}

	// Last whole hour whose end is at or before cutoffMS.
	hTime := hourFloor(time.UnixMilli(cutoffMS), loc)
	for hTime.Add(time.Hour).UnixMilli() > cutoffMS {
		hTime = hTime.Add(-time.Hour)
	}
	// Last whole local day whose end is at or before cutoffMS.
	dTime := dayFloor(time.UnixMilli(cutoffMS), loc)
	for dTime.AddDate(0, 0, 1).UnixMilli() > cutoffMS {
		dTime = dTime.AddDate(0, 0, -1)
	}
	if h := hTime.Unix(); h < st.LastSettledHour {
		st.LastSettledHour = h
	}
	if d := dTime.Unix(); d < st.LastSettledDay {
		st.LastSettledDay = d
	}
	// Never rewind below the initial partial-period watermarks.
	if st.LastSettledHour < st.InitialSettledHour {
		st.LastSettledHour = st.InitialSettledHour
	}
	if st.LastSettledDay < st.InitialSettledDay {
		st.LastSettledDay = st.InitialSettledDay
	}

	recent := st.RecentBlocks[:0]
	for _, r := range st.RecentBlocks {
		if r.Num <= ancestorNum {
			recent = append(recent, r)
		}
	}
	st.RecentBlocks = recent
	st.LastBlockNum = ancestorNum
	st.LastBlockHash = ancestorHash
	st.LastBlockTimeMS = ancestorTimeMS
	st.ReceiptRetry = nil
}

func (s *Store) Due(now int64, limit int) []Pending {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Pending, 0, limit)
	for _, p := range s.st.Outbox {
		if p.NextAttempt <= now {
			out = append(out, p)
			if len(out) >= limit {
				break
			}
		}
	}
	return out
}

// Complete removes a delivered notification or schedules a retry. It follows
// the same copy-commit rule as Update: on write failure the in-memory state is
// left untouched so memory never diverges from what is on disk.
func (s *Store) Complete(id string, deliverErr error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := s.st.clone()
	for i, p := range next.Outbox {
		if p.ID != id {
			continue
		}
		if deliverErr == nil {
			next.Outbox = append(next.Outbox[:i], next.Outbox[i+1:]...)
		} else {
			p.Attempts++
			p.NextAttempt = time.Now().Unix() + int64(backoffFor(p.Attempts).Seconds())
			next.Outbox[i] = p
		}
		break
	}
	next.UpdatedAt = time.Now().Unix()
	if next.Outbox == nil {
		next.Outbox = []Pending{}
	}
	if err := writeFileAtomicJSON(s.path, &next); err != nil {
		s.log.Printf("persist outbox update failed (in-memory state kept unchanged): %v", err)
		return
	}
	s.st = next
}

func (s *Store) Stats() (pending int, oldest int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pending = len(s.st.Outbox)
	for _, p := range s.st.Outbox {
		if oldest == 0 || p.CreatedAt < oldest {
			oldest = p.CreatedAt
		}
	}
	return pending, oldest
}

func writeFileAtomicJSON(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func backoffFor(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	shift := attempts - 1
	if shift > 6 {
		shift = 6
	}
	d := 5 * time.Second * time.Duration(1<<shift)
	if d > 5*time.Minute {
		d = 5 * time.Minute
	}
	return d
}

func newID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}
