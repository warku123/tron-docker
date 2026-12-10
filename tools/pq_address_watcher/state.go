package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	stateVersion    = 2
	maxNotified     = 2000
	maxOutbox       = 10000
	maxRecent       = 128
	maxReceiptTasks = 5000
)

// ErrOutboxFull is returned when the notification queue reached its safety
// ceiling. The caller must not advance the scan cursor: the alert is kept
// pending and retried once the webhook drains.
var ErrOutboxFull = errors.New("notification outbox is full")

type BlockRef struct {
	Num  int64  `json:"num"`
	Hash string `json:"hash"`
}

type NotifiedRecord struct {
	Key        string `json:"key"`
	TxID       string `json:"tx_id"`
	BlockNum   int64  `json:"block_num"`
	BlockHash  string `json:"block_hash"`
	Owner      string `json:"owner"`
	Kind       string `json:"kind"`
	AmountSun  int64  `json:"amount_sun"`
	NotifiedAt int64  `json:"notified_at"`
	Corrected  bool   `json:"corrected"`
}

type Pending struct {
	ID          string `json:"id"`
	Key         string `json:"key"`
	EventKey    string `json:"event_key,omitempty"`
	Kind        string `json:"kind"`
	Text        string `json:"text"`
	PhoneText   string `json:"phone_text,omitempty"`
	CreatedAt   int64  `json:"created_at"`
	Attempts    int    `json:"attempts"`
	NextAttempt int64  `json:"next_attempt"`
}

// ReceiptTask is a block whose contract receipts could not be read yet. It is
// persisted so a restart or a long node outage cannot drop the USDT and
// internal-TRX coverage for that block.
type ReceiptTask struct {
	BlockNum    int64  `json:"block_num"`
	BlockHash   string `json:"block_hash"`
	Attempts    int    `json:"attempts"`
	FirstSeen   int64  `json:"first_seen"`
	NextAttempt int64  `json:"next_attempt"`
}

// State is the combined view used by health checks and tests. Progress and
// alert data are persisted separately so the large alert file is not rewritten
// for every block.
type State struct {
	Version          int              `json:"version"`
	LastBlockNum     int64            `json:"last_block_num"`
	LastBlockHash    string           `json:"last_block_hash"`
	RecentBlocks     []BlockRef       `json:"recent_blocks"`
	Notified         []NotifiedRecord `json:"notified"`
	Outbox           []Pending        `json:"outbox"`
	ReceiptTasks     []ReceiptTask    `json:"receipt_tasks"`
	LastScanAt       int64            `json:"last_scan_at"`
	HeadBlockNum     int64            `json:"head_block_num"`
	WatchlistVersion string           `json:"watchlist_version"`
	WatchlistCount   int              `json:"watchlist_count"`
	UpdatedAt        int64            `json:"updated_at"`
}

type progressState struct {
	Version          int           `json:"version"`
	LastBlockNum     int64         `json:"last_block_num"`
	LastBlockHash    string        `json:"last_block_hash"`
	RecentBlocks     []BlockRef    `json:"recent_blocks"`
	ReceiptTasks     []ReceiptTask `json:"receipt_tasks,omitempty"`
	LastScanAt       int64         `json:"last_scan_at"`
	HeadBlockNum     int64         `json:"head_block_num"`
	WatchlistVersion string        `json:"watchlist_version"`
	WatchlistCount   int           `json:"watchlist_count"`
}

type alertState struct {
	Version   int              `json:"version"`
	Notified  []NotifiedRecord `json:"notified"`
	Outbox    []Pending        `json:"outbox"`
	UpdatedAt int64            `json:"updated_at"`
}

// Store owns the durable cursor, the notified-transaction index and the
// outgoing notification queue.
type Store struct {
	path         string
	progressPath string
	log          *log.Logger
	mu           sync.Mutex
	st           State
	known        map[string]struct{}
}

func OpenStore(path string, logger *log.Logger) (*Store, error) {
	s := &Store{
		path:         path,
		progressPath: filepath.Join(filepath.Dir(path), "progress.json"),
		log:          logger,
		st:           State{Version: stateVersion},
	}
	// state.json used to hold both progress and alerts; read it first so an
	// existing deployment upgrades in place.
	if raw, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(raw, &s.st); err != nil {
			return nil, fmt.Errorf("parse state %s: %w", path, err)
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read state: %w", err)
	}
	if raw, err := os.ReadFile(s.progressPath); err == nil {
		var p progressState
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, fmt.Errorf("parse progress %s: %w", s.progressPath, err)
		}
		s.st.LastBlockNum = p.LastBlockNum
		s.st.LastBlockHash = p.LastBlockHash
		s.st.RecentBlocks = p.RecentBlocks
		s.st.ReceiptTasks = p.ReceiptTasks
		s.st.LastScanAt = p.LastScanAt
		s.st.HeadBlockNum = p.HeadBlockNum
		s.st.WatchlistVersion = p.WatchlistVersion
		s.st.WatchlistCount = p.WatchlistCount
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read progress: %w", err)
	}
	if s.st.Version == 0 {
		s.st.Version = stateVersion
	}
	// State written before event ordering existed has no event key. The entry's
	// own key is still the correct ordering group.
	for i := range s.st.Outbox {
		if s.st.Outbox[i].EventKey == "" {
			s.st.Outbox[i].EventKey = s.st.Outbox[i].Key
		}
	}
	s.rebuildKnownLocked()
	return s, nil
}

func (s *Store) rebuildKnownLocked() {
	s.known = make(map[string]struct{}, len(s.st.Notified)+len(s.st.Outbox))
	for _, r := range s.st.Notified {
		s.known[r.Key] = struct{}{}
	}
	for _, p := range s.st.Outbox {
		s.known[p.Key] = struct{}{}
	}
}

func (s *Store) Snapshot() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.st
	out.RecentBlocks = append([]BlockRef(nil), s.st.RecentBlocks...)
	out.Notified = append([]NotifiedRecord(nil), s.st.Notified...)
	out.Outbox = append([]Pending(nil), s.st.Outbox...)
	out.ReceiptTasks = append([]ReceiptTask(nil), s.st.ReceiptTasks...)
	return out
}

func (s *Store) Cursor() (int64, string, []BlockRef) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.LastBlockNum, s.st.LastBlockHash, append([]BlockRef(nil), s.st.RecentBlocks...)
}

func (s *Store) SetCursor(num int64, hash string, recent []BlockRef, head int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.st.LastBlockNum = num
	s.st.LastBlockHash = hash
	if len(recent) > maxRecent {
		recent = recent[len(recent)-maxRecent:]
	}
	s.st.RecentBlocks = append([]BlockRef(nil), recent...)
	if head > 0 {
		s.st.HeadBlockNum = head
	}
	s.st.LastScanAt = time.Now().Unix()
	return s.saveProgressLocked()
}

// SetWatchlist records the version actually loaded by the running process, so
// the health check can tell a pending file edit from the running list.
func (s *Store) SetWatchlist(version string, count int) error {
	if version == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.st.WatchlistVersion == version && s.st.WatchlistCount == count {
		return nil
	}
	s.st.WatchlistVersion = version
	s.st.WatchlistCount = count
	return s.saveProgressLocked()
}

// EnqueueAlert records a new confirmed match and queues its notification. It
// returns false with no error when the same transaction/block was already
// handled, and an error when the alert could not be persisted. On error the
// in-memory state is rolled back so the block can be rescanned safely.
func (s *Store) EnqueueAlert(a Activity, text, phoneText string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.known[a.Key]; ok {
		return false, nil
	}
	if len(s.st.Outbox) >= maxOutbox {
		return false, ErrOutboxFull
	}
	s.st.Notified = append(s.st.Notified, NotifiedRecord{
		Key:        a.Key,
		TxID:       a.TxID,
		BlockNum:   a.BlockNum,
		BlockHash:  a.BlockHash,
		Owner:      a.Owner,
		Kind:       a.Kind,
		AmountSun:  a.AmountSun,
		NotifiedAt: time.Now().Unix(),
	})
	s.st.Outbox = append(s.st.Outbox, Pending{
		ID:          newID(),
		Key:         a.Key,
		EventKey:    a.Key,
		Kind:        "alert",
		Text:        text,
		PhoneText:   phoneText,
		CreatedAt:   time.Now().Unix(),
		NextAttempt: time.Now().Unix(),
	})
	s.known[a.Key] = struct{}{}
	if err := s.saveAlertsLocked(); err != nil {
		s.st.Notified = s.st.Notified[:len(s.st.Notified)-1]
		s.st.Outbox = s.st.Outbox[:len(s.st.Outbox)-1]
		delete(s.known, a.Key)
		return false, err
	}
	if len(s.st.Notified) > maxNotified {
		s.st.Notified = append([]NotifiedRecord(nil), s.st.Notified[len(s.st.Notified)-maxNotified:]...)
		s.rebuildKnownLocked()
		if err := s.saveAlertsLocked(); err != nil {
			s.log.Printf("save trimmed notified index: %v", err)
		}
	}
	return true, nil
}

// EnqueueCorrection queues a correction for an alert whose block was rolled
// back. Each transaction is corrected at most once.
func (s *Store) EnqueueCorrection(key, text, phoneText string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	idx := -1
	for i := range s.st.Notified {
		if s.st.Notified[i].Key == key {
			idx = i
			break
		}
	}
	if idx < 0 || s.st.Notified[idx].Corrected {
		return false, nil
	}
	if len(s.st.Outbox) >= maxOutbox {
		return false, ErrOutboxFull
	}
	s.st.Notified[idx].Corrected = true
	s.st.Outbox = append(s.st.Outbox, Pending{
		ID:          newID(),
		Key:         key + ":correction",
		EventKey:    key,
		Kind:        "correction",
		Text:        text,
		PhoneText:   phoneText,
		CreatedAt:   time.Now().Unix(),
		NextAttempt: time.Now().Unix(),
	})
	if err := s.saveAlertsLocked(); err != nil {
		s.st.Outbox = s.st.Outbox[:len(s.st.Outbox)-1]
		s.st.Notified[idx].Corrected = false
		return false, err
	}
	return true, nil
}

func (s *Store) NotifiedByKey(key string) (NotifiedRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.st.Notified {
		if r.Key == key {
			return r, true
		}
	}
	return NotifiedRecord{}, false
}

func (s *Store) NotifiedInRange(from, to int64) []NotifiedRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []NotifiedRecord
	for _, r := range s.st.Notified {
		if r.BlockNum >= from && r.BlockNum <= to {
			out = append(out, r)
		}
	}
	return out
}

func (s *Store) MaxNotifiedBlock() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var max int64
	for _, r := range s.st.Notified {
		if r.BlockNum > max {
			max = r.BlockNum
		}
	}
	return max
}

// Due returns notifications ready for delivery. Only the oldest pending
// notification of each event is eligible: a correction or verification must
// never overtake the alert it refers to, even when that alert is in backoff.
func (s *Store) Due(now int64, limit int) []Pending {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Pending, 0, limit)
	blocked := make(map[string]struct{}, limit)
	for _, p := range s.st.Outbox {
		event := p.EventKey
		if event == "" {
			event = p.Key
		}
		if _, ok := blocked[event]; ok {
			continue
		}
		// The first remaining entry of this event is the head even when it is
		// not due yet; later entries must wait for it.
		blocked[event] = struct{}{}
		if p.NextAttempt > now {
			continue
		}
		out = append(out, p)
		if len(out) >= limit {
			break
		}
	}
	return out
}

// Complete removes a delivered notification or schedules a retry.
func (s *Store) Complete(id string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, p := range s.st.Outbox {
		if p.ID != id {
			continue
		}
		if err == nil {
			s.st.Outbox = append(s.st.Outbox[:i], s.st.Outbox[i+1:]...)
		} else {
			p.Attempts++
			p.NextAttempt = time.Now().Unix() + int64(backoffFor(p.Attempts).Seconds())
			s.st.Outbox[i] = p
		}
		if saveErr := s.saveAlertsLocked(); saveErr != nil {
			s.log.Printf("save state: %v", saveErr)
		}
		return
	}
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

// EnqueueReceiptTask records a block whose receipts still need to be read. It
// is idempotent per block hash. When the backlog is at its ceiling the oldest
// task is dropped and returned, so the caller can report a visible coverage
// gap instead of silently losing the block.
func (s *Store) EnqueueReceiptTask(num int64, hash string) (ReceiptTask, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.st.ReceiptTasks {
		if s.st.ReceiptTasks[i].BlockNum == num && s.st.ReceiptTasks[i].BlockHash == hash {
			return ReceiptTask{}, false, nil
		}
	}
	var dropped ReceiptTask
	var didDrop bool
	if len(s.st.ReceiptTasks) >= maxReceiptTasks {
		dropped = s.st.ReceiptTasks[0]
		didDrop = true
		s.st.ReceiptTasks = append([]ReceiptTask(nil), s.st.ReceiptTasks[1:]...)
	}
	now := time.Now().Unix()
	s.st.ReceiptTasks = append(s.st.ReceiptTasks, ReceiptTask{
		BlockNum:    num,
		BlockHash:   hash,
		FirstSeen:   now,
		NextAttempt: now,
	})
	if err := s.saveProgressLocked(); err != nil {
		if len(s.st.ReceiptTasks) > 0 {
			s.st.ReceiptTasks = s.st.ReceiptTasks[:len(s.st.ReceiptTasks)-1]
		}
		if didDrop {
			s.st.ReceiptTasks = append([]ReceiptTask{dropped}, s.st.ReceiptTasks...)
		}
		return ReceiptTask{}, false, err
	}
	return dropped, didDrop, nil
}

func (s *Store) DueReceiptTasks(now int64, limit int) []ReceiptTask {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ReceiptTask, 0, limit)
	for _, t := range s.st.ReceiptTasks {
		if t.NextAttempt <= now {
			out = append(out, t)
			if len(out) >= limit {
				break
			}
		}
	}
	return out
}

// CompleteReceiptTask removes a successfully read block or schedules a retry.
func (s *Store) CompleteReceiptTask(num int64, hash string, failed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, t := range s.st.ReceiptTasks {
		if t.BlockNum != num || t.BlockHash != hash {
			continue
		}
		if !failed {
			s.st.ReceiptTasks = append(s.st.ReceiptTasks[:i], s.st.ReceiptTasks[i+1:]...)
		} else {
			t.Attempts++
			t.NextAttempt = time.Now().Unix() + int64(backoffFor(t.Attempts).Seconds())
			s.st.ReceiptTasks[i] = t
		}
		if err := s.saveProgressLocked(); err != nil {
			s.log.Printf("save receipt task state: %v", err)
		}
		return
	}
}

func (s *Store) ReceiptStats() (pending int, oldest int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pending = len(s.st.ReceiptTasks)
	for _, t := range s.st.ReceiptTasks {
		if oldest == 0 || t.FirstSeen < oldest {
			oldest = t.FirstSeen
		}
	}
	return pending, oldest
}

func (s *Store) saveAlertsLocked() error {
	s.st.Version = stateVersion
	s.st.UpdatedAt = time.Now().Unix()
	raw, err := json.MarshalIndent(alertState{
		Version:   stateVersion,
		Notified:  s.st.Notified,
		Outbox:    s.st.Outbox,
		UpdatedAt: s.st.UpdatedAt,
	}, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(s.path, raw)
}

func (s *Store) saveProgressLocked() error {
	raw, err := json.MarshalIndent(progressState{
		Version:          stateVersion,
		LastBlockNum:     s.st.LastBlockNum,
		LastBlockHash:    s.st.LastBlockHash,
		RecentBlocks:     s.st.RecentBlocks,
		ReceiptTasks:     s.st.ReceiptTasks,
		LastScanAt:       s.st.LastScanAt,
		HeadBlockNum:     s.st.HeadBlockNum,
		WatchlistVersion: s.st.WatchlistVersion,
		WatchlistCount:   s.st.WatchlistCount,
	}, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(s.progressPath, raw)
}

func writeFileAtomic(path string, raw []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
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
