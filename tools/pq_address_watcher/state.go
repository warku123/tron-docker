package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	stateVersion = 1
	maxNotified  = 2000
	maxOutbox    = 10000
	maxRecent    = 128
)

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
	Kind        string `json:"kind"`
	Text        string `json:"text"`
	PhoneText   string `json:"phone_text,omitempty"`
	CreatedAt   int64  `json:"created_at"`
	Attempts    int    `json:"attempts"`
	NextAttempt int64  `json:"next_attempt"`
}

type State struct {
	Version       int              `json:"version"`
	LastBlockNum  int64            `json:"last_block_num"`
	LastBlockHash string           `json:"last_block_hash"`
	RecentBlocks  []BlockRef       `json:"recent_blocks"`
	Notified      []NotifiedRecord `json:"notified"`
	Outbox        []Pending        `json:"outbox"`
	UpdatedAt     int64            `json:"updated_at"`
}

// Store owns the durable cursor, the notified-transaction index and the
// outgoing notification queue.
type Store struct {
	path  string
	log   *log.Logger
	mu    sync.Mutex
	st    State
	known map[string]struct{}
}

func OpenStore(path string, logger *log.Logger) (*Store, error) {
	s := &Store{path: path, log: logger, st: State{Version: stateVersion}}
	if raw, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(raw, &s.st); err != nil {
			return nil, fmt.Errorf("parse state %s: %w", path, err)
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read state: %w", err)
	}
	if s.st.Version == 0 {
		s.st.Version = stateVersion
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
	return out
}

func (s *Store) Cursor() (int64, string, []BlockRef) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.LastBlockNum, s.st.LastBlockHash, append([]BlockRef(nil), s.st.RecentBlocks...)
}

func (s *Store) SetCursor(num int64, hash string, recent []BlockRef) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.st.LastBlockNum = num
	s.st.LastBlockHash = hash
	if len(recent) > maxRecent {
		recent = recent[len(recent)-maxRecent:]
	}
	s.st.RecentBlocks = append([]BlockRef(nil), recent...)
	return s.saveLocked()
}

// EnqueueAlert records a new confirmed match and queues its notification.
// It returns false when the same transaction/block was already handled.
func (s *Store) EnqueueAlert(a Activity, text, phoneText string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.known[a.Key]; ok {
		return false
	}
	if len(s.st.Outbox) >= maxOutbox {
		s.log.Printf("outbox is full (%d pending); dropping alert for %s", len(s.st.Outbox), a.Key)
		return false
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
	if len(s.st.Notified) > maxNotified {
		s.st.Notified = append([]NotifiedRecord(nil), s.st.Notified[len(s.st.Notified)-maxNotified:]...)
		s.rebuildKnownLocked()
	}
	s.st.Outbox = append(s.st.Outbox, Pending{
		ID:          newID(),
		Key:         a.Key,
		Kind:        "alert",
		Text:        text,
		PhoneText:   phoneText,
		CreatedAt:   time.Now().Unix(),
		NextAttempt: time.Now().Unix(),
	})
	s.known[a.Key] = struct{}{}
	if err := s.saveLocked(); err != nil {
		s.log.Printf("save state: %v", err)
	}
	return true
}

// EnqueueCorrection queues a correction for an alert whose block was rolled
// back. Each transaction is corrected at most once.
func (s *Store) EnqueueCorrection(key, text, phoneText string) bool {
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
		return false
	}
	if len(s.st.Outbox) >= maxOutbox {
		s.log.Printf("outbox is full (%d pending); dropping correction for %s", len(s.st.Outbox), key)
		return false
	}
	s.st.Notified[idx].Corrected = true
	s.st.Outbox = append(s.st.Outbox, Pending{
		ID:          newID(),
		Key:         key + ":correction",
		Kind:        "correction",
		Text:        text,
		PhoneText:   phoneText,
		CreatedAt:   time.Now().Unix(),
		NextAttempt: time.Now().Unix(),
	})
	if err := s.saveLocked(); err != nil {
		s.log.Printf("save state: %v", err)
	}
	return true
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
		if saveErr := s.saveLocked(); saveErr != nil {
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

func (s *Store) saveLocked() error {
	s.st.Version = stateVersion
	s.st.UpdatedAt = time.Now().Unix()
	raw, err := json.MarshalIndent(s.st, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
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
