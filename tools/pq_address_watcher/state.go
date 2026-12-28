package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	stateVersion    = 3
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
	Num    int64  `json:"num"`
	Hash   string `json:"hash"`
	TimeMS int64  `json:"time_ms,omitempty"`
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
	Context    string `json:"context,omitempty"`
	SlackOnly  bool   `json:"slack_only,omitempty"`
}

type Pending struct {
	ID          string `json:"id"`
	Key         string `json:"key"`
	EventKey    string `json:"event_key,omitempty"`
	Kind        string `json:"kind"`
	Text        string `json:"text"`
	Phone       bool   `json:"phone,omitempty"`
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
	Version          int                           `json:"version"`
	LastBlockNum     int64                         `json:"last_block_num"`
	LastBlockHash    string                        `json:"last_block_hash"`
	RecentBlocks     []BlockRef                    `json:"recent_blocks"`
	IncidentSince    int64                         `json:"incident_since,omitempty"`
	Notified         []NotifiedRecord              `json:"notified"`
	Outbox           []Pending                     `json:"outbox"`
	Permissions      map[string]permissionSnapshot `json:"permissions,omitempty"`
	HeadTimeMS       int64                         `json:"head_time_ms,omitempty"`
	ReceiptRanges    []ReceiptRange                `json:"receipt_ranges,omitempty"`
	ReceiptTasks     []ReceiptTask                 `json:"receipt_tasks"`
	LastScanAt       int64                         `json:"last_scan_at"`
	HeadBlockNum     int64                         `json:"head_block_num"`
	WatchlistVersion string                        `json:"watchlist_version"`
	WatchlistCount   int                           `json:"watchlist_count"`
	UpdatedAt        int64                         `json:"updated_at"`
}

type progressState struct {
	Version          int                           `json:"version"`
	LastBlockNum     int64                         `json:"last_block_num"`
	LastBlockHash    string                        `json:"last_block_hash"`
	RecentBlocks     []BlockRef                    `json:"recent_blocks"`
	Permissions      map[string]permissionSnapshot `json:"permissions,omitempty"`
	HeadTimeMS       int64                         `json:"head_time_ms,omitempty"`
	ReceiptRanges    []ReceiptRange                `json:"receipt_ranges,omitempty"`
	ReceiptTasks     []ReceiptTask                 `json:"receipt_tasks,omitempty"`
	LastScanAt       int64                         `json:"last_scan_at"`
	HeadBlockNum     int64                         `json:"head_block_num"`
	WatchlistVersion string                        `json:"watchlist_version"`
	WatchlistCount   int                           `json:"watchlist_count"`
}

type alertState struct {
	IncidentSince int64            `json:"incident_since,omitempty"`
	Version       int              `json:"version"`
	Notified      []NotifiedRecord `json:"notified"`
	Outbox        []Pending        `json:"outbox"`
	UpdatedAt     int64            `json:"updated_at"`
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
		s.st.Permissions = p.Permissions
		for addr, v := range s.st.Permissions {
			if v.Height > p.LastBlockNum {
				delete(s.st.Permissions, addr)
			}
		}
		s.st.HeadTimeMS = p.HeadTimeMS
		s.st.ReceiptRanges = p.ReceiptRanges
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
	// Migrate legacy combined deliveries, preserving event order on both channels.
	// Operational notices from older versions are not delivered: only account
	// alerts and their corrections belong in the webhook outbox.
	old := s.st.Outbox
	s.st.Outbox = nil
	for _, p := range old {
		if p.Kind == "monitor" || p.Kind == KindReceiptGap {
			continue
		}
		s.appendDelivery(p)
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
	out.Permissions = maps.Clone(s.st.Permissions)
	out.RecentBlocks = append([]BlockRef(nil), s.st.RecentBlocks...)
	out.Notified = append([]NotifiedRecord(nil), s.st.Notified...)
	out.Outbox = append([]Pending(nil), s.st.Outbox...)
	out.ReceiptRanges = append([]ReceiptRange(nil), s.st.ReceiptRanges...)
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
	if num < s.st.LastBlockNum {
		for addr, p := range s.st.Permissions {
			if p.Height > num {
				delete(s.st.Permissions, addr)
			}
		}
	}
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
	// An address can leave and rejoin the list after unobserved changes.
	// Only the suffix changes when operators edit labels or thresholds.
	oldList, _, _ := strings.Cut(s.st.WatchlistVersion, ".")
	newList, _, _ := strings.Cut(version, ".")
	if oldList != newList {
		s.st.Permissions = nil
	}
	s.st.WatchlistVersion = version
	s.st.WatchlistCount = count
	return s.saveProgressLocked()
}

// Each destination has its own durable retry clock and ordering group.
func (s *Store) appendDelivery(p Pending) {
	if p.Phone || p.PhoneText == "" {
		s.st.Outbox = append(s.st.Outbox, p)
		return
	}
	phone := p
	phone.ID = newID()
	phone.Phone = true
	phone.Text = ""
	phone.NextAttempt = phone.CreatedAt
	phone.Attempts = 0
	p.PhoneText = ""
	s.st.Outbox = append(s.st.Outbox, p, phone)
}

func (s *Store) full(phoneText string) bool {
	count := 1
	if phoneText != "" {
		count++
	}
	return len(s.st.Outbox)+count > maxOutbox
}

// EnqueueAlert records a new confirmed match and queues its notification. It
// returns false with no error when the same transaction/block was already
// handled, and an error when the alert could not be persisted. On error the
// in-memory state is rolled back so the block can be rescanned safely.
func (s *Store) EnqueueAlert(a Activity, text, phoneText string) (bool, error) {
	return s.enqueueAlert(a, text, phoneText, false, "")
}

func (s *Store) enqueueAlert(a Activity, text, phoneText string, slackOnly bool, context string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.known[a.Key]; ok {
		return false, nil
	}
	if s.full(phoneText) {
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
		Context:    context,
		SlackOnly:  slackOnly,
	})
	before := len(s.st.Outbox)
	s.appendDelivery(Pending{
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
		s.st.Outbox = s.st.Outbox[:before]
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
	if s.full(phoneText) {
		return false, ErrOutboxFull
	}
	s.st.Notified[idx].Corrected = true
	before := len(s.st.Outbox)
	s.appendDelivery(Pending{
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
		s.st.Outbox = s.st.Outbox[:before]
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

// Due returns Slack notifications ready for delivery. Only the oldest pending
// notification of each event is eligible: a correction or verification must
// never overtake the alert it refers to, even when that alert is in backoff.
func (s *Store) Due(now int64, limit int) []Pending {
	return s.dueChannel(now, limit, false)
}

func (s *Store) dueChannel(now int64, limit int, phone bool) []Pending {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Pending, 0, limit)
	blocked := make(map[string]struct{}, limit)
	for _, p := range s.st.Outbox {
		if p.Phone != phone {
			continue
		}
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

// Overflow ranges store heights only. On promotion the worker resolves the
// current canonical hash and verifies it again before sending any alert.
type ReceiptRange struct {
	From      int64 `json:"from"`
	To        int64 `json:"to"`
	FirstSeen int64 `json:"first_seen"`
}

func (s *Store) EnqueueReceiptTask(num int64, hash string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range s.st.ReceiptTasks {
		if t.BlockNum == num && (t.BlockHash == hash || t.BlockHash == "") {
			return nil
		}
	}
	for _, r := range s.st.ReceiptRanges {
		if num >= r.From && num <= r.To {
			return nil
		}
	}
	now := time.Now().Unix()
	if len(s.st.ReceiptTasks) >= maxReceiptTasks {
		before := s.st.ReceiptRanges
		n := len(before)
		extended := n > 0 && before[n-1].To+1 == num
		if extended {
			s.st.ReceiptRanges[n-1].To = num
		} else {
			s.st.ReceiptRanges = append(before, ReceiptRange{From: num, To: num, FirstSeen: now})
		}
		if err := s.saveProgressLocked(); err != nil {
			s.st.ReceiptRanges = before
			if extended {
				s.st.ReceiptRanges[n-1].To--
			}
			return err
		}
		return nil
	}
	s.st.ReceiptTasks = append(s.st.ReceiptTasks, ReceiptTask{BlockNum: num, BlockHash: hash, FirstSeen: now, NextAttempt: now})
	if err := s.saveProgressLocked(); err != nil {
		s.st.ReceiptTasks = s.st.ReceiptTasks[:len(s.st.ReceiptTasks)-1]
		return err
	}
	return nil
}

func (s *Store) promoteReceipt() {
	if len(s.st.ReceiptRanges) == 0 {
		return
	}
	r := &s.st.ReceiptRanges[0]
	s.st.ReceiptTasks = append(s.st.ReceiptTasks, ReceiptTask{BlockNum: r.From, FirstSeen: r.FirstSeen})
	r.From++
	if r.From > r.To {
		s.st.ReceiptRanges = s.st.ReceiptRanges[1:]
	}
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
			s.promoteReceipt()
		} else {
			t.Attempts++
			t.NextAttempt = time.Now().Unix() + int64(backoffFor(t.Attempts).Seconds())
			copy(s.st.ReceiptTasks[i:], s.st.ReceiptTasks[i+1:])
			s.st.ReceiptTasks[len(s.st.ReceiptTasks)-1] = t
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
	for _, r := range s.st.ReceiptRanges {
		pending += int(r.To - r.From + 1)
		if oldest == 0 || r.FirstSeen < oldest {
			oldest = r.FirstSeen
		}
	}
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
		IncidentSince: s.st.IncidentSince,
		Version:       stateVersion,
		Notified:      s.st.Notified,
		Outbox:        s.st.Outbox,
		UpdatedAt:     s.st.UpdatedAt,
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
		ReceiptRanges:    s.st.ReceiptRanges,
		Permissions:      s.st.Permissions,
		HeadTimeMS:       s.st.HeadTimeMS,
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
