package main

import (
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// WatchEntry is one candidate address and its per-address alert thresholds.
type WatchEntry struct {
	Address    string
	MinTRXSun  int64
	MinUSDTRaw int64
	Dormant    bool
}

// Watchlist is a hot-reloadable set of candidate addresses.
type Watchlist struct {
	path    string
	mu      sync.RWMutex
	entries []WatchEntry
	byAddr  map[string]WatchEntry
	version string
	modTime time.Time
	size    int64
}

func LoadWatchlist(path string) (*Watchlist, error) {
	w := &Watchlist{path: path, byAddr: map[string]WatchEntry{}}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("read watchlist: %w", err)
	}
	entries, version, err := parseWatchlistFile(path)
	if err != nil {
		return nil, err
	}
	w.entries = entries
	w.version = version
	w.modTime = info.ModTime()
	w.size = info.Size()
	for _, e := range entries {
		w.byAddr[e.Address] = e
	}
	return w, nil
}

// Reload re-reads the file when its mtime or size changed. A malformed file
// keeps the previous list in place so an editing mistake cannot blind the
// watcher.
func (w *Watchlist) Reload() (bool, error) {
	info, err := os.Stat(w.path)
	if err != nil {
		return false, err
	}
	w.mu.RLock()
	unchanged := info.ModTime().Equal(w.modTime) && info.Size() == w.size
	w.mu.RUnlock()
	if unchanged {
		return false, nil
	}
	entries, version, err := parseWatchlistFile(w.path)
	if err != nil {
		return false, err
	}
	byAddr := make(map[string]WatchEntry, len(entries))
	for _, e := range entries {
		byAddr[e.Address] = e
	}
	w.mu.Lock()
	w.entries = entries
	w.byAddr = byAddr
	w.version = version
	w.modTime = info.ModTime()
	w.size = info.Size()
	w.mu.Unlock()
	return true, nil
}

func (w *Watchlist) Lookup(addr string) (WatchEntry, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	e, ok := w.byAddr[addr]
	return e, ok
}

func (w *Watchlist) Len() int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return len(w.entries)
}

func (w *Watchlist) Version() string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.version
}

func (w *Watchlist) Entries() []WatchEntry {
	w.mu.RLock()
	defer w.mu.RUnlock()
	out := make([]WatchEntry, len(w.entries))
	copy(out, w.entries)
	return out
}

// parseWatchlistFile reads CSV with the columns address,min_trx,min_usdt[,dormant].
// A header row is optional, blank lines are ignored, and lines starting with
// '#' are comments. Both thresholds are required and are decimal amounts.
func parseWatchlistFile(path string) ([]WatchEntry, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, "", fmt.Errorf("read watchlist: %w", err)
	}
	defer f.Close()

	r := csv.NewReader(f)
	r.Comment = '#'
	r.TrimLeadingSpace = true
	r.FieldsPerRecord = -1

	var (
		entries []WatchEntry
		seen    = map[string]struct{}{}
	)
	for {
		record, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, "", fmt.Errorf("read watchlist %s: %w", path, err)
		}
		if len(record) == 0 {
			continue
		}
		line, _ := r.FieldPos(0)
		fields := make([]string, len(record))
		empty := true
		for i, field := range record {
			fields[i] = strings.TrimSpace(field)
			if fields[i] != "" {
				empty = false
			}
		}
		if empty {
			continue
		}
		fields[0] = strings.TrimPrefix(fields[0], "\ufeff")
		if strings.EqualFold(fields[0], "address") {
			continue
		}
		if len(fields) != 3 && len(fields) != 4 {
			return nil, "", fmt.Errorf("%s:%d: want address,min_trx,min_usdt", path, line)
		}
		dormant := false
		if len(fields) == 4 {
			switch strings.ToLower(fields[3]) {
			case "true":
				dormant = true
			case "", "false":
			default:
				return nil, "", fmt.Errorf("%s:%d: dormant must be true or false", path, line)
			}
		}
		addr := fields[0]
		if err := ValidateAddress(addr); err != nil {
			return nil, "", fmt.Errorf("%s:%d: %w", path, line, err)
		}
		if _, ok := seen[addr]; ok {
			return nil, "", fmt.Errorf("%s:%d: duplicate address %s", path, line, addr)
		}
		trxSun, err := ParseTRXToSun(fields[1])
		if err != nil {
			return nil, "", fmt.Errorf("%s:%d: min_trx: %w", path, line, err)
		}
		usdtRaw, err := ParseUSDTToRaw(fields[2])
		if err != nil {
			return nil, "", fmt.Errorf("%s:%d: min_usdt: %w", path, line, err)
		}
		seen[addr] = struct{}{}
		entries = append(entries, WatchEntry{
			Address:    addr,
			Dormant:    dormant,
			MinTRXSun:  trxSun,
			MinUSDTRaw: usdtRaw,
		})
	}
	if len(entries) == 0 {
		return nil, "", fmt.Errorf("watchlist %s contains no valid addresses", path)
	}

	items := make([]string, 0, len(entries))
	for _, e := range entries {
		row := fmt.Sprintf("%s|%d|%d", e.Address, e.MinTRXSun, e.MinUSDTRaw)
		if e.Dormant {
			row += "|dormant"
		}
		items = append(items, row)
	}
	sort.Strings(items)
	sum := sha256.Sum256([]byte(strings.Join(items, "\n")))
	return entries, hex.EncodeToString(sum[:])[:12], nil
}
