package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// WatchEntry is one candidate address, its human-readable label and an
// optional per-address TRX alert threshold.
type WatchEntry struct {
	Address   string
	Label     string
	MinTRXSun *int64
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

func looksLikeAmount(s string) bool {
	if s == "" {
		return false
	}
	dot := false
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9':
		case r == '.' && !dot:
			dot = true
		default:
			return false
		}
	}
	return true
}

func parseWatchlistFile(path string) ([]WatchEntry, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, "", fmt.Errorf("read watchlist: %w", err)
	}
	defer f.Close()

	var (
		entries []WatchEntry
		seen    = map[string]struct{}{}
		lineNo  int
	)
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		lineNo++
		line := scanner.Text()
		if idx := strings.IndexByte(line, '#'); idx >= 0 {
			line = line[:idx]
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		addr := fields[0]
		if err := ValidateAddress(addr); err != nil {
			return nil, "", fmt.Errorf("%s:%d: %w", path, lineNo, err)
		}
		if _, ok := seen[addr]; ok {
			continue
		}
		seen[addr] = struct{}{}
		var (
			labelParts []string
			minSun     *int64
		)
		for i, field := range fields[1:] {
			if strings.HasPrefix(field, "min_trx=") {
				if minSun != nil {
					return nil, "", fmt.Errorf("%s:%d: multiple thresholds", path, lineNo)
				}
				sun, err := ParseTRXToSun(strings.TrimPrefix(field, "min_trx="))
				if err != nil {
					return nil, "", fmt.Errorf("%s:%d: min_trx: %w", path, lineNo, err)
				}
				minSun = &sun
				continue
			}
			// Column form: ADDRESS  MIN_TRX  [LABEL]. The second token is the
			// threshold when it looks like an amount.
			if i == 0 && minSun == nil && looksLikeAmount(field) {
				sun, err := ParseTRXToSun(field)
				if err != nil {
					return nil, "", fmt.Errorf("%s:%d: min_trx: %w", path, lineNo, err)
				}
				minSun = &sun
				continue
			}
			labelParts = append(labelParts, field)
		}
		entries = append(entries, WatchEntry{
			Address:   addr,
			Label:     strings.Join(labelParts, " "),
			MinTRXSun: minSun,
		})
	}
	if err := scanner.Err(); err != nil {
		return nil, "", fmt.Errorf("read watchlist: %w", err)
	}
	if len(entries) == 0 {
		return nil, "", fmt.Errorf("watchlist %s contains no valid addresses", path)
	}

	items := make([]string, 0, len(entries))
	for _, e := range entries {
		item := e.Address + "\x00" + e.Label
		if e.MinTRXSun != nil {
			item += fmt.Sprintf("\x00min_trx=%d", *e.MinTRXSun)
		}
		items = append(items, item)
	}
	sort.Strings(items)
	sum := sha256.Sum256([]byte(strings.Join(items, "\n")))
	return entries, hex.EncodeToString(sum[:])[:12], nil
}
