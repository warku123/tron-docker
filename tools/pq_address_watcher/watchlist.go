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

// WatchEntry is one candidate address and its human-readable label.
type WatchEntry struct {
	Address string
	Label   string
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
		label := strings.Join(fields[1:], " ")
		entries = append(entries, WatchEntry{Address: addr, Label: label})
	}
	if err := scanner.Err(); err != nil {
		return nil, "", fmt.Errorf("read watchlist: %w", err)
	}
	if len(entries) == 0 {
		return nil, "", fmt.Errorf("watchlist %s contains no valid addresses", path)
	}

	sorted := make([]string, 0, len(entries))
	for _, e := range entries {
		sorted = append(sorted, e.Address)
	}
	sort.Strings(sorted)
	sum := sha256.Sum256([]byte(strings.Join(sorted, "\n")))
	return entries, hex.EncodeToString(sum[:])[:12], nil
}
