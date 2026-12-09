package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTempWatchlist(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "watchlist.txt")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadWatchlist(t *testing.T) {
	path := writeTempWatchlist(t, `
# candidate accounts
TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t  cold-wallet-1
T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb  # inline comment
TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t  duplicate-entry
`)
	w, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	if w.Len() != 2 {
		t.Fatalf("got %d entries, want 2", w.Len())
	}
	e, ok := w.Lookup("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t")
	if !ok || e.Label != "cold-wallet-1" {
		t.Fatalf("unexpected lookup result: %+v ok=%v", e, ok)
	}
	if _, ok := w.Lookup("T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"); !ok {
		t.Fatal("second address missing")
	}
	if len(w.Version()) != 12 {
		t.Fatalf("unexpected version %q", w.Version())
	}
}

func TestWatchlistRejectsInvalidAddress(t *testing.T) {
	path := writeTempWatchlist(t, "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6u bad\n")
	if _, err := LoadWatchlist(path); err == nil {
		t.Fatal("expected a checksum error")
	}
}

func TestWatchlistRejectsEmptyList(t *testing.T) {
	path := writeTempWatchlist(t, "# only comments\n\n")
	if _, err := LoadWatchlist(path); err == nil {
		t.Fatal("expected an empty watchlist to be rejected")
	}
}

func TestWatchlistReloadKeepsOldOnError(t *testing.T) {
	path := writeTempWatchlist(t, "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t\n")
	w, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("not-an-address\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Reload(); err == nil {
		t.Fatal("expected reload to fail")
	}
	if w.Len() != 1 {
		t.Fatalf("old list should be kept, got %d entries", w.Len())
	}
}

func TestWatchlistVersionChangesWithContent(t *testing.T) {
	path := writeTempWatchlist(t, "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t\n")
	w, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	first := w.Version()
	if err := os.WriteFile(path, []byte(strings.Join([]string{
		"TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t",
		"T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb",
	}, "\n")), 0o644); err != nil {
		t.Fatal(err)
	}
	changed, err := w.Reload()
	if err != nil {
		t.Fatal(err)
	}
	if !changed || w.Version() == first || w.Len() != 2 {
		t.Fatalf("reload did not update the list (changed=%v version=%s len=%d)", changed, w.Version(), w.Len())
	}
}
