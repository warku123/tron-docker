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
TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t  100  cold-wallet-1
T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb  250.5  quiet-wallet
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
	if !ok || e.Label != "cold-wallet-1" || e.MinTRXSun == nil || *e.MinTRXSun != 100_000_000 {
		t.Fatalf("unexpected lookup result: %+v ok=%v", e, ok)
	}
	e, ok = w.Lookup("T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb")
	if !ok || e.Label != "quiet-wallet" || e.MinTRXSun == nil || *e.MinTRXSun != 250_500_000 {
		t.Fatalf("unexpected threshold override: %+v ok=%v", e, ok)
	}
	if len(w.Version()) != 12 {
		t.Fatalf("unexpected version %q", w.Version())
	}
}

func TestWatchlistThresholdsAreIndependentPerAddress(t *testing.T) {
	path := writeTempWatchlist(t, ""+
		"TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t  100  shared-label\n"+
		"T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb  100000  shared-label\n")
	w, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := w.Lookup("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t")
	b, _ := w.Lookup("T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb")
	if a.MinTRXSun == nil || b.MinTRXSun == nil || *a.MinTRXSun != 100_000_000 || *b.MinTRXSun != 100_000_000_000 {
		t.Fatalf("thresholds are not independent: a=%+v b=%+v", a, b)
	}
}

func TestWatchlistAcceptsLegacyKeyValueThreshold(t *testing.T) {
	path := writeTempWatchlist(t, "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t  exchange  min_trx=500\n")
	w, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	e, _ := w.Lookup("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t")
	if e.MinTRXSun == nil || *e.MinTRXSun != 500_000_000 {
		t.Fatalf("legacy threshold not parsed: %+v", e)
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

func TestWatchlistRejectsInvalidThreshold(t *testing.T) {
	path := writeTempWatchlist(t, "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t  min_trx=-1\n")
	if _, err := LoadWatchlist(path); err == nil {
		t.Fatal("expected an invalid min_trx to be rejected")
	}
	path = writeTempWatchlist(t, "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t  1.0000001  bad\n")
	if _, err := LoadWatchlist(path); err == nil {
		t.Fatal("expected an over-precise threshold column to be rejected")
	}
	path = writeTempWatchlist(t, "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t  100  min_trx=200  duplicate\n")
	if _, err := LoadWatchlist(path); err == nil {
		t.Fatal("expected duplicate thresholds to be rejected")
	}
}

func TestWatchlistVersionChangesWithThreshold(t *testing.T) {
	addr := "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
	path := writeTempWatchlist(t, addr+"  100  cold\n")
	w, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	first := w.Version()
	if err := os.WriteFile(path, []byte(addr+"  500  cold\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	changed, err := w.Reload()
	if err != nil {
		t.Fatal(err)
	}
	if !changed || w.Version() == first {
		t.Fatalf("threshold edit did not change the version (changed=%v version=%s)", changed, w.Version())
	}
	e, _ := w.Lookup(addr)
	if e.MinTRXSun == nil || *e.MinTRXSun != 500_000_000 {
		t.Fatalf("threshold not reloaded: %+v", e)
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
