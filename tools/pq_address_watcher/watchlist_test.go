package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTempWatchlist(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "watchlist.csv")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadWatchlistCSV(t *testing.T) {
	path := writeTempWatchlist(t, `# candidate accounts
address,min_trx,min_usdt
TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,100,1000
T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb,250.5,0
`)
	w, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	if w.Len() != 2 {
		t.Fatalf("got %d entries, want 2", w.Len())
	}
	e, ok := w.Lookup("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t")
	if !ok || e.MinTRXSun != 100_000_000 || e.MinUSDTRaw != 1_000_000_000 {
		t.Fatalf("unexpected first entry: %+v ok=%v", e, ok)
	}
	e, ok = w.Lookup("T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb")
	if !ok || e.MinTRXSun != 250_500_000 || e.MinUSDTRaw != 0 {
		t.Fatalf("unexpected second entry: %+v ok=%v", e, ok)
	}
	if len(w.Version()) != 12 {
		t.Fatalf("unexpected version %q", w.Version())
	}
}

func TestLoadWatchlistWithoutHeader(t *testing.T) {
	path := writeTempWatchlist(t, "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,0,0\n")
	w, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	e, _ := w.Lookup("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t")
	if e.MinTRXSun != 0 || e.MinUSDTRaw != 0 {
		t.Fatalf("unexpected zero thresholds: %+v", e)
	}
}

func TestWatchlistThresholdsAreIndependentPerAddress(t *testing.T) {
	path := writeTempWatchlist(t, "address,min_trx,min_usdt\n"+
		"TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,100,1000\n"+
		"T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb,100000,10000000\n")
	w, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := w.Lookup("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t")
	b, _ := w.Lookup("T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb")
	if a.MinTRXSun != 100_000_000 || b.MinTRXSun != 100_000_000_000 {
		t.Fatalf("TRX thresholds are not independent: a=%+v b=%+v", a, b)
	}
	if a.MinUSDTRaw != 1_000_000_000 || b.MinUSDTRaw != 10_000_000_000_000 {
		t.Fatalf("USDT thresholds are not independent: a=%+v b=%+v", a, b)
	}
}

func TestWatchlistRejectsMalformedRows(t *testing.T) {
	cases := []string{
		"TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,100\n",
		"TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,100,1000,extra\n",
		"TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,-1,1000\n",
		"TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,100,1.0000001\n",
		"TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6u,100,1000\n",
		"TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,100,1000\nTR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,200,2000\n",
	}
	for _, content := range cases {
		path := writeTempWatchlist(t, content)
		if _, err := LoadWatchlist(path); err == nil {
			t.Fatalf("expected malformed watchlist to be rejected: %q", content)
		}
	}
}

func TestWatchlistRejectsEmptyList(t *testing.T) {
	path := writeTempWatchlist(t, "# only comments\naddress,min_trx,min_usdt\n")
	if _, err := LoadWatchlist(path); err == nil {
		t.Fatal("expected an empty watchlist to be rejected")
	}
}

func TestWatchlistReloadKeepsOldOnError(t *testing.T) {
	path := writeTempWatchlist(t, "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,100,1000\n")
	w, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("not-a-address,100,1000\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Reload(); err == nil {
		t.Fatal("expected reload to fail")
	}
	if w.Len() != 1 {
		t.Fatalf("old list should be kept, got %d entries", w.Len())
	}
}

func TestWatchlistVersionChangesWithThresholds(t *testing.T) {
	addr := "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
	path := writeTempWatchlist(t, addr+",100,1000\n")
	w, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	first := w.Version()
	if err := os.WriteFile(path, []byte(addr+",500,2000\n"), 0o644); err != nil {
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
	if e.MinTRXSun != 500_000_000 || e.MinUSDTRaw != 2_000_000_000 {
		t.Fatalf("thresholds not reloaded: %+v", e)
	}
}

func TestWatchlistVersionChangesWithContent(t *testing.T) {
	path := writeTempWatchlist(t, "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,0,0\n")
	w, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	first := w.Version()
	if err := os.WriteFile(path, []byte(strings.Join([]string{
		"TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t,0,0",
		"T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb,0,0",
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
