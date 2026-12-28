package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"
)

// WatchEntry is one candidate address and its per-address alert thresholds.
type WatchEntry struct {
	Address    string
	MinTRXSun  int64
	MinUSDTRaw int64
	Dormant    bool
	Template   alertTemplate
	Category   string
	Policy     *MonitoringPolicy
	Label      string
}

// Watchlist is a hot-reloadable set of candidate addresses.
type Watchlist struct {
	path         string
	mu           sync.RWMutex
	entries      []WatchEntry
	byAddr       map[string]WatchEntry
	version      string
	files        [3][sha256.Size]byte
	hasTemplates bool
	hasPolicies  bool
}

func LoadWatchlist(path string) (*Watchlist, error) {
	w := &Watchlist{path: path}
	if _, err := w.Reload(); err != nil {
		return nil, err
	}
	return w, nil
}

// Validate the watchlist and its configuration before publishing changes.
// Content hashes also catch atomic replacements with the same size and mtime.
func (w *Watchlist) Reload() (bool, error) {
	csvData, err := os.ReadFile(w.path)
	if err != nil {
		return false, fmt.Errorf("read watchlist: %w", err)
	}
	path := filepath.Join(filepath.Dir(w.path), templateFile)
	data, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return false, fmt.Errorf("read alert templates: %w", err)
	}
	policyData, policyErr := os.ReadFile(filepath.Join(filepath.Dir(w.path), policyFile))
	if policyErr != nil && !os.IsNotExist(policyErr) {
		return false, fmt.Errorf("read policies: %w", policyErr)
	}
	files := [3][sha256.Size]byte{sha256.Sum256(csvData), sha256.Sum256(data), sha256.Sum256(policyData)}
	w.mu.RLock()
	missing := w.hasTemplates && os.IsNotExist(err)
	missingPolicy := w.hasPolicies && os.IsNotExist(policyErr)
	unchanged := files == w.files && (data != nil) == w.hasTemplates && (policyData != nil) == w.hasPolicies
	w.mu.RUnlock()
	if missing {
		return false, fmt.Errorf("read alert templates: %w", err)
	}
	if missingPolicy {
		return false, fmt.Errorf("read policies: %w", policyErr)
	}
	if unchanged {
		return false, nil
	}
	templates, err := parseTemplates(data)
	if err != nil {
		return false, fmt.Errorf("%s: %w", path, err)
	}
	policies, err := parsePolicies(policyData)
	if err != nil {
		return false, fmt.Errorf("%s: %w", policyFile, err)
	}
	entries, version, err := parseWatchlist(w.path, csvData, templates, policies)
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
	w.files = files
	w.hasTemplates = data != nil
	w.hasPolicies = policyData != nil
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

// Category lists require an explicit header. Legacy lists can omit it.
func parseWatchlist(path string, data []byte, templates map[string]alertTemplate, policies map[string]*MonitoringPolicy) ([]WatchEntry, string, error) {
	r := csv.NewReader(bytes.NewReader(data))
	r.Comment = '#'
	r.TrimLeadingSpace = true
	r.FieldsPerRecord = -1

	var (
		entries       []WatchEntry
		seen          = map[string]struct{}{}
		templateOnly  bool
		categoryMode  bool
		categoryLabel bool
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
			if len(entries) > 0 || categoryMode {
				return nil, "", fmt.Errorf("%s:%d: unexpected watchlist header", path, line)
			}
			categoryMode = (len(fields) == 2 || len(fields) == 3) && strings.EqualFold(fields[1], "category")
			categoryLabel = categoryMode && len(fields) == 3 && strings.EqualFold(fields[2], "label")
			if categoryMode && len(fields) == 3 && !categoryLabel {
				return nil, "", fmt.Errorf("%s:%d: want address,category[,label]", path, line)
			}
			templateOnly = len(fields) == 4 && strings.EqualFold(fields[3], "template")
			continue
		}
		if categoryMode {
			if (categoryLabel && len(fields) != 3) || (!categoryLabel && len(fields) != 2) {
				return nil, "", fmt.Errorf("%s:%d: want address,category[,label] matching the header", path, line)
			}
			addr, category := fields[0], fields[1]
			label := defaultLabel
			if categoryLabel && fields[2] != "" {
				label = fields[2]
			}
			if err := ValidateAddress(addr); err != nil {
				return nil, "", fmt.Errorf("%s:%d: %w", path, line, err)
			}
			if _, ok := seen[addr]; ok {
				return nil, "", fmt.Errorf("%s:%d: duplicate address %s", path, line, addr)
			}
			if err := validateLabel(label); err != nil {
				return nil, "", fmt.Errorf("%s:%d: %w", path, line, err)
			}
			p := policies[category]
			if p == nil {
				return nil, "", fmt.Errorf("%s:%d: unknown category %q in %s", path, line, category, policyFile)
			}
			seen[addr] = struct{}{}
			entries = append(entries, WatchEntry{Address: addr, Category: category, Policy: p, Label: label,
				MinTRXSun: p.Events[KindTRXTransfer].minimum, MinUSDTRaw: p.Events[KindUSDTTransfer].minimum,
				Dormant: p.monitorsOwnerOperations(), Template: defaultTemplate})
			continue
		}
		// An explicit template header lets a three-column list add just one
		// column. Without a header the fourth field remains the dormant flag.
		if templateOnly && len(fields) >= 4 {
			if len(fields) != 4 {
				return nil, "", fmt.Errorf("%s:%d: want address,min_trx,min_usdt,template", path, line)
			}
			fields = append(fields[:3], "", fields[3])
		}
		if len(fields) < 3 || len(fields) > 5 {
			return nil, "", fmt.Errorf("%s:%d: want address,min_trx,min_usdt[,dormant[,template]]", path, line)
		}
		dormant := false
		if len(fields) >= 4 {
			switch strings.ToLower(fields[3]) {
			case "true":
				dormant = true
			case "", "false":
			default:
				return nil, "", fmt.Errorf("%s:%d: dormant must be true or false", path, line)
			}
		}
		name := "default"
		if len(fields) == 5 && fields[4] != "" {
			name = fields[4]
		}
		tmpl, ok := templates[name]
		if !ok {
			return nil, "", fmt.Errorf("%s:%d: unknown template %q in %s", path, line, name, templateFile)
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
			Template:   tmpl,
			MinTRXSun:  trxSun,
			MinUSDTRaw: usdtRaw,
		})
	}
	if len(entries) == 0 {
		return nil, "", fmt.Errorf("watchlist %s contains no valid addresses", path)
	}

	items := make([]string, 0, len(entries))
	var bindings []string
	for _, e := range entries {
		if e.Policy != nil {
			items = append(items, e.Address+"|category:"+e.Category)
			encoded, _ := json.Marshal(e.Policy)
			// The label only changes wording: keep it out of the rule hash so
			// editing it never resets permission baselines.
			bindings = append(bindings, e.Address+"|"+e.Label+"|"+string(encoded))
			continue
		}
		row := fmt.Sprintf("%s|%d|%d", e.Address, e.MinTRXSun, e.MinUSDTRaw)
		if e.Dormant {
			row += "|dormant"
		}
		items = append(items, row)
		if !e.Template.isDefault() {
			encoded, _ := json.Marshal(e.Template)
			bindings = append(bindings, e.Address+"|"+string(encoded))
		}
	}
	// Preserve legacy versions and permission baselines across template edits.
	version := versionHash(items)
	if len(bindings) != 0 {
		version += "." + versionHash(bindings)
	}
	return entries, version, nil
}

const defaultLabel = "普通监控地址"

func validateLabel(s string) error {
	if strings.TrimSpace(s) == "" || utf8.RuneCountInString(s) > 32 || strings.ContainsAny(s, "{}\r\n") {
		return fmt.Errorf("label must be one line of 1-32 characters without braces: %q", s)
	}
	return nil
}

func versionHash(items []string) string {
	sort.Strings(items)
	sum := sha256.Sum256([]byte(strings.Join(items, "\n")))
	return hex.EncodeToString(sum[:])[:12]
}
