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

// WatchEntry is one watched address: either bound to a category policy, or a
// legacy per-address entry with its own thresholds and dormant flag.
type WatchEntry struct {
	Address    string
	MinTRXSun  int64
	MinUSDTRaw int64
	Dormant    bool
	Category   string
	Policy     *MonitoringPolicy
	Label      string
}

// Watchlist is a hot-reloadable set of watched addresses. If a policy file sits
// next to the CSV it is validated and reloaded together with the CSV.
type Watchlist struct {
	path        string
	mu          sync.RWMutex
	entries     []WatchEntry
	byAddr      map[string]WatchEntry
	version     string
	files       [2][sha256.Size]byte
	hasPolicies bool
}

func LoadWatchlist(path string) (*Watchlist, error) {
	w := &Watchlist{path: path}
	if _, err := w.Reload(); err != nil {
		return nil, err
	}
	return w, nil
}

// Validate both files and publish them atomically, so a CSV edit and its policy
// edit never mix. Content hashes catch atomic replacements with equal size and
// mtime. A malformed edit keeps the last valid configuration running.
func (w *Watchlist) Reload() (bool, error) {
	csvData, err := os.ReadFile(w.path)
	if err != nil {
		return false, fmt.Errorf("read watchlist: %w", err)
	}
	policyPath := filepath.Join(filepath.Dir(w.path), policyFile)
	policyData, policyErr := os.ReadFile(policyPath)
	if policyErr != nil && !os.IsNotExist(policyErr) {
		return false, fmt.Errorf("read policies: %w", policyErr)
	}
	files := [2][sha256.Size]byte{sha256.Sum256(csvData), sha256.Sum256(policyData)}
	w.mu.RLock()
	missingPolicy := w.hasPolicies && os.IsNotExist(policyErr)
	unchanged := files == w.files && (policyData != nil) == w.hasPolicies
	w.mu.RUnlock()
	if missingPolicy {
		return false, fmt.Errorf("read policies: %w", policyErr)
	}
	if unchanged {
		return false, nil
	}
	policies, err := parsePolicies(policyData)
	if err != nil {
		return false, fmt.Errorf("%s: %w", policyPath, err)
	}
	entries, version, err := parseWatchlist(w.path, csvData, policies)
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

// Three formats are accepted:
//   - address,type,dormant (header required; type selects monitoring_policies.json,
//     dormant is a free-form alert label)
//   - address,category[,label] (older category-list format)
//   - address,min_trx,min_usdt[,dormant] (legacy; header optional)
func parseWatchlist(path string, data []byte, policies map[string]*MonitoringPolicy) ([]WatchEntry, string, error) {
	r := csv.NewReader(bytes.NewReader(data))
	r.Comment = '#'
	r.TrimLeadingSpace = true
	r.FieldsPerRecord = -1

	var (
		entries       []WatchEntry
		seen          = map[string]struct{}{}
		categoryMode  bool
		categoryLabel bool
		typeDormant   bool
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
			categoryMode = (len(fields) == 2 || len(fields) == 3) &&
				(strings.EqualFold(fields[1], "category") || strings.EqualFold(fields[1], "type"))
			typeDormant = categoryMode && len(fields) == 3 &&
				strings.EqualFold(fields[1], "type") && strings.EqualFold(fields[2], "dormant")
			if categoryMode && strings.EqualFold(fields[1], "type") && !typeDormant {
				return nil, "", fmt.Errorf("%s:%d: want address,type,dormant", path, line)
			}
			categoryLabel = categoryMode && len(fields) == 3 && strings.EqualFold(fields[2], "label")
			if categoryMode && len(fields) == 3 && !categoryLabel && !typeDormant {
				return nil, "", fmt.Errorf("%s:%d: want address,type,dormant or address,category,label", path, line)
			}
			continue
		}
		if categoryMode {
			if (categoryLabel && len(fields) != 3) || (!categoryLabel && !typeDormant && len(fields) != 2) || (typeDormant && len(fields) != 3) {
				return nil, "", fmt.Errorf("%s:%d: row does not match category-list header", path, line)
			}
			addr, category := fields[0], fields[1]
			label := defaultLabel
			dormant := false
			if typeDormant {
				if fields[2] == "" {
					return nil, "", fmt.Errorf("%s:%d: dormant label must not be empty", path, line)
				}
				label = fields[2]
			}
			if (categoryLabel || typeDormant) && fields[2] != "" {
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
			// Dormant fallback is derived from the selected policy. The third
			// column is only the human-readable label in type/dormant mode.
			if !categoryLabel {
				dormant = p.monitorsOwnerOperations()
			}
			seen[addr] = struct{}{}
			entries = append(entries, WatchEntry{Address: addr, Category: category, Policy: p, Label: label, Dormant: dormant,
				MinTRXSun: p.Events[KindTRXTransfer].minimum, MinUSDTRaw: p.Events[KindUSDTTransfer].minimum,
			})
			continue
		}
		if len(fields) < 3 || len(fields) > 4 {
			return nil, "", fmt.Errorf("%s:%d: want address,min_trx,min_usdt[,dormant]", path, line)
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
	var bindings []string
	for _, e := range entries {
		if e.Policy != nil {
			// Rule settings belong to the first hash so changing them rebuilds
			// permission baselines; labels only affect wording (second hash).
			items = append(items, e.Address+"|category:"+e.Category)
			encoded, _ := json.Marshal(e.Policy)
			bindings = append(bindings, e.Address+"|"+e.Label+"|"+string(encoded))
			continue
		}
		row := fmt.Sprintf("%s|%d|%d", e.Address, e.MinTRXSun, e.MinUSDTRaw)
		if e.Dormant {
			row += "|dormant"
		}
		items = append(items, row)
	}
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
