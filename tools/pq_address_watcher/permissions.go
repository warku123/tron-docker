package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

type permissionKey struct {
	Address string    `json:"address"`
	Weight  jsonInt64 `json:"weight"`
}
type permission struct {
	Threshold  jsonInt64       `json:"threshold"`
	Keys       []permissionKey `json:"keys"`
	Operations string          `json:"operations,omitempty"`
}
type permissionSet struct {
	Owner   *permission  `json:"owner"`
	Witness *permission  `json:"witness,omitempty"`
	Actives []permission `json:"actives"`
}

type permissionSnapshot struct {
	Height int64          `json:"height"`
	Hash   string         `json:"hash"`
	Value  *permissionSet `json:"value"`
}

func (s *Store) permissionAt(addr string, height int64) *permissionSet {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.st.Permissions[addr]
	if p.Height > height {
		return nil
	}
	for _, ref := range s.st.RecentBlocks {
		if ref.Num == p.Height && ref.Hash != p.Hash {
			return nil
		}
	}
	return p.Value
}

func (s *Store) stagePermissions(b *Block, changes map[string]*permissionSet) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.st.Permissions == nil {
		s.st.Permissions = map[string]permissionSnapshot{}
	}
	for addr, v := range changes {
		if v == nil {
			delete(s.st.Permissions, addr)
			continue
		}
		s.st.Permissions[addr] = permissionSnapshot{Height: b.Number(), Hash: b.BlockID, Value: v}
	}
}

// Only sample at a caught-up tip, one account per idle iteration. Reading
// getaccount after an update can never establish the pre-update permissions.
func (s *Scanner) seedPermission(ctx context.Context, head *Block) {
	if s.pipe.accounts == nil {
		return
	}
	for _, e := range s.wl.Entries() {
		if s.store.permissionAt(e.Address, head.Number()) != nil || time.Now().Before(s.seedAfter[e.Address]) {
			continue
		}
		s.seedAfter[e.Address] = time.Now().Add(5 * time.Minute)
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		acc, err := s.pipe.accounts.Account(ctx, e.Address)
		if err != nil || acc == nil {
			return
		}
		// Older accounts can omit owner_permission. Match java-tron's
		// getPermissionById(0) fallback to the account's own key.
		owner := acc.Owner
		if owner == nil {
			if toBase58(acc.Address) != e.Address {
				return
			}
			owner = &permission{Threshold: 1, Keys: []permissionKey{{Address: acc.Address, Weight: 1}}}
		}
		check, err := s.src.NowBlock(ctx)
		if err != nil || check.BlockID != head.BlockID {
			s.seedAfter[e.Address] = time.Now().Add(10 * time.Second)
			return
		}
		s.store.stagePermissions(head, map[string]*permissionSet{e.Address: {Owner: owner, Witness: acc.Witness, Actives: acc.Actives}})
		delete(s.seedAfter, e.Address)
		return
	}
}

func (s *Scanner) describePermission(a *Activity, changes map[string]*permissionSet) {
	prev, ok := changes[a.Owner]
	if !ok {
		prev = s.store.permissionAt(a.Owner, a.BlockNum-1)
	}
	a.Note = permissionDiff(prev, a.Permissions)
	switch a.Result {
	case "SUCCESS":
		changes[a.Owner] = a.Permissions
	case "":
		changes[a.Owner] = nil
	}
}

func permissionDiff(old, next *permissionSet) string {
	if next == nil {
		return "无法解析本次权限配置，请核实交易。"
	}
	var parts []string
	if old == nil {
		parts = append(parts, "无变更前快照，仅展示本次提交的配置")
		old = &permissionSet{}
	}
	describe := func(label string, before, after *permission) {
		if before == nil && after == nil {
			return
		}
		if after == nil {
			parts = append(parts, label+" 已移除")
			return
		}
		if before == nil {
			before = &permission{}
		}
		if before.Threshold != after.Threshold {
			if before.Threshold == 0 {
				parts = append(parts, fmt.Sprintf("%s 门槛 %d", label, after.Threshold))
			} else {
				parts = append(parts, fmt.Sprintf("%s 门槛 %d → %d", label, before.Threshold, after.Threshold))
			}
		}
		weights := map[string]jsonInt64{}
		for _, k := range before.Keys {
			weights[toBase58(k.Address)] = k.Weight
		}
		for _, k := range after.Keys {
			addr := toBase58(k.Address)
			weight, ok := weights[addr]
			delete(weights, addr)
			if ok && weight == k.Weight && (weight >= before.Threshold) == (k.Weight >= after.Threshold) {
				continue
			}
			change := fmt.Sprintf("%s Key %s 权重 %d", label, addr, k.Weight)
			if !ok && before.Threshold > 0 {
				change = fmt.Sprintf("%s 新增 Key %s 权重 %d", label, addr, k.Weight)
			}
			if ok {
				change = fmt.Sprintf("%s Key %s 权重 %d → %d", label, addr, weight, k.Weight)
			}
			if k.Weight >= after.Threshold {
				change += "（单独达标）"
			}
			parts = append(parts, change)
		}
		var removed []string
		for addr := range weights {
			removed = append(removed, label+" 移除 Key "+addr)
		}
		slices.Sort(removed)
		parts = append(parts, removed...)
		if !strings.EqualFold(before.Operations, after.Operations) {
			parts = append(parts, fmt.Sprintf("%s 操作位图 %s → %s", label, before.Operations, after.Operations))
		}
	}
	describe("Owner", old.Owner, next.Owner)
	describe("Witness", old.Witness, next.Witness)
	// java-tron assigns Active IDs by position, starting at 2.
	for i := 0; i < max(len(old.Actives), len(next.Actives)); i++ {
		var a, b *permission
		if i < len(old.Actives) {
			a = &old.Actives[i]
		}
		if i < len(next.Actives) {
			b = &next.Actives[i]
		}
		describe(fmt.Sprintf("Active[%d]", i+2), a, b)
	}
	if len(parts) == 0 {
		return "未发现门槛、密钥权重或操作范围变化。"
	}
	return strings.Join(parts, "\n> ")
}
