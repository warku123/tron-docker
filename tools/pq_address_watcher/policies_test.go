package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func policyWatchlist(t *testing.T, category string) *Watchlist {
	t.Helper()
	types := map[string]string{"A": policyTypeDormant, "B": policyTypeLowFrequency, "C": policyTypeRecentlyActive, "D": policyTypeResourceActive}
	if policyType, ok := types[category]; ok {
		category = policyType
	}
	p := writeTempWatchlist(t, "address,type,dormant\n"+testAddrA+","+category+",测试地址\n")
	data, err := os.ReadFile(policyFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(p), policyFile), data, 0600); err != nil {
		t.Fatal(err)
	}
	w, err := LoadWatchlist(p)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestCategoryPolicyMatrix(t *testing.T) {
	for _, category := range []string{policyTypeDormant, policyTypeLowFrequency, policyTypeRecentlyActive, policyTypeResourceActive} {
		t.Run(category, func(t *testing.T) {
			w := policyWatchlist(t, category)
			e, _ := w.Lookup(testAddrA)
			for _, result := range []string{"SUCCESS", "REVERT", ""} {
				for _, kind := range []string{KindTRXTransfer, KindUSDTTransfer, KindPermissionUpdate, KindApproval} {
					for _, amount := range []int64{0, 1, 99999999, 100000000} {
						a := Activity{Kind: kind, Result: result, AmountSun: amount, AmountUSDT: amount}
						want := result == "SUCCESS" || category == policyTypeDormant
						if kind == KindTRXTransfer || kind == KindUSDTTransfer {
							want = want && amount > 0 && (category != policyTypeRecentlyActive || amount >= 100000000)
						}
						if got := shouldNotify(a, e); got != want {
							t.Fatalf("%s %s %d: got %v want %v", kind, result, amount, got, want)
						}
					}
				}
				for _, typ := range []string{"DelegateResourceContract", "UnDelegateResourceContract", "FreezeBalanceContract", "FreezeBalanceV2Contract", "UnfreezeBalanceContract", "UnfreezeBalanceV2Contract", "VoteWitnessContract", "TriggerSmartContract", "CreateSmartContract", "WithdrawBalanceContract"} {
					if shouldNotify(Activity{Kind: KindActive, ContractType: typ, Result: result}, e) != (category == policyTypeDormant) {
						t.Fatal(typ, result)
					}
				}
			}
		})
	}
}

func TestAddressTypeDormantSchema(t *testing.T) {
	w := loadWatchlistWithRows(t, "address,type,dormant\n"+
		testAddrA+","+policyTypeDormant+",沉睡候选地址\n"+testAddrB+","+policyTypeRecentlyActive+",老板地址\n")
	a, ok := w.Lookup(testAddrA)
	if !ok || a.Category != policyTypeDormant || a.Label != "沉睡候选地址" || !a.Dormant || !a.Policy.Events["other_transactions"].Enabled {
		t.Fatalf("unexpected dormant candidate entry: %+v", a)
	}
	b, ok := w.Lookup(testAddrB)
	if !ok || b.Category != policyTypeRecentlyActive || b.Label != "老板地址" || b.Dormant || b.Policy.Events[KindTRXTransfer].minimum != 100_000_000 {
		t.Fatalf("unexpected owner entry: %+v", b)
	}
	for _, bad := range []string{
		"address,type,dormant\n" + testAddrA + "," + policyTypeDormant + ",\n",
		"address,type,label\n" + testAddrA + "," + policyTypeDormant + ",标签\n",
		"address,type,dormant\n" + testAddrA + ",missing,标签\n",
	} {
		p := writeTempWatchlist(t, bad)
		copyPoliciesForTest(t, p)
		if _, err := LoadWatchlist(p); err == nil {
			t.Fatalf("accepted invalid type/dormant list: %q", bad)
		}
	}
}

func TestCategoryPipelineFormattingAndCorrection(t *testing.T) {
	w := policyWatchlist(t, policyTypeDormant)
	s := testStore(t)
	p := receiptTestPipeline(&Config{PhoneAlertURL: "http://phone.invalid"}, w, s)
	a := Activity{Key: "attempt", Owner: testAddrA, Kind: KindUSDTTransfer, AmountUSDT: 158000000, Result: "REVERT"}
	if err := p.Handle(a); err != nil {
		t.Fatal(err)
	}
	st := reopenStore(t, s).Snapshot()
	if len(st.Outbox) != 1 {
		t.Fatalf("category alerts must be Slack only: %+v", st.Outbox)
	}
	for _, text := range []string{"【测试地址】USDT 转出尝试（执行失败，未生效）", "地址标签: 测试地址", "账户分类: 沉睡候选账户", "告警类型: USDT 转出尝试", "命中规则", "158 USDT"} {
		if !strings.Contains(st.Outbox[0].Text, text) {
			t.Fatal(text, st.Outbox[0].Text)
		}
	}
	c := formatCorrection(st.Notified[0])
	if !strings.Contains(c, "地址标签: 测试地址") || !strings.Contains(c, "账户分类: 沉睡候选账户") || !strings.Contains(c, "回滚") || correctionPhone(p.cfg, st.Notified[0]) != "" {
		t.Fatal(c)
	}
}

func TestCategoryReloadAndValidation(t *testing.T) {
	w := policyWatchlist(t, policyTypeRecentlyActive)
	path := filepath.Join(filepath.Dir(w.path), policyFile)
	before := w.Version()
	data, _ := os.ReadFile(path)
	for _, bad := range []string{`{}`, `null`, `{"近期活跃账户":null}`, `{"近期活跃账户":{"name":"x","events":{"typo":{"enabled":true}}}}`, `{"近期活跃账户":{"name":"x","events":{"trx_transfer":{"enabled":true,"min_amount":"0","title":"自定义标题"}}}}`, strings.Replace(string(data), `"100"`, `"-1"`, 1), strings.Replace(string(data), `"notify_failed"`, `"notify_faled"`, 1), string(data) + `{}`} {
		if err := os.WriteFile(path, []byte(bad), 0600); err != nil {
			t.Fatal(err)
		}
		if changed, err := w.Reload(); err == nil || changed || w.Version() != before {
			t.Fatalf("accepted invalid policy %s", bad)
		}
	}
	data = []byte(strings.ReplaceAll(string(data), `"100"`, `"200"`))
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if changed, err := w.Reload(); err != nil || !changed || w.Version() == before {
		t.Fatal(changed, err)
	}
	e, _ := w.Lookup(testAddrA)
	if shouldNotify(Activity{Kind: KindTRXTransfer, AmountSun: 100000000, Result: "SUCCESS"}, e) {
		t.Fatal("old threshold still in effect")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if changed, err := w.Reload(); err == nil || changed {
		t.Fatal("accepted missing policy file")
	}
	if err := os.WriteFile(w.path, []byte("address,type,dormant\n"+testAddrA+",不存在的类型,标签\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadWatchlist(w.path); err == nil {
		t.Fatal("accepted unknown category")
	}
}

func TestCategoryOwnerOperations(t *testing.T) {
	w := policyWatchlist(t, policyTypeDormant)
	e, _ := w.Lookup(testAddrA)
	for _, typ := range []string{"DelegateResourceContract", "UnDelegateResourceContract", "FreezeBalanceV2Contract", "UnfreezeBalanceV2Contract", "VoteWitnessContract", "WithdrawBalanceContract", "TriggerSmartContract"} {
		tx := trxTransfer(typ, 0)
		tx.RawData.Contract[0].Type = typ
		tx.RawData.Contract[0].Parameter.Value = []byte(fmt.Sprintf(`{"owner_address":"%s","receiver_address":"%s","resource":"ENERGY","balance":123000000}`, testHexA, testHexB))
		b := makeBlock(1, "A", "A", tx)
		a, ok := policyOwnerActivity(tx, tx.RawData.Contract[0], 0, b, e, DefaultUSDTContract)
		if !ok || !shouldNotify(a, e) {
			t.Fatal(typ, a)
		}
		if typ == "DelegateResourceContract" && (a.To != testAddrB || !strings.Contains(a.Note, "123 TRX")) {
			t.Fatal(a)
		}
	}
	// Closed transfer rules cannot be bypassed by enabling contract calls.
	e.Policy.Events[KindUSDTTransfer] = EventPolicy{Enabled: false}
	tx := smartContractCall("disabled", testHexA, testHexB)
	tx.RawData.Contract[0].Parameter.Value, _ = json.Marshal(callValue{OwnerAddress: testHexA, ContractAddress: testHexB, Data: "a9059cbb" + topicWord(testHexB) + fmt.Sprintf("%064x", 100)})
	if _, ok := policyOwnerActivity(tx, tx.RawData.Contract[0], 0, makeBlock(1, "A", "A", tx), e, testAddrB); ok {
		t.Fatal("disabled token event bypassed via contract_call")
	}
}
func TestCategoryLabels(t *testing.T) {
	p := writeTempWatchlist(t, "address,type,dormant\n"+testAddrA+","+policyTypeRecentlyActive+",老板地址\n"+testAddrB+","+policyTypeLowFrequency+",普通监控地址\n")
	data, err := os.ReadFile(policyFile)
	if err != nil {
		t.Fatal(err)
	}
	pdir := filepath.Dir(p)
	if err := os.WriteFile(filepath.Join(pdir, policyFile), data, 0o600); err != nil {
		t.Fatal(err)
	}
	w, err := LoadWatchlist(p)
	if err != nil {
		t.Fatal(err)
	}
	s := testStore(t)
	pipe := receiptTestPipeline(&Config{}, w, s)
	// Same category/threshold events, different labels.
	for _, owner := range []string{testAddrA, testAddrB} {
		if err := pipe.Handle(Activity{Key: owner, Owner: owner, Kind: KindUSDTTransfer, AmountUSDT: 100000000, Result: "SUCCESS"}); err != nil {
			t.Fatal(err)
		}
	}
	out := s.Snapshot().Outbox
	if len(out) != 2 || !strings.Contains(out[0].Text, "【老板地址】USDT 转出（已打包，未固化）") || !strings.Contains(out[0].Text, "地址标签: 老板地址") ||
		!strings.Contains(out[0].Text, "账户分类: 近期活跃账户") || !strings.Contains(out[1].Text, "【普通监控地址】USDT 转出") {
		t.Fatalf("unexpected label output:\n%s\n%s", out[0].Text, out[1].Text)
	}

	// Label edits hot-reload, preserve baselines, and affect only new alerts.
	st := testStore(t)
	_ = st.SetWatchlist(w.Version(), w.Len())
	oldRuleHash := strings.Split(w.Version(), ".")[0]
	if err := os.WriteFile(p, []byte("address,type,dormant\n"+testAddrA+","+policyTypeRecentlyActive+",老板紧急核实\n"+testAddrB+","+policyTypeLowFrequency+",原有监控地址\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if changed, err := w.Reload(); err != nil || !changed {
		t.Fatal(changed, err)
	}
	if strings.Split(w.Version(), ".")[0] != oldRuleHash {
		t.Fatal("label change must not alter the rule hash")
	}
	if err := pipe.Handle(Activity{Key: "new", Owner: testAddrA, Kind: KindUSDTTransfer, AmountUSDT: 100000000, Result: "SUCCESS"}); err != nil {
		t.Fatal(err)
	}
	out = s.Snapshot().Outbox
	if !strings.Contains(out[0].Text, "【老板地址】") || !strings.Contains(out[2].Text, "【老板紧急核实】") {
		t.Fatal("label edit should affect only new alerts")
	}

	// Invalid labels and mismatched headers are rejected, keeping last good config.
	for _, bad := range []string{
		"address,type,dormant\n" + testAddrA + "," + policyTypeRecentlyActive + "\n",
		"address,type\n" + testAddrA + "," + policyTypeRecentlyActive + ",老板地址\n",
		"address,type,tag\n" + testAddrA + "," + policyTypeRecentlyActive + ",老板地址\n",
		"address,type,dormant\n" + testAddrA + "," + policyTypeRecentlyActive + ",{{message}}\n",
		"address,type,dormant\n" + testAddrA + "," + policyTypeRecentlyActive + ",第一行\n第二行\n",
		"address,type,dormant\n" + testAddrA + "," + policyTypeRecentlyActive + "," + strings.Repeat("老", 33) + "\n",
	} {
		if err := os.WriteFile(p, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if changed, err := w.Reload(); err == nil || changed {
			t.Fatalf("accepted invalid label config: %q", bad)
		}
	}
	if e, _ := w.Lookup(testAddrA); e.Label != "老板紧急核实" {
		t.Fatal("last good labels should be retained")
	}
}

// Categories decide rules only; the Slack template itself is shared.
func TestCategoriesShareOneTemplate(t *testing.T) {
	w := policyWatchlistRows(t, testAddrA+","+policyTypeDormant+",老板地址\n"+testAddrB+","+policyTypeLowFrequency+",老板地址\n")
	s := testStore(t)
	pipe := receiptTestPipeline(&Config{}, w, s)
	for _, owner := range []string{testAddrA, testAddrB} {
		a := Activity{Key: owner, TxID: "same-tx", Owner: owner, Kind: KindTRXTransfer, AmountSun: 500, Result: "SUCCESS", BlockNum: 42}
		if err := pipe.Handle(a); err != nil {
			t.Fatal(err)
		}
	}
	out := s.Snapshot().Outbox
	if len(out) != 2 {
		t.Fatal(len(out))
	}
	// These two types both use threshold 0; apart from the informational category
	// line and the address fact, the two messages must be byte-identical.
	strip := func(s string) string {
		var kept []string
		for _, line := range strings.Split(s, "\n") {
			if !strings.HasPrefix(line, "> 账户分类:") && !strings.HasPrefix(line, "> 地址:") {
				kept = append(kept, line)
			}
		}
		return strings.Join(kept, "\n")
	}
	if strip(out[0].Text) != strip(out[1].Text) {
		t.Fatalf("categories must share one template:\n%s\n---\n%s", out[0].Text, out[1].Text)
	}
	if !strings.Contains(out[0].Text, "【老板地址】TRX 转出") || !strings.Contains(out[0].Text, "告警类型: TRX 转出") {
		t.Fatal(out[0].Text)
	}
}

func policyWatchlistRows(t *testing.T, rows string) *Watchlist {
	t.Helper()
	p := writeTempWatchlist(t, "address,category,label\n"+rows)
	copyPoliciesForTest(t, p)
	w, err := LoadWatchlist(p)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func loadWatchlistWithRows(t *testing.T, csv string) *Watchlist {
	t.Helper()
	p := writeTempWatchlist(t, csv)
	copyPoliciesForTest(t, p)
	w, err := LoadWatchlist(p)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func copyPoliciesForTest(t *testing.T, p string) {
	t.Helper()
	data, err := os.ReadFile(policyFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(p), policyFile), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCategoryScanner(t *testing.T) {
	for _, category := range []string{policyTypeDormant, policyTypeLowFrequency, policyTypeRecentlyActive, policyTypeResourceActive} {
		t.Run(category, func(t *testing.T) {
			w := policyWatchlist(t, category)
			chain := newFakeChain()
			failed := trxTransfer("failed", 200_000_000)
			failed.Ret[0].ContractRet = "REVERT"
			delegate := trxTransfer("delegate", 0)
			delegate.RawData.Contract[0].Type = "DelegateResourceContract"
			txs := []Transaction{failed, delegate, trxTransfer("dust", 1), trxTransfer("exact", 100_000_000), permissionUpdate("perm"),
				smartContractCall("small", testHexA, testHexA), smartContractCall("approve", testHexA, testHexA),
				usdtTransferFromCall("debit", testHexC, testHexA, testHexA, testHexB, 100_000_000),
				smartContractCall("incoming", testHexB, testHexA)}
			chain.put(makeBlock(5, "A", "A", txs...))
			for _, tx := range txs {
				chain.infos[tx.TxID] = &TransactionInfo{ID: tx.TxID, BlockNumber: 5}
			}
			approval := usdtLog(testHexA, testHexB, 1)
			approval.Topics[0] = usdtApprovalTopic
			chain.infos["approve"].Log = []Log{approval}
			chain.infos["small"].Log = []Log{usdtLog(testHexA, testHexB, 99_999_999)}
			chain.infos["debit"].Log = []Log{usdtLog(testHexA, testHexB, 100_000_000)}
			chain.infos["incoming"].Log = []Log{usdtLog(testHexB, testHexA, 100_000_000)}
			store := testStore(t)
			scanUntilCaughtUp(t, newTestScannerWithWatchlist(t, chain, store, &Config{USDTContract: testAddrA, PhoneAlertURL: "http://phone.invalid"}, w))
			want := map[string]bool{"exact": true, "perm": true, "approve": true, "debit": true}
			if category != policyTypeRecentlyActive {
				want["small"], want["dust"] = true, true
			}
			if category == policyTypeDormant {
				want["failed"], want["delegate"] = true, true
			}
			st := store.Snapshot()
			if len(st.Outbox) != len(want) {
				t.Fatalf("got %d messages for %v: %+v", len(st.Outbox), want, st.Notified)
			}
			for i, rec := range st.Notified {
				if !want[rec.TxID] || !strings.Contains(st.Outbox[i].Text, "账户分类: "+category) {
					t.Fatal(rec, st.Outbox[i])
				}
				delete(want, rec.TxID)
			}
			if len(want) != 0 {
				t.Fatal(want)
			}
		})
	}
}
