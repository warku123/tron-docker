package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTemplates(t *testing.T, csv, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(filepath.Dir(csv), templateFile), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestTemplateExamplesAndLegacyWatchlists(t *testing.T) {
	wl, err := LoadWatchlist("watchlist.example.csv")
	if err != nil {
		t.Fatal(err)
	}
	a, _ := wl.Lookup(testAddrA)
	b, _ := wl.Lookup(testAddrB)
	if a.Template.Name != "dormant" || !a.Dormant || b.Template.Name != "resource" || b.Dormant || b.Template.callFor(KindTRXTransfer) || !b.Template.callFor(KindPermissionUpdate) {
		t.Fatalf("unexpected example bindings %+v %+v", a, b)
	}
	for _, suffix := range []string{"", ",false", ",,", ",false,default"} {
		wl, err := LoadWatchlist(writeTempWatchlist(t, testAddrA+",0,0"+suffix+"\n"))
		if err != nil {
			t.Fatal(err)
		}
		cfg := &Config{PhoneAlertURL: "http://phone.invalid"}
		st := testStore(t)
		act := Activity{Owner: testAddrA, Key: "tx", Kind: KindApproval, Allowance: "0"}
		if err := receiptTestPipeline(cfg, wl, st).Handle(act); err != nil {
			t.Fatal(err)
		}
		got := st.Snapshot().Outbox
		if len(got) != 2 || got[0].Text != formatAlert(act, accountSnapshot{}) || got[1].PhoneText != phoneAlertText(act) || len(wl.Version()) != 12 {
			t.Fatalf("legacy output changed for %q: %+v", suffix, got)
		}
	}
}

func TestDefaultTemplatePreservesLegacyPhoneBehavior(t *testing.T) {
	path := writeTempWatchlist(t, testAddrA+",0,0\n")
	wl, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	if entry, _ := wl.Lookup(testAddrA); !entry.Template.callFor(KindActive) || !entry.Template.callFor(KindTRXTransfer) {
		t.Fatal("implicit default template must preserve legacy phone eligibility")
	}

	store := testStore(t)
	cfg := &Config{PhoneAlertURL: "http://phone.invalid"}
	pipe := receiptTestPipeline(cfg, wl, store)
	if err := pipe.Handle(Activity{Key: "approval", Owner: testAddrA, Kind: KindApproval}); err != nil {
		t.Fatal(err)
	}
	if out := store.Snapshot().Outbox; len(out) != 2 || out[1].PhoneText == "" {
		t.Fatalf("default alert lost legacy phone delivery: %+v", out)
	}
}

func TestTemplateAsFourthColumn(t *testing.T) {
	path := writeTempWatchlist(t, "address,min_trx,min_usdt,template\n"+testAddrA+",0,0,dormant\n"+testAddrB+",0,0\n")
	writeTemplates(t, path, `[{"name":"dormant","slack":"COLD {{message}}"}]`)
	wl, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := wl.Lookup(testAddrA)
	b, _ := wl.Lookup(testAddrB)
	if a.Dormant || a.Template.Name != "dormant" || !b.Template.isDefault() {
		t.Fatalf("unexpected templates or changed monitoring flags: %+v %+v", a, b)
	}
	store := testStore(t)
	if err := receiptTestPipeline(&Config{}, wl, store).Handle(Activity{Key: "one", Owner: testAddrA, Kind: KindApproval}); err != nil {
		t.Fatal(err)
	}
	if out := store.Snapshot().Outbox; len(out) != 1 || !strings.HasPrefix(out[0].Text, "COLD ") {
		t.Fatalf("template should not enable phone: %+v", out)
	}
}

func TestTemplateSelectionAndCorrections(t *testing.T) {
	path := writeTempWatchlist(t, testAddrA+",1,0,false,ops\n"+testAddrB+",0,0,true,cold\n")
	writeTemplates(t, path, `[
		{"name":"ops","slack":"OPS {{kind}} {{block}} {{txid}} {{address}} {{message}}","phone_events":["permission_update"]},
		{"name":"cold","slack":"COLD {{message}}","phone":"CALL {{message}}"}
	]`)
	wl, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &Config{PhoneAlertURL: "http://phone.invalid"}
	store := testStore(t)
	pipe := receiptTestPipeline(cfg, wl, store)
	for _, a := range []Activity{
		{Key: "dust", Owner: testAddrA, Kind: KindTRXTransfer, AmountSun: 1},
		{Key: "ignored", Owner: testAddrA, Kind: KindActive},
		{Key: "one", Owner: testAddrA, Kind: KindUSDTTransfer, TxID: "tx", BlockNum: 7, Initiator: testAddrB, Result: "REVERT", Note: "{{address}}"},
		{Key: "two", Owner: testAddrB, Kind: KindUSDTTransfer, TxID: "tx2"},
		{Key: "three", Owner: testAddrA, Kind: KindPermissionUpdate, Note: "permission diff"},
	} {
		if err := pipe.Handle(a); err != nil {
			t.Fatal(err)
		}
	}
	writeTemplates(t, path, `[{"name":"ops","slack":"NEW {{message}}"},{"name":"cold","slack":"NEW {{message}}","phone_events":[]}]`)
	if changed, err := wl.Reload(); err != nil || !changed {
		t.Fatalf("reload: %v %v", changed, err)
	}
	if err := pipe.Handle(Activity{Key: "four", Owner: testAddrB, Kind: KindActive}); err != nil {
		t.Fatal(err)
	}
	st := reopenStore(t, store).Snapshot()
	out := st.Outbox
	if len(out) != 6 || !strings.HasPrefix(out[0].Text, "OPS usdt_transfer 7 tx "+testAddrA) ||
		!strings.Contains(out[0].Text, "未生效") || !strings.Contains(out[0].Text, "{{address}}") ||
		!strings.HasPrefix(out[1].Text, "COLD ") || !strings.HasPrefix(out[2].PhoneText, "CALL ") ||
		!strings.Contains(out[3].Text, "permission diff") || !out[4].Phone || !strings.HasPrefix(out[5].Text, "NEW ") {
		t.Fatalf("wrong templates or channels: %+v", out)
	}
	first, second := st.Notified[0], st.Notified[1]
	if !strings.HasPrefix(formatCorrection(first), "OPS ") || correctionPhone(cfg, first) != "" || !strings.HasPrefix(correctionPhone(cfg, second), "CALL ") || !strings.Contains(formatCorrection(second), "回滚") || correctionPhone(cfg, st.Notified[3]) != "" {
		t.Fatal("corrections must follow the original template and phone selection")
	}
	if correctionPhone(&Config{}, second) != "" || correctionPhone(cfg, NotifiedRecord{}) == "" {
		t.Fatal("disabled phone or legacy correction handling changed")
	}
}

func TestTemplateReloadIsAtomicAndPreservesPermissionBaseline(t *testing.T) {
	path := writeTempWatchlist(t, testAddrA+",0,0,,cold\n")
	if _, err := LoadWatchlist(path); err == nil || !strings.Contains(err.Error(), ":1:") {
		t.Fatalf("missing named template: %v", err)
	}
	writeTemplates(t, path, `[{"name":"cold","slack":"A {{message}}"}]`)
	wl, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	version := wl.Version()
	st := testStore(t)
	if err := st.SetWatchlist(version, wl.Len()); err != nil {
		t.Fatal(err)
	}
	st.stagePermissions(makeBlock(1, "A", "A"), map[string]*permissionSet{testAddrA: {}})
	for _, bad := range []string{
		``, `[]`, `null`, `[{`, `[{"name":"other","slack":"{{message}}"}]`,
		`[{"name":"cold","slack":"{{message}}"}] {}`,
		`[{"name":"cold","slack":"{{message}}"},{"name":"cold","slack":"{{message}}"}]`,
		`[{"name":"cold","slack":"missing"}]`,
		`[{"name":"cold","slack":"{{message}} {{message}}"}]`,
		`[{"name":"cold","slack":"{{message}}","phone":"{{typo}} {{message}}"}]`,
		`[{"name":"cold","slack":"{{message}}","phone_events":["typo"]}]`,
		`[{"name":"cold","slack":"{{message}}","phone_event":[]}]`,
	} {
		writeTemplates(t, path, bad)
		if changed, err := wl.Reload(); changed || err == nil || wl.Version() != version {
			t.Fatalf("bad template accepted: %q", bad)
		}
	}
	writeTemplates(t, path, `[{"name":"cold","slack":"B {{message}}"}]`)
	if changed, err := wl.Reload(); !changed || err != nil || wl.Version() == version {
		t.Fatalf("template edit not loaded: %v %v", changed, err)
	}
	if err := st.SetWatchlist(wl.Version(), wl.Len()); err != nil || st.permissionAt(testAddrA, 2) == nil {
		t.Fatalf("template edit lost baseline: %v", err)
	}
	if err := os.WriteFile(path, []byte(testAddrB+",0,0,,unknown\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if changed, err := wl.Reload(); err == nil || changed {
		t.Fatal("accepted unknown template")
	}
	if a, ok := wl.Lookup(testAddrA); !ok || a.Template.Slack != "B {{message}}" {
		t.Fatal("last good configuration was not retained")
	}
}
