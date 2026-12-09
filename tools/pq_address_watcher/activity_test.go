package main

import (
	"encoding/json"
	"io"
	"log"
	"testing"
	"time"
)

const (
	testAddrA = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
	testHexA  = "41a614f803b6fd780986a42c78ec9c7f77e6ded13c"
	testAddrB = "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"
	testHexB  = "410000000000000000000000000000000000000000"
)

func testWatchlist(t *testing.T) *Watchlist {
	t.Helper()
	path := writeTempWatchlist(t, testAddrA+"  test-a\n"+testAddrB+"\n")
	wl, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	return wl
}

func testBlockJSON(t *testing.T, raw string) *Block {
	t.Helper()
	var b Block
	if err := json.Unmarshal([]byte(raw), &b); err != nil {
		t.Fatal(err)
	}
	return &b
}

func TestBlockActivitiesReportsOnlyTransfersAndPermissionUpdates(t *testing.T) {
	block := testBlockJSON(t, `{
	  "blockID": "0000000000000000000000000000000000000000000000000000000000000064",
	  "block_header": {"raw_data": {"number": 100, "parentHash": "aa", "timestamp": 1700000000000}},
	  "transactions": [
	    {
	      "txID": "tx-trx-ok",
	      "ret": [{"contractRet": "SUCCESS"}],
	      "raw_data": {"contract": [{"type": "TransferContract", "parameter": {"value": {
	        "owner_address": "`+testHexA+`", "to_address": "`+testHexB+`", "amount": 500000000
	      }}}]}
	    },
	    {
	      "txID": "tx-dust",
	      "ret": [{"contractRet": "SUCCESS"}],
	      "raw_data": {"contract": [{"type": "TransferContract", "parameter": {"value": {
	        "owner_address": "`+testHexA+`", "to_address": "`+testHexB+`", "amount": 1
	      }}}]}
	    },
	    {
	      "txID": "tx-incoming",
	      "ret": [{"contractRet": "SUCCESS"}],
	      "raw_data": {"contract": [{"type": "TransferContract", "parameter": {"value": {
	        "owner_address": "41bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "to_address": "`+testHexA+`", "amount": 900000000
	      }}}]}
	    },
	    {
	      "txID": "tx-call",
	      "ret": [{"contractRet": "SUCCESS"}],
	      "raw_data": {"contract": [{"type": "TriggerSmartContract", "parameter": {"value": {
	        "owner_address": "`+testHexA+`", "contract_address": "`+testHexB+`", "call_value": 0
	      }}}]}
	    },
	    {
	      "txID": "tx-perm",
	      "ret": [{"contractRet": "SUCCESS"}],
	      "raw_data": {"contract": [{"type": "AccountPermissionUpdateContract", "parameter": {"value": {
	        "owner_address": "`+testHexA+`"
	      }}}]}
	    },
	    {
	      "txID": "tx-trc10",
	      "ret": [{"contractRet": "SUCCESS"}],
	      "raw_data": {"contract": [{"type": "TransferAssetContract", "parameter": {"value": {
	        "owner_address": "`+testHexA+`", "to_address": "`+testHexB+`", "asset_name": "31303032303030", "amount": 7
	      }}}]}
	    }
	  ]
	}`)

	wl := testWatchlist(t)
	acts := blockActivities(block, wl)
	if len(acts) != 3 {
		t.Fatalf("got %d activities, want 3 (incoming, calls and TRC10 must be ignored): %+v", len(acts), acts)
	}
	byTx := map[string]Activity{}
	for _, a := range acts {
		byTx[a.TxID] = a
	}
	for _, ignored := range []string{"tx-incoming", "tx-call", "tx-trc10"} {
		if _, ok := byTx[ignored]; ok {
			t.Fatalf("%s must not be reported", ignored)
		}
	}
	if a := byTx["tx-trx-ok"]; a.Kind != KindTRXTransfer || a.AmountSun != 500_000_000 || a.To != testAddrB {
		t.Fatalf("unexpected trx activity: %+v", a)
	}
	if a := byTx["tx-perm"]; a.Kind != KindPermissionUpdate || a.AmountSun != 0 {
		t.Fatalf("unexpected permission activity: %+v", a)
	}
	if acts[0].BlockTimeMS != 1700000000000 || acts[0].BlockNum != 100 {
		t.Fatalf("block metadata missing: %+v", acts[0])
	}
}

func TestShouldNotifyThresholdAndPermissionRule(t *testing.T) {
	const minSun = 100_000_000
	if shouldNotify(Activity{Kind: KindTRXTransfer, AmountSun: 99_999_999}, minSun) {
		t.Fatal("dust transfer must be suppressed")
	}
	if !shouldNotify(Activity{Kind: KindTRXTransfer, AmountSun: minSun}, minSun) {
		t.Fatal("transfer at the threshold must notify")
	}
	if !shouldNotify(Activity{Kind: KindPermissionUpdate}, minSun) {
		t.Fatal("permission updates must always notify")
	}
	if shouldNotify(Activity{Kind: "contract_call"}, minSun) {
		t.Fatal("other activity types must be ignored")
	}
}

func TestPipelineUsesPerAddressThreshold(t *testing.T) {
	path := writeTempWatchlist(t, testAddrA+"  global\n"+testAddrB+"  quiet  min_trx=500\n")
	wl, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := testNotifierConfig("http://127.0.0.1:1", "")
	store := testStore(t)
	notifier := NewNotifier(cfg, store, log.New(io.Discard, "", 0))
	pipe := NewPipeline(cfg, wl, store, notifier, log.New(io.Discard, "", 0))

	if err := pipe.Handle(Activity{
		Key: "a", TxID: "a", BlockNum: 1, BlockHash: "h", Owner: testAddrA,
		Kind: KindTRXTransfer, AmountSun: 200_000_000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := pipe.Handle(Activity{
		Key: "b", TxID: "b", BlockNum: 1, BlockHash: "h", Owner: testAddrB,
		Kind: KindTRXTransfer, AmountSun: 200_000_000,
	}); err != nil {
		t.Fatal(err)
	}
	if pending, _ := store.Stats(); pending != 1 {
		t.Fatalf("pending = %d, want only the address using the global 100 TRX threshold", pending)
	}
}

func TestFormatAlertAndTRXAmounts(t *testing.T) {
	a := Activity{
		TxID:        "ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12",
		BlockNum:    78123456,
		BlockTimeMS: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC).UnixMilli(),
		Owner:       testAddrA,
		Label:       "cold-wallet-1",
		To:          testAddrB,
		Kind:        KindTRXTransfer,
		AmountSun:   1_234_500_000,
		Result:      "SUCCESS",
		Source:      "scan",
	}
	text := formatAlert(a)
	for _, want := range []string{"packed, not solidified", "cold-wallet-1", "1,234.5 TRX", "tronscan.org", "78,123,456", "SUCCESS"} {
		if !contains(text, want) {
			t.Fatalf("alert text missing %q:\n%s", want, text)
		}
	}

	perm := a
	perm.Kind = KindPermissionUpdate
	perm.Result = "SUCCESS"
	permText := formatAlert(perm)
	for _, want := range []string{"permission change", "regardless of amount", "account permission update"} {
		if !contains(permText, want) {
			t.Fatalf("permission alert missing %q:\n%s", want, permText)
		}
	}
	failed := perm
	failed.Result = "REVERT"
	if !contains(formatAlert(failed), "did not take effect") {
		t.Fatal("failed permission update must be described as not effective")
	}

	if got := formatTRX(1_000_000); got != "1" {
		t.Fatalf("formatTRX(1 TRX) = %q", got)
	}
	if got := formatTRX(1); got != "0.000001" {
		t.Fatalf("formatTRX(1 SUN) = %q", got)
	}
	if got := addThousands("78123456"); got != "78,123,456" {
		t.Fatalf("addThousands = %q", got)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
