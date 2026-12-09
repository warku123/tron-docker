package main

import (
	"encoding/json"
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

func TestBlockActivitiesClassifiesAndFiltersIncoming(t *testing.T) {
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
	      "ret": [{"contractRet": "REVERT"}],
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
	if len(acts) != 5 {
		t.Fatalf("got %d activities, want 5 (incoming must be ignored): %+v", len(acts), acts)
	}
	byTx := map[string]Activity{}
	for _, a := range acts {
		byTx[a.TxID] = a
	}
	if _, ok := byTx["tx-incoming"]; ok {
		t.Fatal("incoming transfer must not be reported")
	}
	if a := byTx["tx-trx-ok"]; a.Kind != KindTRXTransfer || a.AmountSun != 500_000_000 || a.To != testAddrB {
		t.Fatalf("unexpected trx activity: %+v", a)
	}
	if a := byTx["tx-call"]; a.Kind != KindContractCall || a.Result != "REVERT" || a.To != testAddrB {
		t.Fatalf("unexpected contract call: %+v", a)
	}
	if a := byTx["tx-perm"]; a.Kind != KindPermissionUpdate {
		t.Fatalf("unexpected permission update: %+v", a)
	}
	if a := byTx["tx-trc10"]; a.Kind != KindTRC10Transfer || a.AssetName != "1002000" || a.AssetAmount != 7 {
		t.Fatalf("unexpected trc10 activity: %+v", a)
	}
	if acts[0].BlockTimeMS != 1700000000000 || acts[0].BlockNum != 100 {
		t.Fatalf("block metadata missing: %+v", acts[0])
	}
}

func TestShouldNotifyThresholdAppliesOnlyToTRX(t *testing.T) {
	enabled := true
	cfg := &Config{MinTRXSun: 100_000_000, NotifyContractCall: &enabled, NotifyOtherActivity: &enabled}

	if ok, _ := shouldNotify(cfg, Activity{Kind: KindTRXTransfer, AmountSun: 99_999_999}); ok {
		t.Fatal("dust transfer must be suppressed")
	}
	if ok, _ := shouldNotify(cfg, Activity{Kind: KindTRXTransfer, AmountSun: 100_000_000}); !ok {
		t.Fatal("transfer at the threshold must notify")
	}
	if ok, _ := shouldNotify(cfg, Activity{Kind: KindTRC10Transfer, AssetAmount: 1}); !ok {
		t.Fatal("TRC10 has no TRX threshold and must notify")
	}
	if ok, _ := shouldNotify(cfg, Activity{Kind: KindPermissionUpdate}); !ok {
		t.Fatal("permission updates must notify")
	}

	disabled := false
	cfg.NotifyContractCall = &disabled
	if ok, _ := shouldNotify(cfg, Activity{Kind: KindContractCall}); ok {
		t.Fatal("contract calls should be suppressed when disabled")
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
