package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"strings"
	"testing"
	"time"
)

const (
	testAddrA = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
	testHexA  = "41a614f803b6fd780986a42c78ec9c7f77e6ded13c"
	testAddrB = "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"
	testHexB  = "410000000000000000000000000000000000000000"
)

func testWatchlistWith(t *testing.T, minTRX, minUSDT string) *Watchlist {
	t.Helper()
	path := writeTempWatchlist(t, "address,min_trx,min_usdt\n"+
		testAddrA+","+minTRX+","+minUSDT+"\n"+
		testAddrB+","+minTRX+","+minUSDT+"\n")
	wl, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	return wl
}

func testWatchlist(t *testing.T) *Watchlist {
	t.Helper()
	return testWatchlistWith(t, "0", "0")
}

func testBlockJSON(t *testing.T, raw string) *Block {
	t.Helper()
	var b Block
	if err := json.Unmarshal([]byte(raw), &b); err != nil {
		t.Fatal(err)
	}
	return &b
}

func topicWord(hexAddr string) string {
	s := strings.TrimPrefix(strings.TrimPrefix(hexAddr, "0x"), "0X")
	if len(s) == 42 && strings.HasPrefix(s, "41") {
		s = s[2:]
	}
	return strings.Repeat("0", 64-len(s)) + s
}

func usdtLog(fromHex, toHex string, amount int64) Log {
	return Log{
		Address: strings.TrimPrefix(testHexA, "41"),
		Topics:  []string{usdtTransferTopic, topicWord(fromHex), topicWord(toHex)},
		Data:    fmt.Sprintf("%064x", amount),
	}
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

func TestUSDTActivityFromLog(t *testing.T) {
	b := &Block{BlockID: "hash"}
	b.BlockHeader.RawData.Number = 100
	b.BlockHeader.RawData.Timestamp = 1700000000000
	tx := Transaction{TxID: "tx-usdt"}
	tx.Ret = []Ret{{ContractRet: "SUCCESS"}}

	a, ok := usdtActivityFromLog(tx, usdtLog(testHexB, testHexA, 1_500_000), 2, b, testAddrA)
	if !ok {
		t.Fatal("USDT log was not decoded")
	}
	if a.Kind != KindUSDTTransfer || a.Owner != testAddrB || a.To != testAddrA ||
		a.AmountUSDT != 1_500_000 || a.BlockNum != 100 || a.Result != "SUCCESS" {
		t.Fatalf("unexpected USDT activity: %+v", a)
	}
	if a.Key != "tx-usdt:usdt:2:hash" {
		t.Fatalf("unexpected key %q", a.Key)
	}

	other := usdtLog(testHexB, testHexA, 1)
	other.Address = strings.Repeat("0", 40)
	if _, ok := usdtActivityFromLog(tx, other, 0, b, testAddrA); ok {
		t.Fatal("a log from another contract must be ignored")
	}
}

func TestShouldNotifyUsesPerAddressThresholds(t *testing.T) {
	entry := WatchEntry{MinTRXSun: 100_000_000, MinUSDTRaw: 50_000_000}
	if shouldNotify(Activity{Kind: KindTRXTransfer, AmountSun: 99_999_999}, entry) {
		t.Fatal("dust transfer must be suppressed")
	}
	if !shouldNotify(Activity{Kind: KindTRXTransfer, AmountSun: 100_000_000}, entry) {
		t.Fatal("transfer at the TRX threshold must notify")
	}
	if shouldNotify(Activity{Kind: KindUSDTTransfer, AmountUSDT: 49_999_999}, entry) {
		t.Fatal("USDT below threshold must be suppressed")
	}
	if !shouldNotify(Activity{Kind: KindUSDTTransfer, AmountUSDT: 50_000_000}, entry) {
		t.Fatal("USDT at the threshold must notify")
	}
	if !shouldNotify(Activity{Kind: KindPermissionUpdate}, entry) {
		t.Fatal("permission updates must always notify")
	}
	if shouldNotify(Activity{Kind: "contract_call"}, entry) {
		t.Fatal("other activity types must be ignored")
	}
}

func TestPipelineUsesPerAddressThresholds(t *testing.T) {
	path := writeTempWatchlist(t, "address,min_trx,min_usdt\n"+
		testAddrA+",100,50\n"+
		testAddrB+",500,500\n")
	wl, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := testNotifierConfig("http://127.0.0.1:1", "")
	store := testStore(t)
	notifier := NewNotifier(cfg, store, log.New(io.Discard, "", 0))
	pipe := NewPipeline(cfg, wl, store, notifier, nil, log.New(io.Discard, "", 0))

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
	if err := pipe.Handle(Activity{
		Key: "c", TxID: "c", BlockNum: 1, BlockHash: "h", Owner: testAddrA,
		Kind: KindUSDTTransfer, AmountUSDT: 60_000_000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := pipe.Handle(Activity{
		Key: "d", TxID: "d", BlockNum: 1, BlockHash: "h", Owner: testAddrB,
		Kind: KindUSDTTransfer, AmountUSDT: 60_000_000,
	}); err != nil {
		t.Fatal(err)
	}
	if pending, _ := store.Stats(); pending != 2 {
		t.Fatalf("pending = %d, want the 200 TRX and 60 USDT alerts from address A", pending)
	}
}

type fakeAccountReader struct {
	account    *AccountInfo
	accountErr error
}

func (f *fakeAccountReader) Account(ctx context.Context, addr string) (*AccountInfo, error) {
	if f.accountErr != nil {
		return nil, f.accountErr
	}
	return f.account, nil
}

func TestPipelineEnrichesAlertWithAccountName(t *testing.T) {
	cfg := testNotifierConfig("http://127.0.0.1:1", "")
	cfg.USDTContract = DefaultUSDTContract
	wl := testWatchlistWith(t, "0", "0")
	store := testStore(t)
	notifier := NewNotifier(cfg, store, log.New(io.Discard, "", 0))
	reader := &fakeAccountReader{
		account: &AccountInfo{Address: testAddrA, AccountName: "测试账户"},
	}
	pipe := NewPipeline(cfg, wl, store, notifier, reader, log.New(io.Discard, "", 0))

	if err := pipe.Handle(Activity{
		Key: "trx", TxID: "trx", BlockNum: 1, BlockHash: "h", Owner: testAddrA,
		Kind: KindTRXTransfer, AmountSun: 1_000_000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := pipe.Handle(Activity{
		Key: "usdt", TxID: "usdt", BlockNum: 1, BlockHash: "h", Owner: testAddrA,
		Kind: KindUSDTTransfer, AmountUSDT: 1_000_000,
	}); err != nil {
		t.Fatal(err)
	}
	outbox := store.Snapshot().Outbox
	if len(outbox) != 2 {
		t.Fatalf("outbox = %d, want 2", len(outbox))
	}
	for _, want := range []string{"账户名: 测试账户", "转出金额: 1 TRX"} {
		if !contains(outbox[0].Text, want) {
			t.Fatalf("TRX alert missing %q:\n%s", want, outbox[0].Text)
		}
	}
	for _, want := range []string{"账户名: 测试账户", "转出金额: 1 USDT"} {
		if !contains(outbox[1].Text, want) {
			t.Fatalf("USDT alert missing %q:\n%s", want, outbox[1].Text)
		}
	}
}

func TestFormatAlertAndAmounts(t *testing.T) {
	a := Activity{
		TxID:        "ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12",
		BlockNum:    78123456,
		BlockTimeMS: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC).UnixMilli(),
		Owner:       testAddrA,
		To:          testAddrB,
		Kind:        KindTRXTransfer,
		AmountSun:   1_234_500_000,
		Result:      "SUCCESS",
		Source:      "scan",
	}
	snap := accountSnapshot{Name: "冷钱包一"}
	text := formatAlert(a, snap)
	for _, want := range []string{"已打包，未固化", "冷钱包一", "1,234.5 TRX", "tronscan.org", "78,123,456", "SUCCESS"} {
		if !contains(text, want) {
			t.Fatalf("alert text missing %q:\n%s", want, text)
		}
	}

	usdt := a
	usdt.Kind = KindUSDTTransfer
	usdt.AmountUSDT = 2_500_000
	usdtText := formatAlert(usdt, snap)
	for _, want := range []string{"USDT 转出", "2.5 USDT"} {
		if !contains(usdtText, want) {
			t.Fatalf("USDT alert missing %q:\n%s", want, usdtText)
		}
	}

	perm := a
	perm.Kind = KindPermissionUpdate
	permText := formatAlert(perm, snap)
	for _, want := range []string{"权限变更", "不设金额门槛", "账户名: 冷钱包一"} {
		if !contains(permText, want) {
			t.Fatalf("permission alert missing %q:\n%s", want, permText)
		}
	}
	failed := perm
	failed.Result = "REVERT"
	if !contains(formatAlert(failed, snap), "未生效") {
		t.Fatal("failed permission update must be described as not effective")
	}

	if got := formatTRX(1_000_000); got != "1" {
		t.Fatalf("formatTRX(1 TRX) = %q", got)
	}
	if got := formatTRX(1); got != "0.000001" {
		t.Fatalf("formatTRX(1 SUN) = %q", got)
	}
	if got := formatUSDT(1_500_000); got != "1.5" {
		t.Fatalf("formatUSDT = %q", got)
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

func TestBlockActivitiesReportsAttachedTRX(t *testing.T) {
	callValue, _ := json.Marshal(map[string]any{
		"owner_address":    testHexA,
		"contract_address": testHexB,
		"call_value":       3_000_000,
	})
	createValue, _ := json.Marshal(map[string]any{
		"owner_address": testHexA,
		"new_contract":  map[string]any{"call_value": 4_000_000},
	})
	tx1 := Transaction{TxID: "tx-call-value"}
	tx1.Ret = []Ret{{ContractRet: "SUCCESS"}}
	tx1.RawData.Contract = []Contract{{
		Type:      "TriggerSmartContract",
		Parameter: Parameter{Value: callValue},
	}}
	tx2 := Transaction{TxID: "tx-create"}
	tx2.Ret = []Ret{{ContractRet: "SUCCESS"}}
	tx2.RawData.Contract = []Contract{{
		Type:      "CreateSmartContract",
		Parameter: Parameter{Value: createValue},
	}}
	b := makeBlock(110, "A", "A", tx1, tx2)

	acts := blockActivities(b, testWatchlist(t))
	if len(acts) != 2 {
		t.Fatalf("activities = %+v, want attached call value and deployment value", acts)
	}
	if acts[0].AmountSun != 3_000_000 || acts[0].To != testAddrB || !strings.Contains(acts[0].Note, "合约调用") {
		t.Fatalf("unexpected call-value activity: %+v", acts[0])
	}
	if acts[1].AmountSun != 4_000_000 || !strings.Contains(acts[1].Note, "合约部署") {
		t.Fatalf("unexpected deployment activity: %+v", acts[1])
	}
}

func TestFailedTransferAlertIsNotReportedAsCompleted(t *testing.T) {
	a := Activity{
		TxID: "tx-failed", BlockNum: 200, BlockHash: "h",
		BlockTimeMS: time.Now().UnixMilli(), Owner: testAddrA, To: testAddrB,
		Kind: KindTRXTransfer, AmountSun: 3_000_000, Result: "REVERT", Source: "scan",
	}
	text := formatAlert(a, accountSnapshot{Name: "冷钱包一"})
	for _, want := range []string{"TRX 转出尝试", "执行失败", "未生效", "资金未转出", "结果: REVERT"} {
		if !contains(text, want) {
			t.Fatalf("failed transfer alert missing %q:\n%s", want, text)
		}
	}
	if contains(text, "TRX 转出（已打包，未固化）") {
		t.Fatalf("failed transfer must not be presented as a completed transfer:\n%s", text)
	}
	if phone := phoneAlertText(a); !contains(phone, "执行失败") || !contains(phone, "未生效") {
		t.Fatalf("failed transfer phone text = %q", phone)
	}
}
