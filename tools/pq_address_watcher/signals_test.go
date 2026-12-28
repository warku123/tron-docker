package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestRevertedDirectUSDTWithoutLogs(t *testing.T) {
	direct := smartContractCall("direct", testHexB, testHexA)
	direct.RawData.Contract[0].Parameter.Value, _ = json.Marshal(callValue{OwnerAddress: testHexB, ContractAddress: testHexA, Data: "a9059cbb" + topicWord(testHexC) + fmt.Sprintf("%064x", 2500000)})
	pull := usdtTransferFromCall("pull", testHexC, testHexA, testHexB, testHexA, 5000000)
	direct.Ret = []Ret{{ContractRet: "REVERT"}}
	pull.Ret = []Ret{{ContractRet: "OUT_OF_ENERGY"}}
	success := direct
	success.TxID = "success"
	success.Ret = []Ret{{ContractRet: "SUCCESS"}}
	c := newFakeChain()
	c.put(makeBlock(30, "A", "A", direct, pull, success))
	for _, id := range []string{"direct", "pull", "success"} {
		c.infos[id] = &TransactionInfo{ID: id, BlockNumber: 30}
	}
	st := testStore(t)
	scanUntilCaughtUp(t, newTestScanner(t, c, st, &Config{USDTContract: testAddrA}))
	got := st.Snapshot().Outbox
	if len(got) != 2 || !strings.Contains(got[0].Text, "2.5 USDT") || !strings.Contains(got[1].Text, "交易发起方") || !strings.Contains(got[1].Text, "未生效") || strings.Contains(got[1].Text, "代扣完成") {
		t.Fatalf("unexpected attempts: %+v", got)
	}
	if n, _ := st.ReceiptStats(); n != 0 {
		t.Fatal("a complete failed receipt is not a coverage gap")
	}
}

func TestDormantActiveFallbackAndApproval(t *testing.T) {
	path := writeTempWatchlist(t, "address,min_trx,min_usdt,dormant\n"+testAddrA+",100,100,true\n"+testAddrB+",0,0,false\n")
	wl, err := LoadWatchlist(path)
	if err != nil {
		t.Fatal(err)
	}
	c := newFakeChain()
	vote := trxTransfer("vote", 10)
	vote.RawData.Contract[0].Type = "VoteWitnessContract"
	active := smartContractCall("active", testHexB, testHexA)
	approve := smartContractCall("approve", testHexA, testHexA)
	pull := usdtTransferFromCall("thirdparty", testHexC, testHexA, testHexA, testHexB, 1000)
	c.put(makeBlock(1, "A", "A", vote, trxTransfer("dust", 1), trxTransfer("large", 100000000), active, approve, pull))
	for _, tx := range c.blocks[1].Transactions {
		c.infos[tx.TxID] = &TransactionInfo{ID: tx.TxID, BlockNumber: 1}
	}
	approval := usdtLog(testHexA, testHexC, 1)
	approval.Topics[0] = usdtApprovalTopic
	approval.Data = strings.Repeat("f", 64)
	c.infos["approve"].Log = []Log{approval}
	c.infos["thirdparty"].Log = []Log{usdtLog(testHexA, testHexB, 1000)}
	store := testStore(t)
	scanUntilCaughtUp(t, newTestScannerWithWatchlist(t, c, store, &Config{USDTContract: testAddrA}, wl))
	st := store.Snapshot()
	if len(st.Notified) != 4 {
		t.Fatalf("unexpected alerts %+v", st.Notified)
	}
	want := map[string]string{"vote": KindActive, "dust": KindActive, "large": KindTRXTransfer, "approve": KindApproval}
	for i, r := range st.Notified {
		if want[r.TxID] != r.Kind {
			t.Errorf("unexpected %s for %s", r.Kind, r.TxID)
		}
		if r.Kind == KindApproval && (!strings.Contains(st.Outbox[i].Text, "无限额度") || strings.Contains(st.Outbox[i].Text, "转出金额")) {
			t.Error("approval misclassified")
		}
		// Legacy dormant lists must keep their original title; category alerts
		// replace the first line separately.
		if r.Kind == KindActive && !strings.Contains(st.Outbox[i].Text, "沉睡账户主动交易") {
			t.Error("dormant fallback lost its legacy title")
		}
		delete(want, r.TxID)
	}
	if len(want) != 0 {
		t.Fatalf("missing %v", want)
	}
	if !strings.Contains(allowanceText(strings.Repeat("0", 64)), "撤销") || allowanceText("ff") != "" || allowanceText(fmt.Sprintf("%064x", 1000000)) != "1 USDT" {
		t.Fatal("bad approval amount")
	}
}

func TestPermissionBaselineAndFailedUpdate(t *testing.T) {
	c := newFakeChain()
	c.put(makeBlock(20, "A", "A"))
	store := testStore(t)
	scan := newTestScanner(t, c, store, &Config{})
	scan.pipe.accounts = &fakeAccountReader{account: &AccountInfo{Owner: &permission{Threshold: 3, Keys: []permissionKey{{Address: testHexA, Weight: 3}}}}}
	scanUntilCaughtUp(t, scan)
	if err := store.SetCursor(scan.cursor, scan.lastHash, scan.recent, 20); err != nil {
		t.Fatal(err)
	}
	store = reopenStore(t, store)
	tx := permissionUpdate("failed")
	tx.Ret = []Ret{{ContractRet: "REVERT"}}
	tx.RawData.Contract[0].Parameter.Value = []byte(fmt.Sprintf(`{"owner_address":"%s","owner":{"threshold":"1","keys":[{"address":"%s","weight":1}]},"actives":[{"threshold":1,"operations":"02"}]}`, testHexA, testHexB))
	ok := tx
	ok.TxID = "ok"
	ok.Ret = []Ret{{ContractRet: "SUCCESS"}}
	c.put(makeBlock(21, "A", "A", tx, ok))
	scanUntilCaughtUp(t, newTestScanner(t, c, store, &Config{}))
	st := reopenStore(t, store).Snapshot()
	if len(st.Outbox) != 2 || !strings.Contains(st.Outbox[0].Text, "未生效") {
		t.Fatal("failed permission alert missing")
	}
	for _, s := range []string{"Owner 门槛 3 → 1", "移除 Key " + testAddrA, testAddrB, "单独达标", "Active[2]"} {
		if !strings.Contains(st.Outbox[1].Text, s) {
			t.Fatalf("missing %s in %s", s, st.Outbox[1].Text)
		}
	}
	if st.Permissions[testAddrA].Value.Owner.Threshold != 1 {
		t.Fatal("new baseline not persisted")
	}
	if err := store.SetCursor(20, fakeHash(20, "A"), nil, 20); err != nil {
		t.Fatal(err)
	}
	if store.permissionAt(testAddrA, 21) != nil {
		t.Fatal("orphan baseline retained")
	}
}
