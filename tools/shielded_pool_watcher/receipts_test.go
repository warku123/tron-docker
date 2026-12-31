package main

import (
	"strings"
	"testing"
	"time"
)

func testCounterparty(t *testing.T) string {
	t.Helper()
	b58, err := HexAddressToBase58("41" + strings.Repeat("11", 20))
	if err != nil {
		t.Fatal(err)
	}
	return b58
}

func TestPoolFlowsDirectionsAndFilters(t *testing.T) {
	cp := testCounterparty(t)

	fakeToken, err := HexAddressToBase58("41" + strings.Repeat("22", 20))
	if err != nil {
		t.Fatal(err)
	}

	baseMS := int64(1767196800000)

	// 1. Deposit 100 USDT.
	tx1, info1 := makeTransferTx(t, "tx1", cp, testPool, 100_000000, testUSDT)
	// 2. Withdrawal 40 USDT.
	tx2, info2 := makeTransferTx(t, "tx2", testPool, cp, 40_000000, testUSDT)
	// 3. Self transfer pool -> pool (ignored).
	tx3, info3 := makeTransferTx(t, "tx3", testPool, testPool, 999_000000, testUSDT)
	// 4. Unrelated transfer cp -> other (ignored).
	tx4, info4 := makeTransferTx(t, "tx4", cp, testOther, 500_000000, testUSDT)
	// 5. Fake token contract transfer to pool (ignored).
	tx5, info5 := makeTransferTx(t, "tx5", cp, testPool, 800_000000, fakeToken)
	// 6. Approval log (ignored).
	tx6, info6 := makeTransferTx(t, "tx6", cp, testPool, 700_000000, testUSDT)
	info6.Log[0].Topics[0] = "8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925"
	// 7. Failed tx with block ret REVERT (even if logs present, ignored).
	tx7, info7 := makeTransferTx(t, "tx7", testPool, cp, 600_000000, testUSDT)
	tx7.Ret[0].ContractRet = "REVERT"
	info7.Receipt.Result = "REVERT"
	// 8. Block ret SUCCESS but receipt result OUT_OF_ENERGY (ignored).
	tx8, info8 := makeTransferTx(t, "tx8", testPool, cp, 650_000000, testUSDT)
	info8.Receipt.Result = "OUT_OF_ENERGY"

	txs := []Transaction{tx1, tx2, tx3, tx4, tx5, tx6, tx7, tx8}
	infos := []TransactionInfo{info1, info2, info3, info4, info5, info6, info7, info8}
	b := makeBlock(100, baseMS, "", txs)
	infos = completeReceipts(b, infos)

	byID := receiptsByTxID(b, infos)
	if err := validateReceiptCoverage(b, byID); err != nil {
		t.Fatal(err)
	}
	flows, err := poolFlowsFromBlock(b, byID, testUSDT, testPool)
	if err != nil {
		t.Fatal(err)
	}
	if len(flows) != 2 {
		t.Fatalf("expected 2 flows, got %d: %+v", len(flows), flows)
	}
	if flows[0].Direction != "IN" || flows[0].Amount != 100_000000 {
		t.Fatalf("flow 0 wrong: %+v", flows[0])
	}
	if flows[1].Direction != "OUT" || flows[1].Amount != 40_000000 {
		t.Fatalf("flow 1 wrong: %+v", flows[1])
	}

	s := SummarizeFlows(PeriodHourly, time.UnixMilli(baseMS), time.UnixMilli(baseMS).Add(time.Hour), flows, 30_000000, 50_000000)
	if s.DepositRaw != 100_000000 || s.WithdrawRaw != 40_000000 || s.NetOutflowRaw != -60_000000 {
		t.Fatalf("summary mismatch: %+v", s)
	}
	if s.DepositTx != 1 || s.WithdrawTx != 1 {
		t.Fatalf("tx counts wrong: %+v", s)
	}
}

func TestMultipleLogsSameTxCountedOnceInTxCount(t *testing.T) {
	cp := testCounterparty(t)
	tx1, info1 := makeTransferTx(t, "txmulti", testPool, cp, 150_000000, testUSDT)
	lg2 := info1.Log[0]
	lg2.Data = "000000000000000000000000000000000000000000000000000000075bcd15" // 123456789
	info1.Log = append(info1.Log, lg2)
	b := makeBlock(101, 1767196800000, "", []Transaction{tx1})
	infos := completeReceipts(b, []TransactionInfo{info1})

	flows, err := poolFlowsFromBlock(b, receiptsByTxID(b, infos), testUSDT, testPool)
	if err != nil {
		t.Fatal(err)
	}
	if len(flows) != 2 || flows[0].Key == flows[1].Key {
		t.Fatalf("expected 2 distinct flow keys, got %+v", flows)
	}
	start := time.UnixMilli(b.TimestampMS())
	s := SummarizeFlows(PeriodHourly, start, start.Add(time.Hour), flows, 30_000000, 500_000000)
	if s.WithdrawTx != 1 {
		t.Fatalf("same tx with two Transfer logs must count as 1 tx, got %d", s.WithdrawTx)
	}
	if s.WithdrawRaw != 150_000000+123456789 {
		t.Fatalf("withdraw raw mismatch: %d", s.WithdrawRaw)
	}
}

func TestLogAddressFormatsAccepted(t *testing.T) {
	cp := testCounterparty(t)
	tx1, info1 := makeTransferTx(t, "tx41", cp, testPool, 50_000000, testUSDT)
	// 21-byte hex address with 0x prefix, uppercase topic with 0X prefix.
	info1.Log[0].Address = "0X" + strings.ToUpper("41"+info1.Log[0].Address)
	topic0 := strings.ToUpper(info1.Log[0].Topics[0])
	info1.Log[0].Topics[0] = "0X" + topic0

	b := makeBlock(102, 1767196800000, "", []Transaction{tx1})
	infos := completeReceipts(b, []TransactionInfo{info1})
	flows, err := poolFlowsFromBlock(b, receiptsByTxID(b, infos), testUSDT, testPool)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(flows) != 1 || flows[0].Amount != 50_000000 {
		t.Fatalf("expected 1 flow of 50 USDT, got %+v", flows)
	}
}

func TestReceiptCoverageRejectsMissingOrWrongBlock(t *testing.T) {
	cp := testCounterparty(t)
	tx1, info1 := makeTransferTx(t, "tx1", testPool, cp, 10_000000, testUSDT)
	tx2, info2 := makeTransferTx(t, "tx2", testPool, cp, 20_000000, testUSDT)
	b := makeBlock(200, 1767196800000, "abc", []Transaction{tx1, tx2})

	info2.BlockNumber = jsonInt64(199)
	info1.BlockNumber = jsonInt64(200)
	info1.BlockTimeStamp = jsonInt64(b.TimestampMS())
	byID := receiptsByTxID(b, []TransactionInfo{info1, info2})
	if err := validateReceiptCoverage(b, byID); err == nil {
		t.Fatal("expected missing receipt error for wrong block number")
	}

	plain := Transaction{TxID: "plaintrxid", Ret: []Ret{{ContractRet: "SUCCESS"}}}
	b2 := makeBlock(201, 1767196801000, b.BlockID, []Transaction{plain})
	if err := validateReceiptCoverage(b2, receiptsByTxID(b2, nil)); err == nil {
		t.Fatal("expected missing receipt for plain transfer")
	}

	b3 := makeBlock(202, 1767196802000, b2.BlockID, nil)
	if err := validateReceiptCoverage(b3, receiptsByTxID(b3, nil)); err != nil {
		t.Fatalf("empty block should pass coverage: %v", err)
	}
}

func TestBlockHasContractCalls(t *testing.T) {
	pure := Transaction{TxID: "a"}
	pure.RawData.Contract = []Contract{{Type: "TransferContract"}}
	b1 := makeBlock(1, 1000, "", []Transaction{pure})
	if blockHasContractCalls(b1) {
		t.Fatal("pure TRX block should report false")
	}
	tx, _ := makeTransferTx(t, "b", testPool, testOther, 1, testUSDT)
	b2 := makeBlock(2, 1000, "", []Transaction{tx})
	if !blockHasContractCalls(b2) {
		t.Fatal("contract block should report true")
	}
}

func TestOverflowAmountRejectedForPool(t *testing.T) {
	cp := testCounterparty(t)
	tx1, info1 := makeTransferTx(t, "txover", testPool, cp, 1, testUSDT)
	info1.Log[0].Data = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	b := makeBlock(300, 1767196800000, "", []Transaction{tx1})
	infos := completeReceipts(b, []TransactionInfo{info1})
	if _, err := poolFlowsFromBlock(b, receiptsByTxID(b, infos), testUSDT, testPool); err == nil {
		t.Fatal("expected overflow error")
	}
}

func TestZeroAmountTransferIgnored(t *testing.T) {
	cp := testCounterparty(t)
	tx1, info1 := makeTransferTx(t, "txzero", cp, testPool, 0, testUSDT)
	b := makeBlock(301, 1767196800000, "", []Transaction{tx1})
	infos := completeReceipts(b, []TransactionInfo{info1})
	flows, err := poolFlowsFromBlock(b, receiptsByTxID(b, infos), testUSDT, testPool)
	if err != nil || len(flows) != 0 {
		t.Fatalf("zero amount should be ignored: flows=%v err=%v", flows, err)
	}
}

func TestTopicNonZeroPaddingRejected(t *testing.T) {
	if _, err := TopicAddressToBase58(strings.Repeat("1", 64)); err == nil {
		t.Fatal("expected nonzero padding error")
	}
}
