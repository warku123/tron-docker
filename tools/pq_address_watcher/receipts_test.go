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

const testAddrC = "TJRabPrwbZy45sbavfcjinPJC18kjpRTv8"
const testHexC = "41c8592c5a5d24b6e0a1f7e4b1b6f1c5e2a3d4b5c6"

func receiptTestPipeline(cfg *Config, wl *Watchlist, store *Store) *Pipeline {
	notifier := NewNotifier(cfg, store, log.New(io.Discard, "", 0))
	return NewPipeline(cfg, wl, store, notifier, nil, log.New(io.Discard, "", 0))
}

func TestScannerDoesNotBlockWhenReceiptsMissing(t *testing.T) {
	chain := newFakeChain()
	chain.put(makeChain(1, 60, "A", "A", map[int64]Transaction{
		60: trxTransfer("tx-trx", 500_000_000),
	})...)
	// A watched address calls a contract, but the node has not stored any
	// receipt for that transaction.
	chain.put(makeBlock(60, "A", "A", trxTransfer("tx-trx", 500_000_000),
		smartContractCall("tx-call", testHexA, testHexB)))
	// makeChain above also placed a block 60; the later put replaces it.

	cfg := &Config{PollIntervalSeconds: 1, NodeTimeoutSecs: 15, USDTContract: DefaultUSDTContract}
	store := testStore(t)
	wl := testWatchlist(t)
	pipe := receiptTestPipeline(cfg, wl, store)
	scanner := NewScanner(cfg, chain, chain, wl, store, pipe, log.New(io.Discard, "", 0))

	if _, err := scanner.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if num, _, _ := store.Cursor(); num != 60 {
		t.Fatalf("cursor = %d, want 60: a missing receipt must not block the block scan", num)
	}
	pending, _ := store.Stats()
	if pending != 1 {
		t.Fatalf("outbox = %d, want the TRX alert", pending)
	}
	if tasks, _ := store.ReceiptStats(); tasks != 1 {
		t.Fatalf("receipt tasks = %d, want 1", tasks)
	}

	// Once the receipt appears, the retry worker reports the USDT transfer.
	chain.infos["tx-trx"] = &TransactionInfo{ID: "tx-trx", BlockNumber: 60}
	chain.infos["tx-call"] = &TransactionInfo{
		ID:          "tx-call",
		BlockNumber: 60,
		Log:         []Log{usdtLog(testHexA, testHexB, 2_500_000)},
	}
	tasks := store.DueReceiptTasks(time.Now().Unix(), 10)
	if len(tasks) != 1 {
		t.Fatalf("due receipt tasks = %d, want 1", len(tasks))
	}
	worker := NewReceiptWorker(cfg, chain, wl, store, pipe, log.New(io.Discard, "", 0))
	worker.process(context.Background(), tasks[0])

	pending, _ = store.Stats()
	if pending != 2 {
		t.Fatalf("outbox = %d, want TRX and USDT alerts", pending)
	}
	if tasks, _ := store.ReceiptStats(); tasks != 0 {
		t.Fatalf("receipt tasks = %d, want the retry to be cleared", tasks)
	}
}

func usdtTransferFromCall(txID, ownerHex, contractHex, fromHex, toHex string, amount uint64) Transaction {
	value, _ := json.Marshal(map[string]any{
		"owner_address":    ownerHex,
		"contract_address": contractHex,
		"data": "23b872dd" + topicWord(fromHex) + topicWord(toHex) +
			fmt.Sprintf("%064x", amount),
	})
	tx := Transaction{TxID: txID}
	tx.Ret = []Ret{{ContractRet: "SUCCESS"}}
	tx.RawData.Contract = []Contract{{
		Type:      "TriggerSmartContract",
		Parameter: Parameter{Value: value},
	}}
	return tx
}

func TestReceiptWorkerReportsThirdPartyAuthorizedUSDTDebit(t *testing.T) {
	block := makeBlock(70, "A", "A", usdtTransferFromCall("tx-pull", testHexC, testHexA, testHexA, testHexB, 1_500_000))
	chain := newFakeChain()
	chain.put(block)
	chain.infos["tx-pull"] = &TransactionInfo{
		ID:          "tx-pull",
		BlockNumber: 70,
		Log:         []Log{usdtLog(testHexA, testHexB, 1_500_000)},
	}

	cfg := &Config{PollIntervalSeconds: 1, NodeTimeoutSecs: 15, USDTContract: DefaultUSDTContract}
	store := testStore(t)
	wl := testWatchlist(t) // testAddrA is watched, testAddrC is not
	pipe := receiptTestPipeline(cfg, wl, store)
	worker := NewReceiptWorker(cfg, chain, wl, store, pipe, log.New(io.Discard, "", 0))

	if err := store.EnqueueReceiptTask(70, block.BlockID); err != nil {
		t.Fatal(err)
	}
	tasks := store.DueReceiptTasks(time.Now().Unix(), 1)
	worker.process(context.Background(), tasks[0])

	st := store.Snapshot()
	if len(st.Outbox) != 1 {
		t.Fatalf("outbox = %d, want one alert for the watched sender", len(st.Outbox))
	}
	text := st.Outbox[0].Text
	for _, want := range []string{"USDT 转出", "1.5 USDT", "交易发起方", "历史授权代扣完成"} {
		if !strings.Contains(text, want) {
			t.Fatalf("alert missing %q:\n%s", want, text)
		}
	}
}

func TestUSDTAlertDoesNotClaimApprovalForGenericCaller(t *testing.T) {
	block := makeBlock(75, "A", "A", smartContractCall("tx-call", testHexC, testHexA))
	chain := newFakeChain()
	chain.put(block)
	chain.infos["tx-call"] = &TransactionInfo{
		ID:          "tx-call",
		BlockNumber: 75,
		Log:         []Log{usdtLog(testHexA, testHexB, 1_500_000)},
	}

	cfg := &Config{PollIntervalSeconds: 1, NodeTimeoutSecs: 15, USDTContract: DefaultUSDTContract}
	store := testStore(t)
	wl := testWatchlist(t)
	pipe := receiptTestPipeline(cfg, wl, store)
	worker := NewReceiptWorker(cfg, chain, wl, store, pipe, log.New(io.Discard, "", 0))

	if err := store.EnqueueReceiptTask(75, block.BlockID); err != nil {
		t.Fatal(err)
	}
	tasks := store.DueReceiptTasks(time.Now().Unix(), 1)
	worker.process(context.Background(), tasks[0])

	st := store.Snapshot()
	if len(st.Outbox) != 1 {
		t.Fatalf("outbox = %d, want one alert", len(st.Outbox))
	}
	text := st.Outbox[0].Text
	if strings.Contains(text, "历史授权代扣完成") {
		t.Fatalf("a generic caller must not be labelled as an approval debit: %s", text)
	}
	if !strings.Contains(text, "其他地址发起") {
		t.Fatalf("alert should ask to verify the initiator: %s", text)
	}
}

func TestReceiptWorkerKeepsCoverageGapOutOfWebhook(t *testing.T) {
	block := makeBlock(80, "A", "A", smartContractCall("tx-call", testHexA, testHexB))
	chain := newFakeChain()
	chain.put(block) // no receipts available

	cfg := &Config{PollIntervalSeconds: 1, NodeTimeoutSecs: 15, USDTContract: DefaultUSDTContract}
	store := testStore(t)
	wl := testWatchlist(t)
	var logs strings.Builder
	notifier := NewNotifier(cfg, store, log.New(io.Discard, "", 0))
	pipe := NewPipeline(cfg, wl, store, notifier, nil, log.New(&logs, "", 0))
	worker := NewReceiptWorker(cfg, chain, wl, store, pipe, log.New(io.Discard, "", 0))

	if err := store.EnqueueReceiptTask(80, block.BlockID); err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	store.st.ReceiptTasks[0].Attempts = receiptGapAfterAttempts - 1
	task := store.st.ReceiptTasks[0]
	store.mu.Unlock()

	worker.process(context.Background(), task)

	st := store.Snapshot()
	if len(st.Outbox) != 0 {
		t.Fatalf("coverage gap must not enter the webhook outbox: %+v", st.Outbox)
	}
	if !strings.Contains(logs.String(), "监控覆盖缺口") {
		t.Fatalf("coverage gap was not recorded in the local log: %s", logs.String())
	}
	if tasks, _ := store.ReceiptStats(); tasks != 1 {
		t.Fatalf("receipt tasks = %d, want the block to stay queued", tasks)
	}
}

func TestReceiptActivitiesReportsInternalTRX(t *testing.T) {
	block := makeBlock(90, "A", "A", smartContractCall("tx-internal", testHexC, testHexB))
	tx := block.Transactions[0]
	info := &TransactionInfo{
		ID:          "tx-internal",
		BlockNumber: 90,
		InternalTransactions: []InternalTransaction{
			{
				CallerAddress:     testHexA,
				TransferToAddress: testHexB,
				CallValueInfo:     []CallValueInfo{{CallValue: 2_000_000}},
			},
			{
				CallerAddress:     testHexA,
				TransferToAddress: testHexB,
				CallValueInfo:     []CallValueInfo{{CallValue: 9_000_000}},
				Rejected:          true,
			},
		},
	}
	acts := receiptActivities(block, map[string]*TransactionInfo{tx.TxID: info}, testWatchlist(t), DefaultUSDTContract)
	if len(acts) != 1 {
		t.Fatalf("activities = %+v, want only the non-rejected internal transfer", acts)
	}
	if acts[0].Kind != KindTRXTransfer || acts[0].AmountSun != 2_000_000 ||
		acts[0].Owner != testAddrA || !strings.Contains(acts[0].Note, "内部转账") {
		t.Fatalf("unexpected internal activity: %+v", acts[0])
	}
}

func TestInferredUSDTTransfersFromCalldata(t *testing.T) {
	direct := Transaction{TxID: "tx-direct"}
	direct.Ret = []Ret{{ContractRet: "SUCCESS"}}
	value, _ := json.Marshal(map[string]any{
		"owner_address":    testHexA,
		"contract_address": testHexB,
		"data": "a9059cbb" + topicWord(testHexC) +
			"00000000000000000000000000000000000000000000000000000000002625a0",
	})
	direct.RawData.Contract = []Contract{{
		Type:      "TriggerSmartContract",
		Parameter: Parameter{Value: value},
	}}

	pull := Transaction{TxID: "tx-pull"}
	pull.Ret = []Ret{{ContractRet: "SUCCESS"}}
	pullValue, _ := json.Marshal(map[string]any{
		"owner_address":    testHexC,
		"contract_address": testHexB,
		"data": "23b872dd" + topicWord(testHexA) + topicWord(testHexC) +
			"00000000000000000000000000000000000000000000000000000000004c4b40",
	})
	pull.RawData.Contract = []Contract{{
		Type:      "TriggerSmartContract",
		Parameter: Parameter{Value: pullValue},
	}}

	lines := inferredUSDTTransfers(makeBlock(120, "A", "A", direct, pull), testWatchlist(t), testAddrB)
	if len(lines) != 2 {
		t.Fatalf("inferred lines = %+v, want direct transfer and authorized debit", lines)
	}
	if !strings.Contains(lines[0], "2.5 USDT") || !strings.Contains(lines[0], "按参数推断") {
		t.Fatalf("unexpected direct line: %s", lines[0])
	}
	if !strings.Contains(lines[1], "5 USDT") {
		t.Fatalf("unexpected transferFrom line: %s", lines[1])
	}
}

type receiptRaceChain struct {
	*fakeChain
	onReceipt func()
}

func (r *receiptRaceChain) TransactionInfoByBlockNum(ctx context.Context, num int64) ([]TransactionInfo, error) {
	if r.onReceipt != nil {
		r.onReceipt()
	}
	return r.fakeChain.TransactionInfoByBlockNum(ctx, num)
}

func TestReceiptWorkerDropsTaskWhenBlockChangesDuringReceiptFetch(t *testing.T) {
	call := smartContractCall("tx-worker-race", testHexA, testHexB)
	blockA := makeBlock(95, "A", "A", call)
	chain := newFakeChain()
	chain.put(blockA)
	chain.infos["tx-worker-race"] = &TransactionInfo{
		ID:          "tx-worker-race",
		BlockNumber: 95,
		Log:         []Log{usdtLog(testHexA, testHexB, 1_000_000)},
	}

	cfg := &Config{PollIntervalSeconds: 1, NodeTimeoutSecs: 15, USDTContract: DefaultUSDTContract}
	store := testStore(t)
	wl := testWatchlist(t)
	pipe := receiptTestPipeline(cfg, wl, store)
	race := &receiptRaceChain{fakeChain: chain, onReceipt: func() {
		chain.replace(makeBlock(95, "B", "A", call))
	}}
	worker := NewReceiptWorker(cfg, race, wl, store, pipe, log.New(io.Discard, "", 0))

	if err := store.EnqueueReceiptTask(95, blockA.BlockID); err != nil {
		t.Fatal(err)
	}
	tasks := store.DueReceiptTasks(time.Now().Unix(), 1)
	if len(tasks) != 1 {
		t.Fatalf("receipt tasks = %d, want 1", len(tasks))
	}
	worker.process(context.Background(), tasks[0])

	if pending, _ := store.Stats(); pending != 0 {
		t.Fatalf("outbox = %d, want no alert attributed to the replaced block", pending)
	}
	if tasks, _ := store.ReceiptStats(); tasks != 0 {
		t.Fatalf("receipt tasks = %d, want the stale task dropped", tasks)
	}
}
