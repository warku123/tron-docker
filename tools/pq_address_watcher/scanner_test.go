package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type fakeChain struct {
	mu     sync.Mutex
	blocks map[int64]*Block
	infos  map[string]*TransactionInfo
}

func newFakeChain() *fakeChain {
	return &fakeChain{blocks: map[int64]*Block{}, infos: map[string]*TransactionInfo{}}
}

func (f *fakeChain) put(blocks ...*Block) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, b := range blocks {
		f.blocks[b.Number()] = b
	}
}

func (f *fakeChain) replace(blocks ...*Block) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, b := range blocks {
		f.blocks[b.Number()] = b
	}
}

func (f *fakeChain) headNum() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	var max int64
	for n := range f.blocks {
		if n > max {
			max = n
		}
	}
	return max
}

func (f *fakeChain) NowBlock(ctx context.Context) (*Block, error) {
	return f.BlockByNum(ctx, f.headNum())
}

func (f *fakeChain) BlockByNum(ctx context.Context, num int64) (*Block, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.blocks[num]
	if !ok {
		return nil, ErrBlockNotFound
	}
	return b, nil
}

func (f *fakeChain) TransactionInfoByBlockNum(ctx context.Context, num int64) ([]TransactionInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.blocks[num]
	if !ok {
		return nil, ErrBlockNotFound
	}
	var out []TransactionInfo
	for _, tx := range b.Transactions {
		if info, ok := f.infos[tx.TxID]; ok {
			out = append(out, *info)
		}
	}
	return out, nil
}

func fakeHash(num int64, fork string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s-%d", fork, num)))
	return hex.EncodeToString(sum[:])
}

func makeBlock(num int64, fork, parentFork string, txs ...Transaction) *Block {
	b := &Block{BlockID: fakeHash(num, fork)}
	b.BlockHeader.RawData.Number = num
	b.BlockHeader.RawData.ParentHash = fakeHash(num-1, parentFork)
	b.BlockHeader.RawData.Timestamp = 1_700_000_000_000 + num*3_000
	b.Transactions = txs
	return b
}

func makeChain(from, to int64, fork, parentFork string, txAt map[int64]Transaction) []*Block {
	var out []*Block
	for n := from; n <= to; n++ {
		var txs []Transaction
		if tx, ok := txAt[n]; ok {
			txs = append(txs, tx)
		}
		out = append(out, makeBlock(n, fork, parentFork, txs...))
	}
	return out
}

func trxTransfer(txID string, amountSun int64) Transaction {
	value, _ := json.Marshal(map[string]any{
		"owner_address": testHexA,
		"to_address":    testHexB,
		"amount":        amountSun,
	})
	tx := Transaction{TxID: txID}
	tx.Ret = []Ret{{ContractRet: "SUCCESS"}}
	tx.RawData.Contract = []Contract{{
		Type:      "TransferContract",
		Parameter: Parameter{Value: value},
	}}
	return tx
}

func permissionUpdate(txID string) Transaction {
	value, _ := json.Marshal(map[string]any{"owner_address": testHexA})
	tx := Transaction{TxID: txID}
	tx.Ret = []Ret{{ContractRet: "SUCCESS"}}
	tx.RawData.Contract = []Contract{{
		Type:      "AccountPermissionUpdateContract",
		Parameter: Parameter{Value: value},
	}}
	return tx
}

func smartContractCall(txID, ownerHex, contractHex string) Transaction {
	value, _ := json.Marshal(map[string]any{
		"owner_address":    ownerHex,
		"contract_address": contractHex,
		"call_value":       0,
	})
	tx := Transaction{TxID: txID}
	tx.Ret = []Ret{{ContractRet: "SUCCESS"}}
	tx.RawData.Contract = []Contract{{
		Type:      "TriggerSmartContract",
		Parameter: Parameter{Value: value},
	}}
	return tx
}

func newTestScannerWithWatchlist(t *testing.T, chain *fakeChain, store *Store, cfg *Config, wl *Watchlist) *Scanner {
	t.Helper()
	notifier := NewNotifier(cfg, store, log.New(io.Discard, "", 0))
	pipe := NewPipeline(cfg, wl, store, notifier, nil, log.New(io.Discard, "", 0))
	return NewScanner(cfg, chain, chain, wl, store, pipe, log.New(io.Discard, "", 0))
}

func newTestScanner(t *testing.T, chain *fakeChain, store *Store, cfg *Config) *Scanner {
	t.Helper()
	return newTestScannerWithWatchlist(t, chain, store, cfg, testWatchlist(t))
}

func scanUntilCaughtUp(t *testing.T, scanner *Scanner) {
	t.Helper()
	for i := 0; i < 400; i++ {
		caughtUp, err := scanner.Step(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if caughtUp {
			return
		}
	}
	t.Fatal("scanner did not catch up")
}

func TestScannerStartsAtHeadAndProcessesCurrentBlock(t *testing.T) {
	chain := newFakeChain()
	chain.put(makeChain(1, 100, "A", "A", map[int64]Transaction{
		100: trxTransfer("tx-head", 500_000_000),
	})...)

	cfg := &Config{PollIntervalSeconds: 1}
	store := testStore(t)
	scanner := newTestScanner(t, chain, store, cfg)

	if _, err := scanner.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if num, _, _ := store.Cursor(); num != 100 {
		t.Fatalf("cursor = %d, want 100", num)
	}
	pending, _ := store.Stats()
	if pending != 1 {
		t.Fatalf("pending = %d, want 1 alert for the head block", pending)
	}
}

func TestScannerBackfillsGapAndAppliesThreshold(t *testing.T) {
	chain := newFakeChain()
	chain.put(makeChain(1, 120, "A", "A", map[int64]Transaction{
		105: trxTransfer("tx-dust", 1),
		107: trxTransfer("tx-large", 200_000_000),
	})...)

	cfg := &Config{PollIntervalSeconds: 1}
	store := testStore(t)
	if err := store.SetCursor(104, fakeHash(104, "A"), []BlockRef{{Num: 104, Hash: fakeHash(104, "A")}}, 120); err != nil {
		t.Fatal(err)
	}

	wl := testWatchlistWith(t, "100", "0")
	scanner := newTestScannerWithWatchlist(t, chain, store, cfg, wl)
	scanUntilCaughtUp(t, scanner)

	if num, _, _ := store.Cursor(); num != 120 {
		t.Fatalf("cursor = %d, want 120", num)
	}
	pending, _ := store.Stats()
	if pending != 1 {
		t.Fatalf("pending = %d, want only the large transfer", pending)
	}
}

func TestScannerAlertsPermissionUpdateBelowThreshold(t *testing.T) {
	chain := newFakeChain()
	chain.put(makeChain(1, 50, "A", "A", map[int64]Transaction{
		50: permissionUpdate("tx-perm"),
	})...)

	cfg := &Config{PollIntervalSeconds: 1}
	store := testStore(t)
	scanner := newTestScanner(t, chain, store, cfg)
	scanUntilCaughtUp(t, scanner)

	notified := store.Snapshot().Notified
	if len(notified) != 1 || notified[0].Kind != KindPermissionUpdate {
		t.Fatalf("permission update not alerted: %+v", notified)
	}
}

func TestScannerAlertsUSDTTransfer(t *testing.T) {
	chain := newFakeChain()
	chain.put(makeChain(1, 50, "A", "A", map[int64]Transaction{
		50: smartContractCall("tx-usdt", testHexB, testHexA),
	})...)
	chain.infos["tx-usdt"] = &TransactionInfo{
		ID: "tx-usdt",
		Log: []Log{
			usdtLog(testHexB, testHexA, 1_500_000),
		},
	}

	cfg := &Config{PollIntervalSeconds: 1, USDTContract: DefaultUSDTContract}
	store := testStore(t)
	wl := testWatchlistWith(t, "1000", "1")
	scanner := newTestScannerWithWatchlist(t, chain, store, cfg, wl)
	scanUntilCaughtUp(t, scanner)

	notified := store.Snapshot().Notified
	if len(notified) != 1 {
		t.Fatalf("notified = %+v, want one USDT alert", notified)
	}
	if notified[0].Kind != KindUSDTTransfer || notified[0].AmountSun != 0 || notified[0].TxID != "tx-usdt" {
		t.Fatalf("unexpected USDT alert: %+v", notified[0])
	}
	if pending, _ := store.Stats(); pending != 1 {
		t.Fatalf("pending = %d, want 1", pending)
	}
}

func TestScannerDetectsSameHeightFork(t *testing.T) {
	chain := newFakeChain()
	chain.put(makeChain(1, 10, "A", "A", map[int64]Transaction{
		10: trxTransfer("tx-fork", 500_000_000),
	})...)

	cfg := &Config{PollIntervalSeconds: 1}
	store := testStore(t)
	scanner := newTestScanner(t, chain, store, cfg)
	scanUntilCaughtUp(t, scanner)
	if pending, _ := store.Stats(); pending != 1 {
		t.Fatalf("pending = %d, want the original alert", pending)
	}

	// Same height, different block hash, and the transaction is gone.
	chain.replace(makeBlock(10, "B", "A"))
	scanUntilCaughtUp(t, scanner)

	if num, hash, _ := store.Cursor(); num != 10 || hash != fakeHash(10, "B") {
		t.Fatalf("cursor = %d/%s, want 10/%s", num, hash, fakeHash(10, "B"))
	}
	if corrections := countCorrections(store); corrections != 1 {
		t.Fatalf("corrections = %d, want 1", corrections)
	}
}

func TestScannerCorrectsRealtimeAlertAboveCursor(t *testing.T) {
	chain := newFakeChain()
	chain.put(makeChain(1, 10, "A", "A", nil)...)

	cfg := &Config{PollIntervalSeconds: 1}
	store := testStore(t)
	if err := store.SetCursor(8, fakeHash(8, "A"), []BlockRef{{Num: 8, Hash: fakeHash(8, "A")}}, 10); err != nil {
		t.Fatal(err)
	}
	// A realtime event reported block 10 on fork A, but the scanner never saw
	// that block; the node then switched to fork B above the scan cursor.
	if _, err := store.EnqueueAlert(Activity{
		Key:       activityKey("tx-rt", 0, fakeHash(10, "A")),
		TxID:      "tx-rt",
		BlockNum:  10,
		BlockHash: fakeHash(10, "A"),
		Owner:     testAddrA,
		Kind:      KindTRXTransfer,
		AmountSun: 500_000_000,
	}, "alert", ""); err != nil {
		t.Fatal(err)
	}

	chain.replace(makeBlock(9, "B", "A"))
	chain.replace(makeChain(10, 12, "B", "B", nil)...)

	scanner := newTestScanner(t, chain, store, cfg)
	scanUntilCaughtUp(t, scanner)

	if corrections := countCorrections(store); corrections != 1 {
		t.Fatalf("corrections = %d, want 1 for the realtime-only alert", corrections)
	}
	if !store.Snapshot().Notified[0].Corrected {
		t.Fatal("realtime alert should be marked corrected")
	}
}

func TestScannerDoesNotAdvanceCursorWhenAlertCannotPersist(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "state.json")
	store, err := OpenStore(statePath, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	chain := newFakeChain()
	chain.put(makeChain(1, 100, "A", "A", map[int64]Transaction{
		100: trxTransfer("tx-blocked", 500_000_000),
	})...)
	if err := store.SetCursor(99, fakeHash(99, "A"), []BlockRef{{Num: 99, Hash: fakeHash(99, "A")}}, 100); err != nil {
		t.Fatal(err)
	}
	// Force saveAlertsLocked to fail even when the test runs as root.
	if err := os.MkdirAll(filepath.Join(statePath, "blocker"), 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := &Config{PollIntervalSeconds: 1}
	scanner := newTestScanner(t, chain, store, cfg)
	if _, err := scanner.Step(context.Background()); err == nil {
		t.Fatal("expected the alert persistence to fail")
	}
	if num, _, _ := store.Cursor(); num != 99 {
		t.Fatalf("cursor = %d, want 99 (block must be retried)", num)
	}
	if scanner.cursor != 99 {
		t.Fatalf("in-memory cursor = %d, want 99", scanner.cursor)
	}
}

func TestScannerRewindsForkAndCorrectsDroppedAlert(t *testing.T) {
	oldTx := trxTransfer("tx-old", 500_000_000)
	chain := newFakeChain()
	chain.put(makeChain(1, 10, "A", "A", map[int64]Transaction{10: oldTx})...)

	cfg := &Config{PollIntervalSeconds: 1}
	store := testStore(t)

	oldKey := activityKey("tx-old", 0, fakeHash(10, "A"))
	if _, err := store.EnqueueAlert(Activity{
		Key: oldKey, TxID: "tx-old", BlockNum: 10, BlockHash: fakeHash(10, "A"),
		Owner: testAddrA, Kind: KindTRXTransfer, AmountSun: 500_000_000,
	}, "alert", ""); err != nil {
		t.Fatal(err)
	}
	if err := store.SetCursor(10, fakeHash(10, "A"), []BlockRef{
		{Num: 8, Hash: fakeHash(8, "A")},
		{Num: 9, Hash: fakeHash(9, "A")},
		{Num: 10, Hash: fakeHash(10, "A")},
	}, 10); err != nil {
		t.Fatal(err)
	}

	// Fork B diverges at block 9 and does not include the reported transaction.
	chain.replace(makeBlock(9, "B", "A"))
	chain.replace(makeChain(10, 12, "B", "B", nil)...)

	scanner := newTestScanner(t, chain, store, cfg)
	scanUntilCaughtUp(t, scanner)

	if num, hash, _ := store.Cursor(); num != 12 || hash != fakeHash(12, "B") {
		t.Fatalf("cursor = %d/%s, want 12/%s", num, hash, fakeHash(12, "B"))
	}
	if corrections := countCorrections(store); corrections != 1 {
		t.Fatalf("corrections = %d, want 1 (outbox=%+v)", corrections, store.Snapshot().Outbox)
	}
	if !store.Snapshot().Notified[0].Corrected {
		t.Fatal("notified record should be marked corrected")
	}
}

func TestScannerKeepsAlertsWhenTransactionSurvivesReorg(t *testing.T) {
	tx := trxTransfer("tx-kept", 500_000_000)
	chain := newFakeChain()
	chain.put(makeChain(1, 10, "A", "A", map[int64]Transaction{10: tx})...)

	cfg := &Config{PollIntervalSeconds: 1}
	store := testStore(t)
	key := activityKey("tx-kept", 0, fakeHash(10, "A"))
	if _, err := store.EnqueueAlert(Activity{
		Key: key, TxID: "tx-kept", BlockNum: 10, BlockHash: fakeHash(10, "A"),
		Owner: testAddrA, Kind: KindTRXTransfer, AmountSun: 500_000_000,
	}, "alert", ""); err != nil {
		t.Fatal(err)
	}
	if err := store.SetCursor(10, fakeHash(10, "A"), []BlockRef{
		{Num: 9, Hash: fakeHash(9, "A")},
		{Num: 10, Hash: fakeHash(10, "A")},
	}, 10); err != nil {
		t.Fatal(err)
	}

	// The replacement fork re-includes the same transaction at the same height.
	chain.replace(makeBlock(9, "B", "A"))
	chain.replace(makeChain(10, 11, "B", "B", map[int64]Transaction{10: tx})...)

	scanner := newTestScanner(t, chain, store, cfg)
	scanUntilCaughtUp(t, scanner)
	if corrections := countCorrections(store); corrections != 0 {
		t.Fatalf("unexpected correction for a transaction that survived: %d", corrections)
	}
}

func TestScannerCorrectsLateRealtimeAlertAtTip(t *testing.T) {
	chain := newFakeChain()
	chain.put(makeChain(1, 10, "A", "A", nil)...)

	cfg := &Config{PollIntervalSeconds: 1}
	store := testStore(t)
	scanner := newTestScanner(t, chain, store, cfg)
	scanUntilCaughtUp(t, scanner)

	// The realtime subscriber writes the alert only after the scanner already
	// processed this height on the canonical fork.
	oldHash := fakeHash(10, "OLD")
	if _, err := store.EnqueueAlert(Activity{
		Key: activityKey("tx-late", 0, oldHash), TxID: "tx-late", BlockNum: 10,
		BlockHash: oldHash, Owner: testAddrA, Kind: KindTRXTransfer, AmountSun: 500_000_000,
	}, "alert", ""); err != nil {
		t.Fatal(err)
	}

	caughtUp, err := scanner.Step(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !caughtUp {
		t.Fatal("scanner should still be caught up")
	}
	if corrections := countCorrections(store); corrections != 1 {
		t.Fatalf("corrections = %d, want 1 for the late realtime alert", corrections)
	}
	due := store.Due(time.Now().Unix(), 10)
	if len(due) != 1 || due[0].Kind != "alert" {
		t.Fatalf("due = %+v, the correction must not overtake the alert", due)
	}
}

func countCorrections(store *Store) int {
	var n int
	for _, p := range store.Snapshot().Outbox {
		if p.Kind == "correction" {
			n++
		}
	}
	return n
}

func TestScannerDiscardsReceiptAlertsWhenBlockChangesDuringFetch(t *testing.T) {
	call := smartContractCall("tx-scan-race", testHexA, testHexB)
	chain := newFakeChain()
	chain.put(makeChain(1, 10, "A", "A", map[int64]Transaction{10: call})...)
	chain.infos["tx-scan-race"] = &TransactionInfo{
		ID:          "tx-scan-race",
		BlockNumber: 10,
		Log:         []Log{usdtLog(testHexA, testHexB, 1_000_000)},
	}

	cfg := &Config{PollIntervalSeconds: 1, NodeTimeoutSecs: 15, USDTContract: DefaultUSDTContract}
	store := testStore(t)
	wl := testWatchlist(t)
	pipe := receiptTestPipeline(cfg, wl, store)
	race := &receiptRaceChain{fakeChain: chain, onReceipt: func() {
		chain.replace(makeBlock(10, "B", "A", call))
	}}
	scanner := NewScanner(cfg, race, race, wl, store, pipe, log.New(io.Discard, "", 0))

	scanUntilCaughtUp(t, scanner)

	notified := store.Snapshot().Notified
	if len(notified) != 1 {
		t.Fatalf("notified = %+v, want one alert on the replacement block", notified)
	}
	if notified[0].BlockHash != fakeHash(10, "B") {
		t.Fatalf("alert attributed to block %s, want the replacement block %s",
			notified[0].BlockHash, fakeHash(10, "B"))
	}
}
