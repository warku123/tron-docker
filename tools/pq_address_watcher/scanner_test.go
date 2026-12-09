package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"sync"
	"testing"
)

type fakeChain struct {
	mu     sync.Mutex
	blocks map[int64]*Block
}

func newFakeChain() *fakeChain {
	return &fakeChain{blocks: map[int64]*Block{}}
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

func newTestScanner(t *testing.T, chain *fakeChain, store *Store, cfg *Config) *Scanner {
	t.Helper()
	wl := testWatchlist(t)
	notifier := NewNotifier(cfg, store, log.New(io.Discard, "", 0))
	pipe := NewPipeline(cfg, wl, store, notifier, log.New(io.Discard, "", 0))
	return NewScanner(cfg, chain, wl, store, pipe, log.New(io.Discard, "", 0))
}

func TestScannerStartsAtHeadAndProcessesCurrentBlock(t *testing.T) {
	chain := newFakeChain()
	chain.put(makeChain(1, 100, "A", "A", map[int64]Transaction{
		100: trxTransfer("tx-head", 500_000_000),
	})...)

	cfg := &Config{MinTRXSun: 100_000_000, PollIntervalSeconds: 1}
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

	cfg := &Config{MinTRXSun: 100_000_000, PollIntervalSeconds: 1}
	store := testStore(t)
	if err := store.SetCursor(104, fakeHash(104, "A"), []BlockRef{{Num: 104, Hash: fakeHash(104, "A")}}); err != nil {
		t.Fatal(err)
	}

	scanner := newTestScanner(t, chain, store, cfg)
	deadline := 200
	for i := 0; i < deadline; i++ {
		caughtUp, err := scanner.Step(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if caughtUp {
			break
		}
	}

	if num, _, _ := store.Cursor(); num != 120 {
		t.Fatalf("cursor = %d, want 120", num)
	}
	pending, _ := store.Stats()
	if pending != 1 {
		t.Fatalf("pending = %d, want only the large transfer", pending)
	}
}

func TestScannerRewindsForkAndCorrectsDroppedAlert(t *testing.T) {
	oldTx := trxTransfer("tx-old", 500_000_000)
	chain := newFakeChain()
	chain.put(makeChain(1, 10, "A", "A", map[int64]Transaction{10: oldTx})...)

	cfg := &Config{MinTRXSun: 100_000_000, PollIntervalSeconds: 1}
	store := testStore(t)

	oldKey := activityKey("tx-old", 0, fakeHash(10, "A"))
	if !store.EnqueueAlert(Activity{
		Key: oldKey, TxID: "tx-old", BlockNum: 10, BlockHash: fakeHash(10, "A"),
		Owner: testAddrA, Kind: KindTRXTransfer, AmountSun: 500_000_000,
	}, "alert", "") {
		t.Fatal("seed alert was not queued")
	}
	if err := store.SetCursor(10, fakeHash(10, "A"), []BlockRef{
		{Num: 8, Hash: fakeHash(8, "A")},
		{Num: 9, Hash: fakeHash(9, "A")},
		{Num: 10, Hash: fakeHash(10, "A")},
	}); err != nil {
		t.Fatal(err)
	}

	// Fork B diverges at block 9 and does not include the reported transaction.
	chain.replace(makeBlock(9, "B", "A"))
	chain.replace(makeChain(10, 12, "B", "B", nil)...)

	scanner := newTestScanner(t, chain, store, cfg)
	for i := 0; i < 200; i++ {
		caughtUp, err := scanner.Step(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if caughtUp {
			break
		}
	}

	if num, hash, _ := store.Cursor(); num != 12 || hash != fakeHash(12, "B") {
		t.Fatalf("cursor = %d/%s, want 12/%s", num, hash, fakeHash(12, "B"))
	}
	st := store.Snapshot()
	var corrections int
	for _, p := range st.Outbox {
		if p.Kind == "correction" {
			corrections++
		}
	}
	if corrections != 1 {
		t.Fatalf("corrections = %d, want 1 (outbox=%+v)", corrections, st.Outbox)
	}
	if !st.Notified[0].Corrected {
		t.Fatal("notified record should be marked corrected")
	}
}

func TestScannerKeepsAlertsWhenTransactionSurvivesReorg(t *testing.T) {
	tx := trxTransfer("tx-kept", 500_000_000)
	chain := newFakeChain()
	chain.put(makeChain(1, 10, "A", "A", map[int64]Transaction{10: tx})...)

	cfg := &Config{MinTRXSun: 100_000_000, PollIntervalSeconds: 1}
	store := testStore(t)
	key := activityKey("tx-kept", 0, fakeHash(10, "A"))
	store.EnqueueAlert(Activity{
		Key: key, TxID: "tx-kept", BlockNum: 10, BlockHash: fakeHash(10, "A"),
		Owner: testAddrA, Kind: KindTRXTransfer, AmountSun: 500_000_000,
	}, "alert", "")
	if err := store.SetCursor(10, fakeHash(10, "A"), []BlockRef{
		{Num: 9, Hash: fakeHash(9, "A")},
		{Num: 10, Hash: fakeHash(10, "A")},
	}); err != nil {
		t.Fatal(err)
	}

	// The replacement fork re-includes the same transaction at the same height.
	chain.replace(makeBlock(9, "B", "A"))
	chain.replace(makeChain(10, 11, "B", "B", map[int64]Transaction{10: tx})...)

	scanner := newTestScanner(t, chain, store, cfg)
	for i := 0; i < 200; i++ {
		caughtUp, err := scanner.Step(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if caughtUp {
			break
		}
	}
	for _, p := range store.Snapshot().Outbox {
		if p.Kind == "correction" {
			t.Fatalf("unexpected correction for a transaction that survived: %+v", p)
		}
	}
}
