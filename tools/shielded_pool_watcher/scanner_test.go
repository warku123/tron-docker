package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

var errTestNodeDown = errors.New("simulated node unreachable")

type txInfoPair struct {
	tx   Transaction
	info TransactionInfo
}

func poolOut(t *testing.T, txID string, usdt int64) txInfoPair {
	t.Helper()
	tx, info := makeTransferTx(t, txID, testPool, testOther, usdt*1_000_000, testUSDT)
	return txInfoPair{tx, info}
}

func poolIn(t *testing.T, txID string, usdt int64) txInfoPair {
	t.Helper()
	tx, info := makeTransferTx(t, txID, testOther, testPool, usdt*1_000_000, testUSDT)
	return txInfoPair{tx, info}
}

type fakeChain struct {
	mu          sync.Mutex
	baseNum     int64
	blocks      []*Block
	infos       [][]TransactionInfo
	gen         int
	solidNum    int64
	err         error
	infoErr     map[int64]error
	missingTx   map[int64]string // blockNum -> txID to omit from receipts
	confirmFlip map[int64]bool   // return different blockID on second BlockByNum call

	blockCalls map[int64]int
	infoCalls  map[int64]int
}

func newFakeChain(startNum int64, startTSMS int64) *fakeChain {
	f := &fakeChain{
		baseNum:     startNum,
		gen:         1,
		infoErr:     map[int64]error{},
		missingTx:   map[int64]string{},
		confirmFlip: map[int64]bool{},
		blockCalls:  map[int64]int{},
		infoCalls:   map[int64]int{},
	}
	b := makeBlock(startNum, startTSMS, fmt.Sprintf("%064x", 1), nil)
	f.blocks = append(f.blocks, b)
	f.infos = append(f.infos, nil)
	f.solidNum = startNum
	return f
}

func (f *fakeChain) blockHash(num int64) string {
	return fmt.Sprintf("%064x", num*1000+int64(f.gen))
}

func (f *fakeChain) Add(tsMS int64, pairs ...txInfoPair) *Block {
	f.mu.Lock()
	defer f.mu.Unlock()
	prev := f.blocks[len(f.blocks)-1]
	num := prev.Number() + 1
	var txs []Transaction
	var rawInfos []TransactionInfo
	for _, p := range pairs {
		txs = append(txs, p.tx)
		rawInfos = append(rawInfos, p.info)
	}
	b := makeBlock(num, tsMS, prev.BlockID, txs)
	b.BlockID = f.blockHash(num)
	f.blocks = append(f.blocks, b)
	f.infos = append(f.infos, completeReceipts(b, rawInfos))
	f.solidNum = num
	return b
}

func (f *fakeChain) ReplaceFrom(startHeight int64, offsetsSec []int64, flowsPerBlock [][]txInfoPair) {
	f.mu.Lock()
	defer f.mu.Unlock()
	idx := int(startHeight - f.baseNum)
	f.blocks = f.blocks[:idx]
	f.infos = f.infos[:idx]
	f.gen++
	for i, off := range offsetsSec {
		tsMS := f.blocks[len(f.blocks)-1].TimestampMS() + off*1000
		var pairs []txInfoPair
		if i < len(flowsPerBlock) {
			pairs = flowsPerBlock[i]
		}
		prev := f.blocks[len(f.blocks)-1]
		num := prev.Number() + 1
		var txs []Transaction
		var rawInfos []TransactionInfo
		for _, p := range pairs {
			txs = append(txs, p.tx)
			rawInfos = append(rawInfos, p.info)
		}
		b := makeBlock(num, tsMS, prev.BlockID, txs)
		b.BlockID = f.blockHash(num)
		f.blocks = append(f.blocks, b)
		f.infos = append(f.infos, completeReceipts(b, rawInfos))
	}
	f.solidNum = f.blocks[len(f.blocks)-1].Number()
}

func (f *fakeChain) SolidityHead(ctx context.Context) (int64, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return 0, "", f.err
	}
	b := f.blocks[f.solidNum-f.baseNum]
	return b.Number(), b.BlockID, nil
}

func (f *fakeChain) NowBlock(ctx context.Context) (*Block, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	last := f.blocks[len(f.blocks)-1]
	cp := *last
	return &cp, nil
}

func (f *fakeChain) BlockByNum(ctx context.Context, num int64) (*Block, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blockCalls[num]++
	idx := int(num - f.baseNum)
	if idx < 0 || idx >= len(f.blocks) {
		return nil, ErrBlockNotFound
	}
	b := *f.blocks[idx]
	// Simulate a block switch that happens after receipts are read (so
	// pre-receipt head/batch fetches see the old block and confirm sees new).
	if f.confirmFlip[num] && f.infoCalls[num] > 0 {
		b.BlockID = strings.Repeat("f", 64)
	}
	return &b, nil
}

func (f *fakeChain) TransactionInfoByBlockNum(ctx context.Context, num int64) ([]TransactionInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.infoCalls[num]++
	if err := f.infoErr[num]; err != nil {
		return nil, err
	}
	idx := int(num - f.baseNum)
	if idx < 0 || idx >= len(f.infos) {
		return nil, nil
	}
	src := f.infos[idx]
	out := make([]TransactionInfo, 0, len(src))
	for _, in := range src {
		if omit, ok := f.missingTx[num]; ok && omit != "" && strings.EqualFold(in.ID, omit) {
			continue
		}
		out = append(out, in)
	}
	return out, nil
}

func (f *fakeChain) SetSolid(num int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.solidNum = num
}

func runUntilCaughtUp(t *testing.T, s *Scanner, maxSteps int) {
	t.Helper()
	for i := 0; i < maxSteps; i++ {
		caughtUp, _, err := s.Step(t.Context())
		if err != nil {
			t.Fatalf("step %d failed: %v", i, err)
		}
		if caughtUp {
			return
		}
	}
	t.Fatalf("scanner did not catch up in %d steps", maxSteps)
}

func TestScannerFreshStartSkipsPartialPeriodsAndSkipsReceiptsBeforeTracking(t *testing.T) {
	loc := shanghaiLoc(t)
	t0 := hourFloor(time.Now(), loc).Add(2 * time.Hour)
	f := newFakeChain(10000, t0.UnixMilli())
	skipBlock := f.Add(t0.Add(10*time.Minute).UnixMilli(), poolOut(t, "skippedtx", 999999))

	cfg := defaultTestConfig(t)
	s, err := OpenStore(stateFilePath(cfg), cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	sc := NewScanner(cfg, f, s, nil, discardLogger())

	if _, _, err := sc.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	st := s.Snapshot()
	trackingStart := time.UnixMilli(st.TrackingFromMS)
	if trackingStart.UnixMilli() <= skipBlock.TimestampMS() {
		t.Fatalf("skipped block must be before TrackingFrom (%s vs %s)", trackingStart, time.UnixMilli(skipBlock.TimestampMS()))
	}

	txOut, infoOut := makeTransferTx(t, "burn1", testPool, testOther, 305_583_550000, testUSDT)
	pureTx := Transaction{TxID: "puretrx", Ret: []Ret{{ContractRet: "SUCCESS"}}}
	pureTx.RawData.Contract = []Contract{{Type: "TransferContract"}}

	bBurn := f.Add(trackingStart.Add(5*time.Minute).UnixMilli(), txInfoPair{txOut, infoOut})
	bPure := f.Add(trackingStart.Add(6*time.Minute).UnixMilli(), txInfoPair{pureTx, TransactionInfo{ID: "puretrx", Receipt: TransactionReceipt{Result: "SUCCESS"}}})
	bClose := f.Add(trackingStart.Add(time.Hour + 3*time.Second).UnixMilli())
	f.SetSolid(bClose.Number())

	runUntilCaughtUp(t, sc, 10)

	st = s.Snapshot()
	if len(st.Outbox) != 1 {
		t.Fatalf("expected 1 alert for first full hour, got %d", len(st.Outbox))
	}
	p := st.Outbox[0]
	if !strings.Contains(p.Text, "305,583.55 USDT") || !strings.Contains(p.Text, "🟡") {
		t.Fatalf("alert content mismatch:\n%s", p.Text)
	}
	if f.infoCalls[skipBlock.Number()] != 0 {
		t.Fatalf("pre-tracking block receipts must not be fetched, calls=%d", f.infoCalls[skipBlock.Number()])
	}
	if f.infoCalls[bPure.Number()] != 0 {
		t.Fatalf("pure TRX block receipts must not be fetched, calls=%d", f.infoCalls[bPure.Number()])
	}
	if f.infoCalls[bBurn.Number()] == 0 {
		t.Fatal("tracked contract block receipts must be fetched")
	}
	// Solidified blocks skip redundant second block fetch.
	f.mu.Lock()
	burnCalls := f.blockCalls[bBurn.Number()]
	f.mu.Unlock()
	if burnCalls != 1 {
		t.Fatalf("solidified block should be fetched once, got %d fetches", burnCalls)
	}
}

func TestScannerReceiptGapBlocksCursorAndPreventsPrematureSettlement(t *testing.T) {
	loc := shanghaiLoc(t)
	t0 := hourFloor(time.Now(), loc).Add(2 * time.Hour)
	f := newFakeChain(20000, t0.UnixMilli())

	cfg := defaultTestConfig(t)
	cfg.Node.BatchSize = 50
	s, err := OpenStore(stateFilePath(cfg), cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	sc := NewScanner(cfg, f, s, nil, discardLogger())
	if _, _, err := sc.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	trackingStart := time.UnixMilli(s.Snapshot().TrackingFromMS)

	f.Add(trackingStart.Add(5*time.Minute).UnixMilli(), poolOut(t, "out350k", 350000))
	bGap := f.Add(trackingStart.Add(10*time.Minute).UnixMilli(), poolOut(t, "gapburn", 50000))
	bAfter := f.Add(trackingStart.Add(time.Hour + 2*time.Minute).UnixMilli())
	f.SetSolid(bAfter.Number())

	f.missingTx[bGap.Number()] = "gapburn"

	caughtUp, _, stepErr := sc.Step(t.Context())
	if stepErr == nil {
		t.Fatal("expected receipt gap error")
	}
	if caughtUp {
		t.Fatal("must not report caught up while stuck on missing receipts")
	}
	st := s.Snapshot()
	if st.LastBlockNum != bGap.Number()-1 {
		t.Fatalf("cursor must stop before gap block %d, got %d", bGap.Number(), st.LastBlockNum)
	}
	if st.ReceiptRetry == nil || st.ReceiptRetry.BlockNum != bGap.Number() {
		t.Fatalf("receipt retry not recorded: %+v", st.ReceiptRetry)
	}
	if len(st.Outbox) != 0 {
		t.Fatalf("window must not settle while earlier block receipts are missing: %+v", st.Outbox)
	}

	prevCalls := f.infoCalls[bGap.Number()]
	_, _, _ = sc.Step(t.Context())
	if f.infoCalls[bGap.Number()] != prevCalls {
		t.Fatal("scanner must respect receipt retry backoff")
	}

	delete(f.missingTx, bGap.Number())
	_ = s.Update(func(tx *txState) error {
		if tx.st.ReceiptRetry != nil {
			tx.st.ReceiptRetry.NextAttempt = time.Now().Unix() - 1
		}
		return nil
	})
	runUntilCaughtUp(t, sc, 20)

	st = s.Snapshot()
	if st.ReceiptRetry != nil {
		t.Fatalf("receipt retry must clear after recovery: %+v", st.ReceiptRetry)
	}
	if len(st.Outbox) != 1 || !strings.Contains(st.Outbox[0].Text, "400,000 USDT") {
		t.Fatalf("expected 1 alert of 400,000 USDT after recovery, got %+v", st.Outbox)
	}
}

func TestScannerRestartMidHourPreservesFlowsAndNoDuplicate(t *testing.T) {
	loc := shanghaiLoc(t)
	t0 := hourFloor(time.Now(), loc).Add(2 * time.Hour)
	f := newFakeChain(30000, t0.UnixMilli())

	cfg := defaultTestConfig(t)
	path := stateFilePath(cfg)
	s, err := OpenStore(path, cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	sc := NewScanner(cfg, f, s, nil, discardLogger())
	if _, _, err := sc.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	trackingStart := time.UnixMilli(s.Snapshot().TrackingFromMS)

	b1 := f.Add(trackingStart.Add(5*time.Minute).UnixMilli(), poolIn(t, "in100", 100000))
	b2 := f.Add(trackingStart.Add(10*time.Minute).UnixMilli(), poolOut(t, "out450k", 450000))
	f.SetSolid(b2.Number())
	// Scan into hour but NOT past its end -> flows recorded, window not settled yet.
	caughtUp, _, err := sc.Step(t.Context())
	if err != nil || !caughtUp {
		t.Fatalf("expected caught up inside hour, caughtUp=%v err=%v", caughtUp, err)
	}
	if len(s.Snapshot().Outbox) != 0 {
		t.Fatal("hour must not settle mid-hour")
	}

	// Simulate process restart: reopen a brand-new Store from disk.
	s2, err := OpenStore(path, cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	sc2 := NewScanner(cfg, f, s2, nil, discardLogger())

	b3 := f.Add(trackingStart.Add(40*time.Minute).UnixMilli(), poolOut(t, "out200k", 200000))
	b4 := f.Add(trackingStart.Add(time.Hour + 3*time.Second).UnixMilli())
	f.SetSolid(b4.Number())
	_ = b1
	_ = b3
	runUntilCaughtUp(t, sc2, 20)

	st := s2.Snapshot()
	if len(st.Outbox) != 1 {
		t.Fatalf("expected 1 alert after restart, got %d", len(st.Outbox))
	}
	// Net = 450k + 200k - 100k = 550k -> critical. 2 OUT txs, 1 IN tx.
	text := st.Outbox[0].Text
	if !strings.Contains(text, "🔴") || !strings.Contains(text, "550,000 USDT") ||
		!strings.Contains(text, "存入总额: 100,000 USDT（1 笔）") ||
		!strings.Contains(text, "取出总额: 650,000 USDT（2 笔）") {
		t.Fatalf("restart summary mismatch:\n%s", text)
	}

	// Additional catch-up ticks must not emit again.
	runUntilCaughtUp(t, sc2, 5)
	if len(s2.Snapshot().Outbox) != 1 {
		t.Fatal("duplicate alert emitted on subsequent ticks")
	}
}

func TestScannerCatchUpMultipleHoursAfterOutage(t *testing.T) {
	loc := shanghaiLoc(t)
	t0 := hourFloor(time.Now(), loc).Add(2 * time.Hour)
	f := newFakeChain(40000, t0.UnixMilli())

	cfg := defaultTestConfig(t)
	cfg.Node.BatchSize = 5 // force multi-batch catch-up
	s, err := OpenStore(stateFilePath(cfg), cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	sc := NewScanner(cfg, f, s, nil, discardLogger())
	if _, _, err := sc.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	trackingStart := time.UnixMilli(s.Snapshot().TrackingFromMS)

	for h := 0; h < 3; h++ {
		base := trackingStart.Add(time.Duration(h) * time.Hour)
		// Spread blocks across each hour so batch boundaries are exercised.
		for k := 0; k < 8; k++ {
			var pairs []txInfoPair
			if k == 2 {
				pairs = append(pairs, poolOut(t, fmt.Sprintf("out-h%d-k%d", h, k), 350000))
			}
			f.Add(base.Add(time.Duration(k*7)*time.Minute).UnixMilli(), pairs...)
		}
	}
	bAfter := f.Add(trackingStart.Add(3*time.Hour + 10*time.Second).UnixMilli())
	f.SetSolid(bAfter.Number())

	runUntilCaughtUp(t, sc, 50)
	st := s.Snapshot()
	if len(st.Outbox) != 3 {
		t.Fatalf("expected 3 separate hourly alerts, got %d", len(st.Outbox))
	}
	for i, p := range st.Outbox {
		if !strings.Contains(p.Text, "350,000 USDT") {
			t.Fatalf("alert %d wrong amount:\n%s", i, p.Text)
		}
		if i > 0 && st.Outbox[i-1].Key >= p.Key {
			// Keys contain timestamps; verify chronological order of windows.
			t.Fatalf("expected chronological order: %s vs %s", st.Outbox[i-1].Key, p.Key)
		}
	}
}

func TestScannerConfirmBlockFlipDoesNotAdvanceCursor(t *testing.T) {
	loc := shanghaiLoc(t)
	t0 := hourFloor(time.Now(), loc).Add(2 * time.Hour)
	f := newFakeChain(45000, t0.UnixMilli())

	cfg := defaultTestConfig(t)
	falsy := false
	cfg.Node.SolidifiedOnly = &falsy // block re-confirmation runs for unsolidified blocks
	s, err := OpenStore(stateFilePath(cfg), cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	sc := NewScanner(cfg, f, s, nil, discardLogger())
	_, _, _ = sc.Step(t.Context())
	trackingStart := time.UnixMilli(s.Snapshot().TrackingFromMS)

	b := f.Add(trackingStart.Add(time.Minute).UnixMilli(), poolOut(t, "flipout", 400000))
	f.SetSolid(b.Number())
	f.confirmFlip[b.Number()] = true

	_, _, stepErr := sc.Step(t.Context())
	if stepErr == nil {
		t.Fatal("expected error when block changes while reading receipts")
	}
	if s.Snapshot().LastBlockNum >= b.Number() {
		t.Fatal("cursor must not advance past block that changed during receipt read")
	}

	// Resolve flip and allow backoff to expire.
	f.confirmFlip[b.Number()] = false
	_ = s.Update(func(tx *txState) error {
		if tx.st.ReceiptRetry != nil {
			tx.st.ReceiptRetry.NextAttempt = 0
		}
		return nil
	})
	runUntilCaughtUp(t, sc, 10)
	st := s.Snapshot()
	if st.LastBlockNum != b.Number() {
		t.Fatalf("expected cursor at block %d, got %d", b.Number(), st.LastBlockNum)
	}
	if len(st.Flows) != 1 {
		t.Fatalf("flow must be recorded exactly once, got %d", len(st.Flows))
	}
}

func TestScannerReorgRewindAndCorrectionUnsolidified(t *testing.T) {
	loc := shanghaiLoc(t)
	t0 := hourFloor(time.Now(), loc).Add(2 * time.Hour)
	f := newFakeChain(50000, t0.UnixMilli())

	cfg := defaultTestConfig(t)
	falsy := false
	cfg.Node.SolidifiedOnly = &falsy
	s, err := OpenStore(stateFilePath(cfg), cfg, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	sc := NewScanner(cfg, f, s, nil, discardLogger())
	_, _, _ = sc.Step(t.Context())
	trackingStart := time.UnixMilli(s.Snapshot().TrackingFromMS)

	// Hour H1: build a block before the hour end (common ancestor candidate) and a big burn inside H1.
	bAnc := f.Add(trackingStart.Add(5 * time.Minute).UnixMilli())
	bBurn := f.Add(trackingStart.Add(20*time.Minute).UnixMilli(), poolOut(t, "forkburn", 400000))
	bClose := f.Add(trackingStart.Add(time.Hour + 3*time.Second).UnixMilli())

	// Unsolidified mode uses NowBlock as target head; add a block further so NowBlock is bClose.
	f.SetSolid(bClose.Number())
	runUntilCaughtUp(t, sc, 10)

	st := s.Snapshot()
	if len(st.Outbox) != 1 {
		t.Fatalf("expected initial alert before fork, got %d", len(st.Outbox))
	}
	// Simulate the alert having been delivered.
	_ = s.Update(func(tx *txState) error {
		tx.st.Outbox = nil
		return nil
	})

	// Replace chain starting at bBurn (after bAnc) with blocks that have NO outflow,
	// ending past H1 end. First replacement block's timestamp is offset relative to bAnc.
	offsetSec := (trackingStart.Add(21*time.Minute).UnixMilli() - bAnc.TimestampMS()) / 1000
	f.ReplaceFrom(bBurn.Number(), []int64{int64(offsetSec), 3600 + 10}, [][]txInfoPair{nil, nil})

	// NowBlock returns new head; cursor is still at old bClose number (or close).
	// Run steps until reorg handled and new branch rescanned.
	var lastErr error
	for i := 0; i < 20; i++ {
		_, _, err := sc.Step(t.Context())
		lastErr = err
		st = s.Snapshot()
		if len(st.Outbox) > 0 {
			break
		}
	}
	if len(st.Outbox) == 0 {
		t.Fatalf("expected correction outbox item after reorg, lastErr=%v st=%+v", lastErr, st)
	}
	p := st.Outbox[0]
	if !strings.Contains(p.Text, "更正") || !strings.Contains(p.Text, "告警撤销") {
		t.Fatalf("expected correction/revoke message after reorg, got:\n%s", p.Text)
	}
	// Old fork flows must not remain in state.
	for _, f := range st.Flows {
		if f.TxID == "forkburn" {
			t.Fatal("forked-out flow still present in state")
		}
	}
}
