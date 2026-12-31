package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

func joinPath(dir, name string) string {
	return filepath.Join(dir, name)
}

type ChainSource interface {
	SolidityHead(ctx context.Context) (int64, string, error)
	NowBlock(ctx context.Context) (*Block, error)
	BlockByNum(ctx context.Context, num int64) (*Block, error)
	TransactionInfoByBlockNum(ctx context.Context, num int64) ([]TransactionInfo, error)
}

type kicker interface {
	Kick()
}

type Scanner struct {
	cfg      *Config
	src      ChainSource
	store    *Store
	notifier kicker
	log      *log.Logger
	loc      *time.Location

	lastSuccess       time.Time
	lastProgressBlock int64
	lastLoggedErr     string
	lastErrorLogAt    time.Time
}

func NewScanner(cfg *Config, src ChainSource, store *Store, notifier kicker, logger *log.Logger) *Scanner {
	return &Scanner{
		cfg:      cfg,
		src:      src,
		store:    store,
		notifier: notifier,
		log:      logger,
		loc:      cfg.Location(),
	}
}

func (s *Scanner) Run(ctx context.Context) {
	s.lastSuccess = time.Now()
	for ctx.Err() == nil {
		caughtUp, retryAfter, err := s.Step(ctx)
		if ctx.Err() != nil {
			return
		}
		s.monitor(time.Now(), err)
		if err != nil {
			s.logScanError(err)
			wait := retryAfter
			if wait <= 0 {
				wait = 3 * time.Second
			}
			sleepContext(ctx, wait)
			continue
		}
		if retryAfter > 0 {
			sleepContext(ctx, retryAfter)
		} else if caughtUp {
			sleepContext(ctx, s.cfg.PollInterval())
		}
		// When catching up with no error, immediately process the next batch.
	}
}

func (s *Scanner) logScanError(err error) {
	msg := err.Error()
	now := time.Now()
	if msg != s.lastLoggedErr || now.Sub(s.lastErrorLogAt) > time.Minute {
		s.log.Printf("scan paused: %v", err)
		s.lastLoggedErr = msg
		s.lastErrorLogAt = now
	}
}

type receiptGapError struct {
	block int64
	cause string
}

func (e *receiptGapError) Error() string {
	return fmt.Sprintf("block %d receipts unavailable: %s", e.block, e.cause)
}

func (s *Scanner) Step(ctx context.Context) (caughtUp bool, retryAfter time.Duration, err error) {
	headBlock, err := s.fetchTargetHead(ctx)
	if err != nil {
		return false, 0, err
	}
	headNum, headHash, headTimeMS := headBlock.Number(), headBlock.BlockID, headBlock.TimestampMS()

	snap := s.store.Snapshot()
	if !snap.Started {
		return false, 0, s.initCursor(ctx, headBlock)
	}

	if snap.LastBlockNum > headNum {
		return false, 0, fmt.Errorf("node head %d is behind local cursor %d", headNum, snap.LastBlockNum)
	}

	if snap.LastBlockNum == headNum {
		if snap.LastBlockHash != "" && !strings.EqualFold(snap.LastBlockHash, headHash) {
			if rwErr := s.rewindToCommonAncestor(ctx, snap, headNum); rwErr != nil {
				return false, 0, rwErr
			}
			return false, 0, errors.New("canonical block hash changed at cursor; rewound to common ancestor")
		}
		now := time.Now().Unix()
		if err := s.store.Update(func(tx *txState) error {
			tx.st.HeadBlockNum = headNum
			tx.st.HeadBlockHash = headHash
			tx.st.HeadTimeMS = headTimeMS
			tx.st.LastScanAt = now
			return nil
		}); err != nil {
			return false, 0, err
		}
		return true, 0, nil
	}

	fromNum := snap.LastBlockNum + 1
	target := snap.LastBlockNum + int64(s.cfg.Node.BatchSize)
	if target > headNum {
		target = headNum
	}

	curNum, curHash, curTimeMS := snap.LastBlockNum, snap.LastBlockHash, snap.LastBlockTimeMS
	recent := append([]BlockRef(nil), snap.RecentBlocks...)
	var curRetry *ReceiptRetry
	if snap.ReceiptRetry != nil {
		rr := *snap.ReceiptRetry
		curRetry = &rr
	}

	// Respect an existing receipt backoff before issuing batch requests.
	if curRetry != nil && curRetry.BlockNum == fromNum {
		if waitSec := curRetry.NextAttempt - time.Now().Unix(); waitSec > 0 {
			retryAfter = time.Duration(waitSec) * time.Second
			return false, retryAfter, &receiptGapError{block: fromNum, cause: "waiting retry backoff"}
		}
	}

	results := s.fetchBatchParallel(ctx, fromNum, target, headNum, headBlock, snap.TrackingFromMS)

	var newFlows []Flow
	batchSeen := make(map[string]struct{})
	var batchErr error
	reorgAt := int64(0)

	// Apply results strictly in height order. Cursor and window state only
	// advance over contiguous blocks whose receipts were complete.
	for num := fromNum; num <= target; num++ {
		res := results[num-fromNum]
		if res.block == nil && res.err == nil {
			// Unprocessed job skipped after an earlier fatal cancellation.
			break
		}
		if res.block != nil && curHash != "" && !strings.EqualFold(res.block.ParentHash(), curHash) {
			reorgAt = num
			batchErr = fmt.Errorf("parent hash mismatch at block %d", num)
			break
		}
		if res.err != nil {
			batchErr = res.err
			if res.reorg {
				reorgAt = num
			} else if res.receiptErr {
				cause := res.err.Error()
				curRetry = bumpReceiptRetry(curRetry, res.block, time.Now().Unix(), cause)
				retryAfter = receiptRetryDelay(curRetry.Attempts)
			}
			break
		}
		for _, f := range res.flows {
			if _, ok := batchSeen[f.Key]; ok {
				continue
			}
			batchSeen[f.Key] = struct{}{}
			newFlows = append(newFlows, f)
		}
		curNum = num
		curHash = res.block.BlockID
		curTimeMS = res.block.TimestampMS()
		recent = append(recent, BlockRef{Num: num, Hash: curHash, TimeMS: curTimeMS})
		if len(recent) > maxRecent {
			recent = recent[len(recent)-maxRecent:]
		}
		if curRetry != nil && curRetry.BlockNum < curNum {
			curRetry = nil
		}
	}

	if reorgAt > 0 {
		// Discard the uncommitted local batch and rewind durable state.
		freshSnap := s.store.Snapshot()
		if rwErr := s.rewindToCommonAncestor(ctx, freshSnap, reorgAt-1); rwErr != nil {
			return false, 0, rwErr
		}
		return false, 0, batchErr
	}

	commitScanAt := time.Now().Unix()
	evalNow := time.Now()
	beforeOutbox := len(snap.Outbox)
	if err := s.store.Update(func(tx *txState) error {
		for _, f := range newFlows {
			tx.addFlow(f)
		}
		tx.st.LastBlockNum = curNum
		tx.st.LastBlockHash = curHash
		tx.st.LastBlockTimeMS = curTimeMS
		tx.st.RecentBlocks = recent
		tx.st.HeadBlockNum = headNum
		tx.st.HeadBlockHash = headHash
		tx.st.HeadTimeMS = headTimeMS
		tx.st.LastScanAt = commitScanAt
		if curRetry != nil && curRetry.BlockNum == curNum+1 {
			tx.st.ReceiptRetry = curRetry
		} else {
			tx.st.ReceiptRetry = nil
		}
		evaluateDueWindows(tx, s.cfg, evalNow)
		return nil
	}); err != nil {
		return false, 0, err
	}

	afterSnap := s.store.Snapshot()
	if len(afterSnap.Outbox) > beforeOutbox && s.notifier != nil {
		s.notifier.Kick()
	}
	return curNum >= headNum, retryAfter, batchErr
}

type blockFetchResult struct {
	block      *Block
	flows      []Flow
	err        error
	receiptErr bool // retryable receipt/coverage failure (records ReceiptRetry)
	reorg      bool // block hash changed during read (requires reorg rewind)
}

const batchFetchWindow = 20 * time.Second

// fetchBatchParallel fetches blocks and receipts for [fromNum, target] with
// bounded concurrency to hide cross-region HTTP round-trip latency. Results
// are stored by index and applied sequentially by the caller in height order.
func (s *Scanner) fetchBatchParallel(ctx context.Context, fromNum, target, headNum int64, headBlock *Block, trackingFromMS int64) []blockFetchResult {
	n := int(target - fromNum + 1)
	results := make([]blockFetchResult, n)

	jobs := make(chan int, n)
	for i := 0; i < n; i++ {
		jobs <- i
	}
	close(jobs)

	workers := s.cfg.Node.Concurrency
	if workers > n {
		workers = n
	}
	if workers < 1 {
		workers = 1
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Soft time window for pulling NEW jobs so a large batch cannot starve
	// state persistence and health heartbeats. In-flight requests are allowed
	// to finish normally with their own client timeout and get committed.
	deadline := time.Now().Add(batchFetchWindow)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if workCtx.Err() != nil || time.Now().After(deadline) {
					return
				}
				i, ok := <-jobs
				if !ok {
					return
				}
				num := fromNum + int64(i)
				results[i] = s.fetchOneBlock(workCtx, num, headNum, headBlock, trackingFromMS)
			}
		}()
	}
	wg.Wait()
	return results
}

func (s *Scanner) fetchOneBlock(ctx context.Context, num, headNum int64, headBlock *Block, trackingFromMS int64) blockFetchResult {
	var b *Block
	var err error
	if num == headNum {
		b = headBlock
	} else {
		b, err = s.src.BlockByNum(ctx, num)
		if err != nil {
			return blockFetchResult{err: fmt.Errorf("fetch block %d: %w", num, err)}
		}
	}
	if b == nil || b.Number() != num || b.BlockID == "" {
		return blockFetchResult{err: fmt.Errorf("unexpected block response at height %d", num)}
	}

	needReceipts := b.TimestampMS() >= trackingFromMS && blockHasContractCalls(b)
	if !needReceipts {
		return blockFetchResult{block: b}
	}

	infos, rerr := s.src.TransactionInfoByBlockNum(ctx, num)
	if rerr != nil {
		return blockFetchResult{
			block: b, receiptErr: true,
			err: &receiptGapError{block: num, cause: rerr.Error()},
		}
	}
	byID := receiptsByTxID(b, infos)
	if covErr := validateReceiptCoverage(b, byID); covErr != nil {
		return blockFetchResult{
			block: b, receiptErr: true,
			err: &receiptGapError{block: num, cause: covErr.Error()},
		}
	}

	// Solidified blocks cannot change on the canonical chain and are bound by
	// parent-hash continuity from the verified solidified head, so only
	// unsolidified blocks need a second block fetch to detect a switch.
	if !s.cfg.IsSolidifiedOnly() {
		b2, cerr := s.src.BlockByNum(ctx, num)
		if cerr != nil {
			return blockFetchResult{
				block: b, receiptErr: true,
				err: &receiptGapError{block: num, cause: "confirm block failed: " + cerr.Error()},
			}
		}
		if !strings.EqualFold(b2.BlockID, b.BlockID) {
			return blockFetchResult{
				block: b, reorg: true,
				err: fmt.Errorf("block %d changed while reading receipts", num),
			}
		}
	}

	flows, ferr := poolFlowsFromBlock(b, byID, s.cfg.Pool.USDTContract, s.cfg.Pool.Address)
	if ferr != nil {
		// Never silently skip pool funds because of a malformed log: hold the
		// cursor, record an incident locally and never send to Slack.
		return blockFetchResult{
			block: b,
			err:   fmt.Errorf("parse USDT pool flows at block %d: %w", num, ferr),
		}
	}
	return blockFetchResult{block: b, flows: flows}
}

func (s *Scanner) fetchTargetHead(ctx context.Context) (*Block, error) {
	if !s.cfg.IsSolidifiedOnly() {
		b, err := s.src.NowBlock(ctx)
		if err != nil {
			return nil, fmt.Errorf("get now block: %w", err)
		}
		return b, nil
	}
	num, hash, err := s.src.SolidityHead(ctx)
	if err != nil {
		return nil, fmt.Errorf("get solidity head: %w", err)
	}
	b, err := s.src.BlockByNum(ctx, num)
	if err != nil {
		return nil, fmt.Errorf("fetch solidified block %d: %w", num, err)
	}
	if b.BlockID == "" || !strings.EqualFold(b.BlockID, hash) {
		return nil, fmt.Errorf("solidified head %d hash mismatch: getnodeinfo=%s block=%s", num, hash, b.BlockID)
	}
	return b, nil
}

func (s *Scanner) initCursor(ctx context.Context, headBlock *Block) error {
	var cursorNum int64
	var cursorHash string
	var cursorTimeMS int64
	var ref time.Time

	if s.cfg.Node.StartBlock > 0 {
		b0, err := s.src.BlockByNum(ctx, s.cfg.Node.StartBlock)
		if err != nil {
			return fmt.Errorf("fetch configured start_block %d: %w", s.cfg.Node.StartBlock, err)
		}
		cursorNum = b0.Number() - 1
		cursorHash = b0.ParentHash()
		ref = time.UnixMilli(b0.TimestampMS())
		if cursorNum > 0 {
			if prevB, perr := s.src.BlockByNum(ctx, cursorNum); perr == nil && strings.EqualFold(prevB.BlockID, cursorHash) {
				cursorTimeMS = prevB.TimestampMS()
			}
		}
	} else {
		cursorNum = headBlock.Number()
		cursorHash = headBlock.BlockID
		cursorTimeMS = headBlock.TimestampMS()
		ref = time.Now()
		if headBlock.TimestampMS() > 0 && time.UnixMilli(headBlock.TimestampMS()).After(ref) {
			ref = time.UnixMilli(headBlock.TimestampMS())
		}
	}

	trackingFromMS, lastHour, lastDay := initialWatermarks(ref, s.loc)
	firstHourStart := nextHourAfter(lastHour, s.loc)
	firstDayStart := nextDayAfter(lastDay, s.loc)

	if err := s.store.Update(func(tx *txState) error {
		tx.st.Started = true
		tx.st.LastBlockNum = cursorNum
		tx.st.LastBlockHash = cursorHash
		tx.st.LastBlockTimeMS = cursorTimeMS
		tx.st.RecentBlocks = []BlockRef{{Num: cursorNum, Hash: cursorHash, TimeMS: cursorTimeMS}}
		tx.st.TrackingFromMS = trackingFromMS
		tx.st.InitialSettledHour = lastHour
		tx.st.InitialSettledDay = lastDay
		tx.st.LastSettledHour = lastHour
		tx.st.LastSettledDay = lastDay
		tx.st.HeadBlockNum = headBlock.Number()
		tx.st.HeadBlockHash = headBlock.BlockID
		tx.st.HeadTimeMS = headBlock.TimestampMS()
		tx.st.LastScanAt = time.Now().Unix()
		return nil
	}); err != nil {
		return err
	}
	s.log.Printf("initialized cursor at block %d; tracking USDT flows from %s, first 1h check at %s, first 24h window starts %s (%s)",
		cursorNum,
		time.UnixMilli(trackingFromMS).In(s.loc).Format("2006-01-02 15:04:05"),
		firstHourStart.Add(time.Hour).In(s.loc).Format("2006-01-02 15:04:05"),
		firstDayStart.In(s.loc).Format("2006-01-02 15:04:05"),
		s.cfg.Monitor.Timezone)
	return nil
}

func bumpReceiptRetry(prev *ReceiptRetry, b *Block, nowSec int64, cause string) *ReceiptRetry {
	rr := ReceiptRetry{
		BlockNum:  b.Number(),
		BlockHash: b.BlockID,
		Attempts:  1,
		FirstSeen: nowSec,
	}
	if prev != nil && prev.BlockNum == b.Number() {
		rr.Attempts = prev.Attempts + 1
		rr.FirstSeen = prev.FirstSeen
	}
	rr.NextAttempt = nowSec + int64(receiptRetryDelay(rr.Attempts).Seconds())
	rr.LastError = truncate(cause, 200)
	return &rr
}

func receiptRetryDelay(attempts int) time.Duration {
	d := backoffFor(attempts)
	if d > time.Minute {
		d = time.Minute
	}
	return d
}

// rewindToCommonAncestor finds the highest recent local block hash still
// present on the canonical chain and discards flows above it.
func (s *Scanner) rewindToCommonAncestor(ctx context.Context, snap State, fromNum int64) error {
	maxBack := maxRewindBlocks
	lowest := snap.LastBlockNum - int64(maxBack)
	if lowest < 1 {
		lowest = 1
	}
	for h := fromNum; h >= lowest; h-- {
		var localHash string
		if h == snap.LastBlockNum {
			localHash = snap.LastBlockHash
		} else {
			for i := len(snap.RecentBlocks) - 1; i >= 0; i-- {
				if snap.RecentBlocks[i].Num == h {
					localHash = snap.RecentBlocks[i].Hash
					break
				}
			}
		}
		if localHash == "" {
			continue
		}
		ab, err := s.src.BlockByNum(ctx, h)
		if err != nil {
			return fmt.Errorf("find common ancestor at %d: %w", h, err)
		}
		if !strings.EqualFold(ab.BlockID, localHash) {
			continue
		}
		ancestorNum := ab.Number()
		ancestorHash := ab.BlockID
		ancestorTimeMS := ab.TimestampMS()
		loc := s.loc
		if err := s.store.Update(func(tx *txState) error {
			tx.rewindForReorg(ancestorNum, ancestorHash, ancestorTimeMS, loc)
			return nil
		}); err != nil {
			return err
		}
		s.log.Printf("rewound to common ancestor block %d after fork/reorg; affected windows will be recalculated", ancestorNum)
		return nil
	}
	return fmt.Errorf("could not find common ancestor in last %d blocks; manual intervention required", maxBack)
}

func sleepContext(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
