package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"time"
)

// BlockSource is the part of the FullNode HTTP API the scanner needs.
type BlockSource interface {
	NowBlock(ctx context.Context) (*Block, error)
	BlockByNum(ctx context.Context, num int64) (*Block, error)
}

type recheckState struct {
	from   int64 // common ancestor; blocks above it are re-examined
	until  int64 // highest block that may need a correction
	seen   map[string]struct{}
	seenTx map[string]struct{}
}

// Scanner follows the chain block by block. It is the authoritative source of
// alerts: the realtime subscriber only makes delivery faster.
type Scanner struct {
	cfg      *Config
	src      BlockSource
	receipts ReceiptSource
	wl       *Watchlist
	store    *Store
	pipe     *Pipeline
	log      *log.Logger

	cursor          int64
	lastHash        string
	recent          []BlockRef
	recheck         *recheckState
	reconciled      map[int64]string
	initialized     bool
	lastStatus      time.Time
	lastSuccess     time.Time
	seedAfter       map[string]time.Time
	lastPersist     time.Time
	persistInterval time.Duration
}

func NewScanner(cfg *Config, src BlockSource, receipts ReceiptSource, wl *Watchlist, store *Store, pipe *Pipeline, logger *log.Logger) *Scanner {
	return &Scanner{
		cfg:             cfg,
		src:             src,
		receipts:        receipts,
		wl:              wl,
		store:           store,
		pipe:            pipe,
		log:             logger,
		reconciled:      map[int64]string{},
		seedAfter:       map[string]time.Time{},
		persistInterval: 5 * time.Second,
	}
}

func (s *Scanner) Run(ctx context.Context) {
	s.lastSuccess = time.Now()
	for ctx.Err() == nil {
		caughtUp, err := s.Step(ctx)
		if ctx.Err() != nil {
			return
		}
		s.monitor(time.Now(), err)
		if err != nil {
			s.log.Printf("scan error: %v", err)
			sleepContext(ctx, 2*time.Second)
			continue
		}
		if changed, err := s.wl.Reload(); err != nil {
			s.log.Printf("watchlist reload failed, keeping the previous version: %v", err)
		} else if changed {
			if err := s.store.SetWatchlist(s.wl.Version(), s.wl.Len()); err != nil {
				s.log.Printf("persist watchlist version: %v", err)
			}
			s.log.Printf("watchlist reloaded: %d addresses version=%s", s.wl.Len(), s.wl.Version())
		}
		if caughtUp {
			sleepContext(ctx, s.cfg.PollInterval())
		}
	}
}

// Step processes at most one block. It reports true when the local cursor has
// caught up with the node head.
func (s *Scanner) Step(ctx context.Context) (bool, error) {
	if !s.initialized {
		if err := s.init(ctx); err != nil {
			return false, err
		}
	}

	head, err := s.src.NowBlock(ctx)
	if err != nil {
		return false, err
	}

	s.store.observeHead(head)
	if s.cursor > head.Number() {
		// A recovering node can serve an old tip. Wait for evidence of a
		// different hash at or above our cursor before rewinding.
		return false, fmt.Errorf("node head %d behind local cursor %d", head.Number(), s.cursor)
	}
	if s.cursor == head.Number() {
		// The local tip can be replaced by a fork at the same height. Comparing
		// the hash, not only the height, is what catches that.
		if s.lastHash != "" && head.BlockID != s.lastHash {
			return false, s.handleReorg(ctx, head.Number())
		}
		// A realtime alert can be written after this height was scanned. Keep
		// checking recent alerts against the canonical chain, not only once.
		if err := s.reconcileRecent(ctx); err != nil {
			return false, err
		}
		if s.recheck != nil && s.cursor >= s.recheck.until {
			s.finishRecheck()
		}
		if err := s.heartbeat(head.Number()); err != nil {
			return false, err
		}
		s.logStatus(head.Number())
		s.seedPermission(ctx, head)
		return true, nil
	}

	num := s.cursor + 1
	block, err := s.src.BlockByNum(ctx, num)
	if err != nil {
		return false, fmt.Errorf("fetch block %d: %w", num, err)
	}

	if s.lastHash != "" && block.ParentHash() != s.lastHash {
		return false, s.handleReorg(ctx, head.Number())
	}

	if err := s.processBlock(ctx, block); err != nil {
		return false, err
	}

	s.cursor = block.Number()
	s.lastHash = block.BlockID
	s.recent = append(s.recent, BlockRef{Num: s.cursor, Hash: s.lastHash, TimeMS: block.TimestampMS()})
	if len(s.recent) > maxRecent {
		s.recent = s.recent[len(s.recent)-maxRecent:]
	}
	s.reconciled[s.cursor] = s.lastHash
	s.pruneReconciled()
	if err := s.store.SetCursor(s.cursor, s.lastHash, s.recent, head.Number()); err != nil {
		return false, err
	}
	s.lastPersist = time.Now()
	if s.recheck != nil && s.cursor >= s.recheck.until {
		s.finishRecheck()
	}
	s.logStatus(head.Number())
	return false, nil
}

func (s *Scanner) init(ctx context.Context) error {
	if num, hash, recent := s.store.Cursor(); num > 0 {
		s.cursor = num
		s.lastHash = hash
		s.recent = recent
		s.initialized = true
		if err := s.store.SetCursor(num, hash, recent, 0); err != nil {
			return err
		}
		s.lastPersist = time.Now()
		s.log.Printf("resuming from block %d (%s)", num, hash)
		return nil
	}

	if s.cfg.StartBlock > 0 {
		s.cursor = s.cfg.StartBlock - 1
		s.lastHash = ""
		s.recent = nil
		s.log.Printf("starting at configured block %d", s.cfg.StartBlock)
		s.initialized = true
		if err := s.store.SetCursor(s.cursor, s.lastHash, s.recent, 0); err != nil {
			return err
		}
		s.lastPersist = time.Now()
		return nil
	}

	head, err := s.src.NowBlock(ctx)
	if err != nil {
		return err
	}
	// Start one block behind the head so a transaction that was just packed is
	// not skipped, and use the head's parent hash as the continuity anchor.
	if head.Number() > 1 {
		s.cursor = head.Number() - 1
		s.lastHash = head.ParentHash()
		s.recent = []BlockRef{{Num: s.cursor, Hash: s.lastHash}}
	} else {
		s.cursor = 0
		s.lastHash = ""
	}
	s.initialized = true
	s.log.Printf("starting at chain head %d", head.Number())
	if err := s.store.SetCursor(s.cursor, s.lastHash, s.recent, head.Number()); err != nil {
		return err
	}
	s.lastPersist = time.Now()
	return nil
}

type activityRef struct{ txID, owner string }

func (s *Scanner) processBlock(ctx context.Context, b *Block) error {
	// Reconcile realtime alerts for this height before adding new ones. A
	// realtime alert can name a block that the scanner never saw because the
	// node switched forks while the scanner was behind.
	if err := s.reconcileBlockAlerts(b); err != nil {
		return err
	}

	// Block-body activity is persisted before receipts are touched. A missing
	// receipt must never delay or drop a TRX or permission alert.
	activities := append(blockActivities(b, s.wl), requestedUSDT(b, s.wl, s.cfg.USDTContract, true)...)
	var reported map[activityRef]bool
	for _, e := range s.wl.Entries() {
		if e.Dormant {
			reported = make(map[activityRef]bool)
			break
		}
	}
	changes := map[string]*permissionSet{}
	for _, a := range activities {
		if a.Kind == KindPermissionUpdate {
			s.describePermission(&a, changes)
		}
		if err := s.report(a, reported); err != nil {
			return err
		}
	}

	if err := s.scanReceipts(ctx, b, reported); err != nil {
		return err
	}
	// Prefer the specific notice for the same owner and transaction. A
	// third-party debit never counts as activity by the debited address.
	if reported != nil {
		for _, tx := range b.Transactions {
			if len(tx.RawData.Contract) == 0 {
				continue
			}
			owner, ok := transactionOwner(tx)
			if !ok || reported[activityRef{tx.TxID, owner}] {
				continue
			}
			entry, ok := s.wl.Lookup(owner)
			if !ok || !entry.Dormant {
				continue
			}
			if entry.Policy != nil {
				for ci, c := range tx.RawData.Contract {
					a, valid := policyOwnerActivity(tx, c, ci, b, entry, s.cfg.USDTContract)
					if valid {
						s.markRecheckSeen(a)
						if err := s.pipe.Handle(a); err != nil {
							return err
						}
					}
				}
				continue
			}
			a := Activity{
				Key: activityKey(tx.TxID, 0, b.BlockID), TxID: tx.TxID, BlockNum: b.Number(),
				BlockHash: b.BlockID, BlockTimeMS: b.TimestampMS(), Owner: owner, Kind: KindActive,
				ContractType: ContractTypeName(tx.RawData.Contract[0]), Result: tx.Result(), Source: "scan",
			}
			s.markRecheckSeen(a)
			if err := s.pipe.Handle(a); err != nil {
				return err
			}
		}
	}
	if len(changes) > 0 {
		s.store.stagePermissions(b, changes)
	}
	s.reconciled[b.Number()] = b.BlockID
	return nil
}

func (s *Scanner) report(a Activity, reported map[activityRef]bool) error {
	s.markRecheckSeen(a)
	if reported != nil {
		// A classified event consumes the fallback even when its policy
		// suppresses it. Legacy dormant lists still report small transfers.
		if entry, ok := s.wl.Lookup(a.Owner); ok && (entry.Policy != nil || shouldNotify(a, entry)) {
			reported[activityRef{a.TxID, a.Owner}] = true
		}
	}
	return s.pipe.Handle(a)
}

func (s *Scanner) markRecheckSeen(a Activity) {
	if s.recheck == nil {
		return
	}
	s.recheck.seen[a.Key] = struct{}{}
	s.recheck.seenTx[a.TxID] = struct{}{}
}

// scanReceipts reads every receipt in the block in one request and decodes USDT
// transfers by the log's actual sender, so a third-party authorized debit is
// reported too. A node or storage failure only queues the block for retry; the
// cursor still advances and later blocks keep flowing.
func (s *Scanner) scanReceipts(ctx context.Context, b *Block, reported map[activityRef]bool) error {
	if !blockHasContractCalls(b) {
		return nil
	}
	infos, err := s.receipts.TransactionInfoByBlockNum(ctx, b.Number())
	if err != nil {
		s.log.Printf("block %d receipts unavailable, queued for retry: %v", b.Number(), err)
		return s.queueReceipts(b, err.Error())
	}

	byID := receiptsByTxID(b, infos)
	missing := false
	for _, tx := range b.Transactions {
		if _, ok := byID[tx.TxID]; !ok {
			missing = true
			break
		}
	}
	if missing {
		s.log.Printf("block %d receipts incomplete (%d of %d), queued for retry",
			b.Number(), len(infos), len(b.Transactions))
		if err := s.queueReceipts(b, "回执不完整"); err != nil {
			return err
		}
	}

	activities := receiptActivities(b, byID, s.wl, s.cfg.USDTContract)
	if len(activities) == 0 {
		return nil
	}
	// The node may have switched to a different block at this height while the
	// receipts were being read. Re-read the block before attributing any log to
	// it; a mismatch is left to the reorg rescan.
	confirmed, err := s.confirmReceiptBlock(ctx, b)
	if err != nil {
		s.log.Printf("block %d cannot be re-read after receipts, queued for retry: %v", b.Number(), err)
		return s.queueReceipts(b, "回执读取后无法复核区块")
	}
	if !confirmed {
		s.log.Printf("block %d changed while its receipts were read; discarding receipt alerts and letting the rescan handle it", b.Number())
		return nil
	}
	for _, a := range activities {
		if err := s.report(a, reported); err != nil {
			return err
		}
	}
	return nil
}

// confirmReceiptBlock re-reads a height after its receipts were fetched. It
// closes the race where a fork switch makes the receipts belong to a different
// block with the same number.
func (s *Scanner) confirmReceiptBlock(ctx context.Context, b *Block) (bool, error) {
	current, err := s.src.BlockByNum(ctx, b.Number())
	if err != nil {
		return false, fmt.Errorf("re-read block %d after receipts: %w", b.Number(), err)
	}
	return current.BlockID == b.BlockID, nil
}

func (s *Scanner) queueReceipts(b *Block, reason string) error {
	if err := s.store.EnqueueReceiptTask(b.Number(), b.BlockID); err != nil {
		return err
	}
	s.log.Printf("queued receipt task for block %d: %s", b.Number(), reason)
	return nil
}

func (s *Scanner) reconcileBlockAlerts(b *Block) error {
	records := s.store.NotifiedInRange(b.Number(), b.Number())
	if len(records) == 0 {
		return nil
	}
	present := make(map[string]struct{}, len(b.Transactions))
	for _, tx := range b.Transactions {
		present[tx.TxID] = struct{}{}
	}
	for _, rec := range records {
		if rec.Corrected || rec.BlockHash == b.BlockID {
			continue
		}
		// Coverage-gap notices describe a range, not a transaction, and need no
		// rollback correction.
		if rec.Kind == KindReceiptGap {
			continue
		}
		// The transaction may have been re-packed into the canonical block at
		// this height; that is not a rollback.
		if _, ok := present[rec.TxID]; ok {
			continue
		}
		queued, err := s.store.EnqueueCorrection(rec.Key, formatCorrection(rec), correctionPhone(s.cfg, rec))
		if err != nil {
			return fmt.Errorf("persist correction for tx %s: %w", rec.TxID, err)
		}
		if queued {
			s.log.Printf("queued correction for tx %s (original block %d, hash %s)",
				rec.TxID, rec.BlockNum, shortHash(rec.BlockHash))
			s.pipe.notifier.Kick()
		}
	}
	return nil
}

// reconcileRecent rechecks alerts at recent heights that were written after the
// scanner processed the block (the usual realtime race) or that were not yet
// verified against the canonical chain.
func (s *Scanner) reconcileRecent(ctx context.Context) error {
	from := s.cursor - maxRecent + 1
	if from < 0 {
		from = 0
	}
	records := s.store.NotifiedInRange(from, s.cursor)
	need := map[int64]struct{}{}
	for _, rec := range records {
		if rec.Corrected {
			continue
		}
		if hash, ok := s.reconciled[rec.BlockNum]; ok && hash == rec.BlockHash {
			continue
		}
		need[rec.BlockNum] = struct{}{}
	}
	if len(need) == 0 {
		return nil
	}
	nums := make([]int64, 0, len(need))
	for num := range need {
		nums = append(nums, num)
	}
	sort.Slice(nums, func(i, j int) bool { return nums[i] > nums[j] })
	if len(nums) > 6 {
		nums = nums[:6]
	}
	for _, num := range nums {
		// The polled header contains no transactions.
		b, err := s.src.BlockByNum(ctx, num)
		if err != nil {
			return err
		}
		if err := s.reconcileBlockAlerts(b); err != nil {
			return err
		}
		s.reconciled[num] = b.BlockID
	}
	return nil
}

func (s *Scanner) pruneReconciled() {
	min := s.cursor - maxRecent
	for num := range s.reconciled {
		if num < min {
			delete(s.reconciled, num)
		}
	}
}

func (s *Scanner) handleReorg(ctx context.Context, head int64) error {
	oldTip := s.cursor
	until := oldTip
	// Realtime alerts can be above the scan cursor. They must be included in
	// the correction pass even though the scanner never processed those blocks.
	if max := s.store.MaxNotifiedBlock(); max > until {
		until = max
	}
	s.log.Printf("reorg: block %d does not extend local tip %d (%s); looking for a common ancestor",
		oldTip+1, oldTip, s.lastHash)

	ancestorNum := int64(-1)
	ancestorHash := ""
	for i := len(s.recent) - 1; i >= 0; i-- {
		ref := s.recent[i]
		block, err := s.src.BlockByNum(ctx, ref.Num)
		if err != nil || block == nil {
			return fmt.Errorf("cannot verify ancestor at block %d: %v", ref.Num, err)
		}
		if block.BlockID == ref.Hash {
			ancestorNum, ancestorHash = ref.Num, ref.Hash
			break
		}
	}
	if ancestorNum < 0 {
		base := oldTip
		if len(s.recent) > 0 {
			base = s.recent[0].Num
		}
		if base > 1 {
			block, err := s.src.BlockByNum(ctx, base-1)
			if err == nil && block != nil {
				ancestorNum, ancestorHash = block.Number(), block.BlockID
			}
		}
		if ancestorNum < 0 {
			return fmt.Errorf("cannot find a common ancestor below block %d", oldTip)
		}
		s.log.Printf("reorg: deeper than the %d-block window, resuming at %d", len(s.recent), ancestorNum)
	}

	s.cursor = ancestorNum
	s.lastHash = ancestorHash
	trimmed := s.recent[:0]
	for _, ref := range s.recent {
		if ref.Num <= ancestorNum {
			trimmed = append(trimmed, ref)
		}
	}
	s.recent = trimmed
	s.reconciled = map[int64]string{}
	s.recheck = &recheckState{
		from:   ancestorNum,
		until:  until,
		seen:   map[string]struct{}{},
		seenTx: map[string]struct{}{},
	}

	if err := s.store.SetCursor(s.cursor, s.lastHash, s.recent, head); err != nil {
		return err
	}
	s.lastPersist = time.Now()
	s.log.Printf("reorg: common ancestor %d (%s); rescanning %d..%d",
		ancestorNum, ancestorHash, ancestorNum+1, until)
	return nil
}

// finishRecheck sends one correction per previously reported transaction that
// did not reappear while rescanning the replacement fork. It keeps the recheck
// state when a correction cannot be persisted, so the next caught-up step
// retries instead of losing the correction.
func (s *Scanner) finishRecheck() {
	rc := s.recheck
	if rc == nil {
		return
	}
	failed := false
	for _, rec := range s.store.NotifiedInRange(rc.from+1, rc.until) {
		if rec.Corrected {
			continue
		}
		if rec.Kind == KindReceiptGap {
			continue
		}
		if _, seen := rc.seen[rec.Key]; seen {
			continue
		}
		// The transaction may have been re-included by the replacement fork in a
		// different block; that is re-packaging, not a rollback, and the scanner
		// will alert on the new block separately. USDT is matched by its exact
		// log key instead: the same transaction can execute differently after a
		// reorg, and suppressing the correction by txid could hide that.
		if rec.Kind != KindUSDTTransfer && rec.Kind != KindApproval {
			if _, seen := rc.seenTx[rec.TxID]; seen {
				continue
			}
		}
		queued, err := s.store.EnqueueCorrection(rec.Key, formatCorrection(rec), correctionPhone(s.cfg, rec))
		if err != nil {
			s.log.Printf("correction for tx %s not persisted, will retry: %v", rec.TxID, err)
			failed = true
			continue
		}
		if queued {
			s.log.Printf("queued correction for tx %s (original block %d)", rec.TxID, rec.BlockNum)
			s.pipe.notifier.Kick()
		}
	}
	if !failed {
		s.recheck = nil
	}
}

// heartbeat persists the current cursor and scan time while the scanner is
// idle. It distinguishes "waiting for the next block" from "stuck".
func (s *Scanner) heartbeat(head int64) error {
	if s.persistInterval > 0 && time.Since(s.lastPersist) < s.persistInterval {
		return nil
	}
	if err := s.store.SetCursor(s.cursor, s.lastHash, s.recent, head); err != nil {
		return err
	}
	s.lastPersist = time.Now()
	return nil
}

func (s *Scanner) logStatus(head int64) {
	if time.Since(s.lastStatus) < time.Minute {
		return
	}
	s.lastStatus = time.Now()
	pending, _ := s.store.Stats()
	receipts, _ := s.store.ReceiptStats()
	s.log.Printf("status: head=%d cursor=%d lag=%d watchlist=%d version=%s outbox=%d receipt_backlog=%d",
		head, s.cursor, head-s.cursor, s.wl.Len(), s.wl.Version(), pending, receipts)
}

func sleepContext(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// transactionOwner returns the owner address of the first contract that has
// one. It is the transaction initiator, which may differ from the account whose
// funds moved.
func transactionOwner(tx Transaction) (string, bool) {
	for _, c := range tx.RawData.Contract {
		var value ownerOnlyValue
		if err := json.Unmarshal(c.Parameter.Value, &value); err != nil {
			continue
		}
		if value.OwnerAddress == "" {
			continue
		}
		owner, err := HexAddressToBase58(value.OwnerAddress)
		if err != nil {
			continue
		}
		return owner, true
	}
	return "", false
}

const usdtTransferTopic = "ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

func trimHexPrefix(s string) string {
	return strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X")
}

func parseHexAmount(raw string) (int64, error) {
	s := trimHexPrefix(strings.TrimSpace(raw))
	if s == "" {
		return 0, fmt.Errorf("empty amount")
	}
	value, err := strconv.ParseUint(s, 16, 64)
	if err != nil {
		return 0, err
	}
	if value > uint64(1<<63-1) {
		return 0, fmt.Errorf("amount overflows int64")
	}
	return int64(value), nil
}
