package main

import (
	"context"
	"fmt"
	"log"
	"time"
)

// BlockSource is the part of the FullNode HTTP API the scanner needs.
type BlockSource interface {
	NowBlock(ctx context.Context) (*Block, error)
	BlockByNum(ctx context.Context, num int64) (*Block, error)
}

type recheckState struct {
	from   int64 // common ancestor; blocks above it are re-examined
	until  int64 // old local tip
	seen   map[string]struct{}
	seenTx map[string]struct{}
}

// Scanner follows the chain block by block. It is the authoritative source of
// alerts: the realtime subscriber only makes delivery faster.
type Scanner struct {
	cfg   *Config
	src   BlockSource
	wl    *Watchlist
	store *Store
	pipe  *Pipeline
	log   *log.Logger

	cursor      int64
	lastHash    string
	recent      []BlockRef
	recheck     *recheckState
	initialized bool
	lastStatus  time.Time
}

func NewScanner(cfg *Config, src BlockSource, wl *Watchlist, store *Store, pipe *Pipeline, logger *log.Logger) *Scanner {
	return &Scanner{cfg: cfg, src: src, wl: wl, store: store, pipe: pipe, log: logger}
}

func (s *Scanner) Run(ctx context.Context) {
	for ctx.Err() == nil {
		caughtUp, err := s.Step(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			s.log.Printf("scan error: %v", err)
			sleepContext(ctx, 2*time.Second)
			continue
		}
		if changed, err := s.wl.Reload(); err != nil {
			s.log.Printf("watchlist reload failed, keeping the previous version: %v", err)
		} else if changed {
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

	if s.cursor >= head.Number() {
		if s.recheck != nil {
			s.finishRecheck()
		}
		s.logStatus(head.Number())
		return true, nil
	}

	num := s.cursor + 1
	block, err := s.src.BlockByNum(ctx, num)
	if err != nil {
		return false, fmt.Errorf("fetch block %d: %w", num, err)
	}

	if s.lastHash != "" && block.ParentHash() != s.lastHash {
		if err := s.handleReorg(ctx); err != nil {
			return false, err
		}
		return false, nil
	}

	s.processBlock(block)

	s.cursor = block.Number()
	s.lastHash = block.BlockID
	s.recent = append(s.recent, BlockRef{Num: s.cursor, Hash: s.lastHash})
	if len(s.recent) > maxRecent {
		s.recent = s.recent[len(s.recent)-maxRecent:]
	}
	if s.recheck != nil && s.cursor >= s.recheck.until {
		s.finishRecheck()
	}
	if err := s.store.SetCursor(s.cursor, s.lastHash, s.recent); err != nil {
		return false, err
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
		s.log.Printf("resuming from block %d (%s)", num, hash)
		return nil
	}

	if s.cfg.StartBlock > 0 {
		s.cursor = s.cfg.StartBlock - 1
		s.lastHash = ""
		s.recent = nil
		s.log.Printf("starting at configured block %d", s.cfg.StartBlock)
	} else {
		head, err := s.src.NowBlock(ctx)
		if err != nil {
			return err
		}
		// Start one block behind the head so a transaction that was just packed
		// is not skipped, and use the head's parent hash as the continuity anchor.
		if head.Number() > 1 {
			s.cursor = head.Number() - 1
			s.lastHash = head.ParentHash()
			s.recent = []BlockRef{{Num: s.cursor, Hash: s.lastHash}}
		} else {
			s.cursor = 0
			s.lastHash = ""
		}
		s.log.Printf("starting at chain head %d", head.Number())
	}
	s.initialized = true
	return s.store.SetCursor(s.cursor, s.lastHash, s.recent)
}

func (s *Scanner) processBlock(b *Block) {
	activities := blockActivities(b, s.wl)
	for _, a := range activities {
		if s.recheck != nil {
			s.recheck.seen[a.Key] = struct{}{}
			s.recheck.seenTx[a.TxID] = struct{}{}
		}
		s.pipe.Handle(a)
	}
}

func (s *Scanner) handleReorg(ctx context.Context) error {
	oldTip := s.cursor
	s.log.Printf("reorg: block %d does not extend local tip %d (%s); looking for a common ancestor",
		oldTip+1, oldTip, s.lastHash)

	ancestorNum := int64(-1)
	ancestorHash := ""
	for i := len(s.recent) - 1; i >= 0; i-- {
		ref := s.recent[i]
		block, err := s.src.BlockByNum(ctx, ref.Num)
		if err != nil || block == nil {
			continue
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
	s.recheck = &recheckState{from: ancestorNum, until: oldTip, seen: map[string]struct{}{}, seenTx: map[string]struct{}{}}

	if err := s.store.SetCursor(s.cursor, s.lastHash, s.recent); err != nil {
		return err
	}
	s.log.Printf("reorg: common ancestor %d (%s); rescanning %d..%d",
		ancestorNum, ancestorHash, ancestorNum+1, oldTip)
	return nil
}

// finishRecheck sends one correction per previously reported transaction that
// did not reappear while rescanning the replacement fork.
func (s *Scanner) finishRecheck() {
	rc := s.recheck
	s.recheck = nil
	if rc == nil {
		return
	}
	for _, rec := range s.store.NotifiedInRange(rc.from+1, rc.until) {
		if rec.Corrected {
			continue
		}
		if _, seen := rc.seen[rec.Key]; seen {
			continue
		}
		// The transaction may have been re-included by the replacement fork in a
		// different block; that is re-packaging, not a rollback, and the scanner
		// will alert on the new block separately.
		if _, seen := rc.seenTx[rec.TxID]; seen {
			continue
		}
		if s.store.EnqueueCorrection(rec.Key, formatCorrection(rec), formatCorrectionPhone(rec)) {
			s.log.Printf("queued correction for tx %s (original block %d)", rec.TxID, rec.BlockNum)
			s.pipe.notifier.Kick()
		}
	}
}

func (s *Scanner) logStatus(head int64) {
	if time.Since(s.lastStatus) < time.Minute {
		return
	}
	s.lastStatus = time.Now()
	pending, _ := s.store.Stats()
	s.log.Printf("status: head=%d cursor=%d lag=%d watchlist=%d version=%s outbox=%d",
		head, s.cursor, head-s.cursor, s.wl.Len(), s.wl.Version(), pending)
}

func sleepContext(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
