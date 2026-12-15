package main

import (
	"fmt"
	"time"
)

const (
	staleHeadSeconds = 15
	staleScanSeconds = 30
)

func (s *Store) observeHead(b *Block) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.st.HeadBlockNum = b.Number()
	s.st.HeadTimeMS = b.TimestampMS()
}

func blockAges(st State, now int64) (head, scan int64) {
	if st.HeadTimeMS > 0 {
		head = now - st.HeadTimeMS/1000
	}
	if n := len(st.RecentBlocks); n > 0 {
		last := st.RecentBlocks[n-1]
		if last.Num == st.LastBlockNum && last.TimeMS > 0 {
			scan = now - last.TimeMS/1000
		}
	}
	return
}

// Run only after a scan step. Never declare recovery on a TCP reconnect
// until both the node and the scanned chain are fresh.
func (s *Scanner) monitor(now time.Time, scanErr error) {
	if scanErr == nil {
		s.lastSuccess = now
	}
	s.store.mu.Lock()
	st := s.store.st
	headAge, scanAge := blockAges(st, now.Unix())
	s.store.mu.Unlock()
	var reason string
	switch {
	case scanErr != nil:
		if now.Sub(s.lastSuccess) < staleHeadSeconds*time.Second {
			return
		}
		reason = "连续扫描失败，请检查 FullNode 连接和本地状态"
	case headAge > staleHeadSeconds:
		reason = fmt.Sprintf("节点最新区块已过期 %d 秒", headAge)
	case scanAge > staleScanSeconds:
		reason = fmt.Sprintf("已扫描区块距当前 %d 秒", scanAge)
	case st.HeadBlockNum != st.LastBlockNum:
		return
	}
	if (reason != "") == (st.IncidentSince != 0) {
		return
	}
	text := fmt.Sprintf("PQ 监控异常，%s。节点高度 %d，扫描高度 %d。", reason, st.HeadBlockNum, st.LastBlockNum)
	if reason == "" {
		text = fmt.Sprintf("PQ 区块扫描已恢复，持续异常 %d 秒，已追至区块 %d。", now.Unix()-st.IncidentSince, st.LastBlockNum)
	}
	if err := s.store.queueIncident(now.Unix(), reason != "", text, s.cfg.PhoneAlertURL != ""); err != nil {
		s.log.Printf("persist monitoring notice: %v", err)
		return
	}
	s.log.Print(text)
	s.pipe.notifier.Kick()
}

// Keep incident status and its notice in the same atomic file. All notices
// share an ordering key so a recovery cannot overtake a delayed outage.
func (s *Store) queueIncident(now int64, open bool, text string, phone bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := Pending{ID: newID(), Key: "monitor:" + newID(), EventKey: "monitor", Kind: "monitor", Text: text, CreatedAt: now, NextAttempt: now}
	if phone {
		p.PhoneText = text
	}
	if s.full(p.PhoneText) {
		return ErrOutboxFull
	}
	before, since := len(s.st.Outbox), s.st.IncidentSince
	if open {
		s.st.IncidentSince = now
	} else {
		s.st.IncidentSince = 0
	}
	s.appendDelivery(p)
	if err := s.saveAlertsLocked(); err != nil {
		s.st.Outbox = s.st.Outbox[:before]
		s.st.IncidentSince = since
		return err
	}
	return nil
}
