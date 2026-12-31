package main

import (
	"fmt"
	"log"
	"time"
)

const (
	scanFailureGrace     = 60 * time.Second
	maxOutboxAgeSeconds  = 600
	maxReceiptRetryAge   = 900
	maxSolidifiedHeadAge = 300
)

// monitor records scanner health incidents in local state and logs only.
// Operational notices are never sent to Slack.
func (s *Scanner) monitor(now time.Time, scanErr error) {
	st := s.store.Snapshot()
	// Forward cursor progress means the watcher is alive even if a later block
	// in the same batch hit a timeout.
	progressed := st.LastBlockNum > s.lastProgressBlock
	if scanErr == nil || progressed {
		s.lastSuccess = now
		if progressed {
			s.lastProgressBlock = st.LastBlockNum
		}
		if st.IncidentSince != 0 {
			if err := s.store.Update(func(tx *txState) error {
				tx.st.IncidentSince = 0
				return nil
			}); err != nil {
				s.log.Printf("persist incident recovery: %v", err)
				return
			}
			s.log.Printf("scan recovered: block=%d head=%d", st.LastBlockNum, st.HeadBlockNum)
		}
		return
	}

	reason := scanErr.Error()
	if st.ReceiptRetry != nil {
		age := now.Unix() - st.ReceiptRetry.FirstSeen
		if age < maxReceiptRetryAge {
			// A transient receipt gap is reported via receipt_backlog in
			// health, not as a full scan incident until it persists.
			return
		}
	}
	if st.IncidentSince != 0 {
		return
	}
	if !s.lastSuccess.IsZero() && now.Sub(s.lastSuccess) < scanFailureGrace {
		return
	}
	if err := s.store.Update(func(tx *txState) error {
		if tx.st.IncidentSince == 0 {
			tx.st.IncidentSince = now.Unix()
		}
		tx.st.LastIncident = truncate(reason, 200)
		return nil
	}); err != nil {
		s.log.Printf("persist monitoring incident: %v", err)
		return
	}
	s.log.Printf("monitor incident opened: %s (local block=%d, solidified head=%d)", reason, st.LastBlockNum, st.HeadBlockNum)
}

// buildHealth computes Docker health status from the persisted state file. It
// performs no network calls and never mutates state.
func buildHealth(st State, cfg *Config, now time.Time) (map[string]any, bool) {
	nowSec := now.Unix()
	lastScan := st.LastScanAt
	stateAge := int64(-1)
	if lastScan > 0 {
		stateAge = nowSec - lastScan
	}
	maxScanAge := int64(90)
	if v := int64(6 * cfg.Node.PollIntervalSeconds); v > maxScanAge {
		maxScanAge = v
	}

	lag := int64(0)
	if st.HeadBlockNum > st.LastBlockNum {
		lag = st.HeadBlockNum - st.LastBlockNum
	}
	maxLag := int64(120)
	if v := int64(4 * cfg.Node.BatchSize); v > maxLag {
		maxLag = v
	}

	headAge := int64(-1)
	if st.HeadTimeMS > 0 {
		headAge = nowSec - st.HeadTimeMS/1000
	}
	maxHeadAge := int64(maxSolidifiedHeadAge)
	if !cfg.IsSolidifiedOnly() {
		maxHeadAge = int64(60)
		if v := int64(4 * cfg.Node.PollIntervalSeconds); v > maxHeadAge {
			maxHeadAge = v
		}
	}

	pending := len(st.Outbox)
	oldestOutbox := int64(0)
	for _, p := range st.Outbox {
		if oldestOutbox == 0 || p.CreatedAt < oldestOutbox {
			oldestOutbox = p.CreatedAt
		}
	}
	oldestOutboxAge := int64(0)
	if oldestOutbox > 0 {
		oldestOutboxAge = nowSec - oldestOutbox
	}

	receiptBacklog := 0
	oldestReceiptAge := int64(0)
	if st.ReceiptRetry != nil {
		receiptBacklog = 1
		oldestReceiptAge = nowSec - st.ReceiptRetry.FirstSeen
	}

	loc := cfg.Location()
	formatLocal := func(sec int64) string {
		if sec == 0 {
			return ""
		}
		return time.Unix(sec, 0).In(loc).Format("2006-01-02 15:04:05 -07:00")
	}

	ok := st.Started &&
		st.LastBlockNum > 0 &&
		st.IncidentSince == 0 &&
		stateAge >= -60 && stateAge <= maxScanAge &&
		lag >= 0 && lag <= maxLag &&
		st.HeadTimeMS > 0 && headAge >= -60 && headAge <= maxHeadAge
	if pending > 0 && oldestOutboxAge > maxOutboxAgeSeconds {
		ok = false
	}
	if receiptBacklog > 0 && oldestReceiptAge > maxReceiptRetryAge {
		ok = false
	}

	out := map[string]any{
		"ok":                    ok,
		"pool_address":          cfg.Pool.Address,
		"timezone":              cfg.Monitor.Timezone,
		"solidified_only":       cfg.IsSolidifiedOnly(),
		"last_block":            st.LastBlockNum,
		"last_block_time":       formatLocal(st.LastBlockTimeMS / 1000),
		"head_block":            st.HeadBlockNum,
		"head_block_time":       formatLocal(st.HeadTimeMS / 1000),
		"lag_blocks":            lag,
		"last_scan_age_seconds": stateAge,
		"head_age_seconds":      headAge,
		"tracking_from":         formatLocal(st.TrackingFromMS / 1000),
		"last_settled_hour":     formatLocal(st.LastSettledHour),
		"last_settled_day":      formatLocal(st.LastSettledDay),
		"flows_tracked":         len(st.Flows),
		"outbox":                pending,
		"oldest_outbox_age_s":   oldestOutboxAge,
		"receipt_backlog":       receiptBacklog,
		"oldest_receipt_age_s":  oldestReceiptAge,
		"alerts_1h_total":       st.Alerts1hTotal,
		"alerts_24h_total":      st.Alerts24hTotal,
		"incident_since":        st.IncidentSince,
		"last_incident":         st.LastIncident,
	}
	return out, ok
}

func runHealth(configPath string) int {
	cfg, err := LoadConfig(configPath)
	if err != nil {
		return writeHealthResult(map[string]any{"ok": false, "error": fmt.Sprintf("config: %v", err)}, false)
	}
	st, err := loadStateFile(stateFilePath(cfg))
	if err != nil {
		return writeHealthResult(map[string]any{"ok": false, "error": fmt.Sprintf("state: %v", err)}, false)
	}
	out, ok := buildHealth(st, cfg, time.Now())
	return writeHealthResult(out, ok)
}

func stateFilePath(cfg *Config) string {
	return joinPath(cfg.StateDir, "state.json")
}

func logStartupSummary(logger *log.Logger, cfg *Config) {
	loc := cfg.Location()
	logger.Printf("config: pool=%s (%s) usdt=%s node=%s solidified_only=%t poll=%s timezone=%s hourly_enabled=%t daily_enabled=%t",
		cfg.Pool.Name, cfg.Pool.Address, cfg.Pool.USDTContract, cfg.Node.URL, cfg.IsSolidifiedOnly(),
		cfg.PollInterval(), cfg.Monitor.Timezone, cfg.Monitor.Hourly.IsEnabled(), cfg.Monitor.Daily.IsEnabled())
	logger.Printf("rules: 1h warning > %s critical > %s | 24h warning > %s critical > %s (timezone %s)",
		FormatUSDT(int64(cfg.Monitor.Hourly.WarningUSDT)), FormatUSDT(int64(cfg.Monitor.Hourly.CriticalUSDT)),
		FormatUSDT(int64(cfg.Monitor.Daily.WarningUSDT)), FormatUSDT(int64(cfg.Monitor.Daily.CriticalUSDT)), loc.String())
}
