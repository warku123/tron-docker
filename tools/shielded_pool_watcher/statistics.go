package main

import (
	"fmt"
	"strings"
	"time"
)

const (
	PeriodHourly = "1h"
	PeriodDaily  = "24h"

	LevelNone     = "none"
	LevelWarning  = "warning"
	LevelCritical = "critical"
)

type WindowSummary struct {
	Period        string
	Start         time.Time
	End           time.Time
	DepositRaw    int64
	WithdrawRaw   int64
	NetOutflowRaw int64
	DepositTx     int
	WithdrawTx    int
	Level         string
}

// hourFloor returns the exact start instant of the local hour containing t,
// computed via offset rather than time.Date so repeated hours during DST
// fall-back stay distinct.
func hourFloor(t time.Time, loc *time.Location) time.Time {
	lt := t.In(loc)
	_, off := lt.Zone()
	return lt.Add(-time.Duration(off) * time.Second).Truncate(time.Hour).Add(time.Duration(off) * time.Second)
}

func dayFloor(t time.Time, loc *time.Location) time.Time {
	l := t.In(loc)
	return time.Date(l.Year(), l.Month(), l.Day(), 0, 0, 0, 0, loc)
}

// nextHourAfter steps in absolute physical time (prev + 1h) so watermarks are
// strictly monotone and never repeat or skip a repeated DST hour.
func nextHourAfter(prevSec int64, loc *time.Location) time.Time {
	return time.Unix(prevSec, 0).Add(time.Hour)
}

func nextDayAfter(prevSec int64, loc *time.Location) time.Time {
	prev := time.Unix(prevSec, 0).In(loc)
	next := time.Date(prev.Year(), prev.Month(), prev.Day()+1, 0, 0, 0, 0, loc)
	if next.Unix() <= prevSec {
		next = time.Unix(prevSec, 0).Add(24 * time.Hour)
	}
	return next
}

// initialWatermarks returns the watermarks for a fresh start at refTime so
// that the partial hour and partial calendar day containing refTime are never
// alerted on. Tracking begins at the next whole-hour boundary.
func initialWatermarks(refTime time.Time, loc *time.Location) (trackingFromMS, lastHourSec, lastDaySec int64) {
	curHour := hourFloor(refTime, loc)
	firstHour := curHour.Add(time.Hour)
	currentDay := dayFloor(refTime, loc)
	return firstHour.UnixMilli(), curHour.Unix(), currentDay.Unix()
}

// SummarizeFlows sums flows in [start, end). Net outflow is withdrawals
// minus deposits, so money deposited and withdrawn again cancels out.
func SummarizeFlows(period string, start, end time.Time, flows []Flow, warning, critical int64) WindowSummary {
	startMS, endMS := start.UnixMilli(), end.UnixMilli()
	s := WindowSummary{
		Period: period,
		Start:  start,
		End:    end,
		Level:  LevelNone,
	}
	depositTxs := make(map[string]struct{})
	withdrawTxs := make(map[string]struct{})
	for _, f := range flows {
		if f.BlockTimeMS < startMS || f.BlockTimeMS >= endMS || f.Amount <= 0 {
			continue
		}
		switch f.Direction {
		case "IN":
			s.DepositRaw += f.Amount
			depositTxs[f.TxID] = struct{}{}
		case "OUT":
			s.WithdrawRaw += f.Amount
			withdrawTxs[f.TxID] = struct{}{}
		}
	}
	s.DepositTx = len(depositTxs)
	s.WithdrawTx = len(withdrawTxs)
	s.NetOutflowRaw = s.WithdrawRaw - s.DepositRaw
	s.Level = LevelFor(s.NetOutflowRaw, warning, critical)
	return s
}

func LevelFor(netOutflowRaw, warning, critical int64) string {
	if netOutflowRaw > critical {
		return LevelCritical
	}
	if netOutflowRaw > warning {
		return LevelWarning
	}
	return LevelNone
}

func maxLevel(a, b string) string {
	rank := func(l string) int {
		switch l {
		case LevelCritical:
			return 2
		case LevelWarning:
			return 1
		default:
			return 0
		}
	}
	if rank(b) > rank(a) {
		return b
	}
	return a
}

// FormatUSDT renders micro-USDT with thousands separators and up to six
// decimal places, trimming trailing fractional zeros.
func FormatUSDT(raw int64) string {
	neg := raw < 0
	var u uint64
	if neg {
		u = uint64(-(raw + 1)) + 1
	} else {
		u = uint64(raw)
	}
	whole := u / 1_000_000
	frac := u % 1_000_000

	digits := fmt.Sprintf("%d", whole)
	var grouped strings.Builder
	for i, r := range digits {
		if i > 0 && (len(digits)-i)%3 == 0 {
			grouped.WriteByte(',')
		}
		grouped.WriteRune(r)
	}
	out := grouped.String()
	if frac != 0 {
		fracStr := strings.TrimRight(fmt.Sprintf("%06d", frac), "0")
		out += "." + fracStr
	}
	if neg {
		return "-" + out
	}
	return out
}
