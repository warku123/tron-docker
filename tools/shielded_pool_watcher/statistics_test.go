package main

import (
	"testing"
	"time"
)

func TestThresholdStrictBoundaries(t *testing.T) {
	w, c := int64(300_000_000000), int64(500_000_000000)
	cases := []struct {
		name string
		raw  int64
		want string
	}{
		{"negative net outflow", -1, LevelNone},
		{"zero", 0, LevelNone},
		{"just below warning", w - 1, LevelNone},
		{"exact warning 300k", w, LevelNone},
		{"warning + 1 micro", w + 1, LevelWarning},
		{"just below critical", c - 1, LevelWarning},
		{"exact critical 500k", c, LevelWarning},
		{"critical + 1 micro", c + 1, LevelCritical},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := LevelFor(tc.raw, w, c); got != tc.want {
				t.Fatalf("LevelFor(%d) = %s, want %s", tc.raw, got, tc.want)
			}
		})
	}
}

func TestWindowLeftClosedRightOpenAndNetting(t *testing.T) {
	loc := shanghaiLoc(t)
	start := time.Date(2026, 12, 31, 17, 0, 0, 0, loc)
	end := start.Add(time.Hour)
	startMS, endMS := start.UnixMilli(), end.UnixMilli()

	flows := []Flow{
		{Key: "1", TxID: "t1", BlockTimeMS: startMS - 1, Direction: "OUT", Amount: 900_000_000000}, // before window
		{Key: "2", TxID: "t2", BlockTimeMS: startMS, Direction: "OUT", Amount: 310_000_000000},     // exact start -> IN
		{Key: "3", TxID: "t3", BlockTimeMS: endMS - 1, Direction: "OUT", Amount: 1_000_000000},     // last ms -> IN
		{Key: "4", TxID: "t4", BlockTimeMS: endMS, Direction: "OUT", Amount: 900_000_000000},       // exact end -> OUT
		{Key: "5", TxID: "t5", BlockTimeMS: startMS + 1000, Direction: "IN", Amount: 10_000_000000},
	}
	s := SummarizeFlows(PeriodHourly, start, end, flows, 300_000_000000, 500_000_000000)
	// Outflow inside = 310 + 1 = 311 万? 310 + 1 = 311 USDT... using USDT units:
	// 310_000_000000 = 310,000 USDT; 1_000_000000 = 1,000 USDT; in = 10,000 USDT.
	// Net = 311,000 - 10,000 = 301,000 USDT > 300,000.
	if s.WithdrawRaw != 311_000_000000 || s.DepositRaw != 10_000_000000 || s.NetOutflowRaw != 301_000_000000 {
		t.Fatalf("window boundary math wrong: %+v", s)
	}
	if s.Level != LevelWarning {
		t.Fatalf("expected warning, got %s", s.Level)
	}

	// Offsetting deposits bring net back under threshold.
	flows2 := append(append([]Flow(nil), flows...), Flow{
		Key: "6", TxID: "t6", BlockTimeMS: startMS + 2000, Direction: "IN", Amount: 20_000_000000,
	})
	s2 := SummarizeFlows(PeriodHourly, start, end, flows2, 300_000_000000, 500_000_000000)
	// Net now = 311,000 - (10,000 + 20,000) = 281,000 USDT -> no alert.
	if s2.Level != LevelNone || s2.NetOutflowRaw != 281_000_000000 {
		t.Fatalf("expected net offset below threshold, got %+v", s2)
	}
}

func TestFormatUSDT(t *testing.T) {
	cases := map[int64]string{
		0:               "0",
		1:               "0.000001",
		100:             "0.0001",
		1000000:         "1",
		500000000000:    "500,000",
		305583550000:    "305,583.55",
		1234567890123:   "1,234,567.890123",
		-305583550000:   "-305,583.55",
		-100:            "-0.0001",
		999999999999999: "999,999,999.999999",
	}
	for raw, want := range cases {
		if got := FormatUSDT(raw); got != want {
			t.Errorf("FormatUSDT(%d) = %q, want %q", raw, got, want)
		}
	}
}

func TestInitialWatermarksAndShanghaiMidnight(t *testing.T) {
	loc := shanghaiLoc(t)
	// 2026-12-31 14:30:00 Asia/Shanghai == 2026-12-31 06:30:00 UTC.
	ref := time.Date(2026, 12, 31, 14, 30, 0, 0, loc)
	trackingMS, lastHour, lastDay := initialWatermarks(ref, loc)

	tracking := time.UnixMilli(trackingMS).In(loc)
	if tracking.Hour() != 15 || tracking.Minute() != 0 {
		t.Fatalf("first tracked hour should be 15:00 local, got %s", tracking)
	}
	if time.Unix(lastHour, 0).In(loc).Hour() != 14 {
		t.Fatalf("initial partial hour should be 14:00 local")
	}
	dayStart := time.Unix(lastDay, 0).In(loc)
	if dayStart.Hour() != 0 || dayStart.Day() != 31 {
		t.Fatalf("last settled day watermark should be Dec 31 00:00 local, got %s", dayStart)
	}

	// Verify Beijing midnight 2027-01-01 00:00 == 2026-12-31 16:00 UTC.
	midnight := time.Date(2027, 1, 1, 0, 0, 0, 0, loc)
	if midnight.UTC().Format("2006-01-02 15:04") != "2026-12-31 16:00" {
		t.Fatalf("Beijing midnight offset wrong: %s", midnight.UTC())
	}
}
