package main

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// evaluateDueWindows settles every complete window whose end block has been
// scanned. Fresh 1h and 24h windows that finish at the same boundary (local
// midnight) are combined into one Slack message when both breach thresholds.
func evaluateDueWindows(tx *txState, cfg *Config, now time.Time) {
	loc := cfg.Location()
	st := tx.st
	const maxSettlePerPass = 20000 // defensive ceiling; normal passes settle 0-2 windows

	var fresh []WindowSummary
	var corrections []Pending

	// Hourly windows.
	for iter := 0; iter < maxSettlePerPass; iter++ {
		start := nextHourAfter(st.LastSettledHour, loc)
		if start.Unix() <= st.LastSettledHour {
			start = time.Unix(st.LastSettledHour, 0).Add(time.Hour)
		}
		end := start.Add(time.Hour)
		if st.LastBlockNum == 0 || st.LastBlockTimeMS < end.UnixMilli() {
			break
		}
		if start.UnixMilli() < st.TrackingFromMS {
			// Should not happen because LastSettledHour starts at the partial
			// startup hour, but never alert on a partial pre-tracking window.
			st.LastSettledHour = start.Unix()
			continue
		}
		rule := cfg.Monitor.Hourly
		summary := SummarizeFlows(PeriodHourly, start, end, st.Flows, int64(rule.WarningUSDT), int64(rule.CriticalUSDT))
		if !rule.IsEnabled() {
			summary.Level = LevelNone
		}
		p, isCorrection := handleSettledWindow(tx, summary, cfg, now)
		if isCorrection {
			corrections = append(corrections, p...)
		} else if summary.Level != LevelNone {
			fresh = append(fresh, summary)
		}
		st.LastSettledHour = start.Unix()
	}

	// Daily (calendar day in configured timezone) windows.
	for iter := 0; iter < maxSettlePerPass; iter++ {
		start := nextDayAfter(st.LastSettledDay, loc)
		if start.Unix() <= st.LastSettledDay {
			start = time.Unix(st.LastSettledDay, 0).Add(24 * time.Hour)
		}
		end := nextDayAfter(start.Unix(), loc)
		if end.Unix() <= start.Unix() {
			end = start.Add(24 * time.Hour)
		}
		if st.LastBlockNum == 0 || st.LastBlockTimeMS < end.UnixMilli() {
			break
		}
		if start.UnixMilli() < st.TrackingFromMS {
			st.LastSettledDay = start.Unix()
			continue
		}
		rule := cfg.Monitor.Daily
		summary := SummarizeFlows(PeriodDaily, start, end, st.Flows, int64(rule.WarningUSDT), int64(rule.CriticalUSDT))
		if !rule.IsEnabled() {
			summary.Level = LevelNone
		}
		p, isCorrection := handleSettledWindow(tx, summary, cfg, now)
		if isCorrection {
			corrections = append(corrections, p...)
		} else if summary.Level != LevelNone {
			fresh = append(fresh, summary)
		}
		st.LastSettledDay = start.Unix()
	}

	// Pair fresh hourly and daily results that end at the same instant.
	used := make([]bool, len(fresh))
	hourlyByEnd := make(map[int64]int, len(fresh))
	for i, w := range fresh {
		if w.Period == PeriodHourly {
			hourlyByEnd[w.End.UnixMilli()] = i
		}
	}

	type emitted struct {
		endMS int64
		p     Pending
	}
	var out []emitted
	for i, w := range fresh {
		if w.Period != PeriodDaily || used[i] {
			continue
		}
		if hi, ok := hourlyByEnd[w.End.UnixMilli()]; ok && !used[hi] {
			used[i], used[hi] = true, true
			hw := fresh[hi]
			text := formatCombinedAlert(hw, w, cfg, now)
			key := fmt.Sprintf("pool-alert:%s:%d+%s:%d", PeriodHourly, hw.Start.Unix(), PeriodDaily, w.Start.Unix())
			wkeys := []string{windowMapKey(PeriodHourly, hw.Start.Unix()), windowMapKey(PeriodDaily, w.Start.Unix())}
			out = append(out, emitted{endMS: w.End.UnixMilli(), p: newPending(key, text, wkeys, now)})
		}
	}

	var remaining []WindowSummary
	for i, w := range fresh {
		if !used[i] {
			remaining = append(remaining, w)
		}
	}
	sort.SliceStable(remaining, func(i, j int) bool {
		if remaining[i].End.Equal(remaining[j].End) {
			return remaining[i].Period < remaining[j].Period
		}
		return remaining[i].End.Before(remaining[j].End)
	})
	for _, w := range remaining {
		key := fmt.Sprintf("pool-alert:%s:%d", w.Period, w.Start.Unix())
		text := formatAlert(w, cfg, now)
		out = append(out, emitted{endMS: w.End.UnixMilli(), p: newPending(key, text, []string{windowMapKey(w.Period, w.Start.Unix())}, now)})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].endMS != out[j].endMS {
			return out[i].endMS < out[j].endMS
		}
		return out[i].p.Key < out[j].p.Key
	})
	for _, e := range out {
		tx.enqueue(e.p)
	}
	for _, p := range corrections {
		tx.enqueue(p)
	}
}

func handleSettledWindow(tx *txState, s WindowSummary, cfg *Config, now time.Time) ([]Pending, bool) {
	st := tx.st
	key := windowMapKey(s.Period, s.Start.Unix())
	st.SettledWindows[key] = summaryToSettled(s)

	old, wasPendingCorrection := st.PendingCorrections[key]
	if wasPendingCorrection {
		delete(st.PendingCorrections, key)
		if old.Level == s.Level && old.NetOutflowRaw == s.NetOutflowRaw {
			return nil, true
		}
		// Neither the old nor the recomputed window ever breached thresholds,
		// so no alert exists to correct or revoke.
		if old.Level == LevelNone && s.Level == LevelNone {
			return nil, true
		}
		text := formatCorrectionAlert(old, s, cfg, now)
		p := newPending(fmt.Sprintf("pool-alert-correction:%s:%d", key, now.UnixNano()), text, []string{key}, now)
		return []Pending{p}, true
	}

	if s.Level != LevelNone {
		if s.Period == PeriodHourly {
			st.Alerts1hTotal++
		} else {
			st.Alerts24hTotal++
		}
	}
	return nil, false
}

func newPending(key, text string, windowKeys []string, now time.Time) Pending {
	return Pending{
		ID:          newID(),
		Key:         key,
		Text:        text,
		WindowKeys:  append([]string(nil), windowKeys...),
		CreatedAt:   now.Unix(),
		NextAttempt: now.Unix(),
	}
}

func alertIconTitle(level, poolName, scope string) string {
	if level == LevelCritical {
		return fmt.Sprintf("🔴 *【紧急】%s 匿名池 %s 净流出异常*", poolName, scope)
	}
	return fmt.Sprintf("🟡 *【提醒】%s 匿名池 %s 净流出异常*", poolName, scope)
}

func utcOffsetLabel(t time.Time) string {
	_, off := t.Zone()
	sign := "+"
	if off < 0 {
		sign = "-"
		off = -off
	}
	h := off / 3600
	m := (off % 3600) / 60
	if m == 0 {
		return fmt.Sprintf("UTC%s%d", sign, h)
	}
	return fmt.Sprintf("UTC%s%d:%02d", sign, h, m)
}

func formatWindowRange(start, end time.Time) string {
	loc := start.Location()
	s := start.In(loc)
	e := end.In(loc)
	label := utcOffsetLabel(s)
	sDate, eDate := s.Format("2006-01-02"), e.Format("2006-01-02")
	if sDate == eDate {
		return fmt.Sprintf("%s %s ~ %s（%s）", sDate, s.Format("15:04"), e.Format("15:04"), label)
	}
	return fmt.Sprintf("%s %s ~ %s %s（%s）", sDate, s.Format("15:04"), eDate, e.Format("15:04"), label)
}

func ruleThresholds(rule WindowRuleConfig) string {
	return fmt.Sprintf("提醒 > %s USDT，紧急 > %s USDT", FormatUSDT(int64(rule.WarningUSDT)), FormatUSDT(int64(rule.CriticalUSDT)))
}

func formatWindowBody(w WindowSummary, rule WindowRuleConfig) string {
	periodText := "1 小时"
	if w.Period == PeriodDaily {
		periodText = "24 小时（自然日）"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "> 净流出金额: *%s USDT*\n>\n", FormatUSDT(w.NetOutflowRaw))
	fmt.Fprintf(&b, "> 统计周期: %s\n", periodText)
	fmt.Fprintf(&b, "> 统计时间: %s\n", formatWindowRange(w.Start, w.End))
	fmt.Fprintf(&b, "> 阈值配置: %s\n>\n", ruleThresholds(rule))
	fmt.Fprintf(&b, "> 存入总额: %s USDT（%d 笔）\n", FormatUSDT(w.DepositRaw), w.DepositTx)
	fmt.Fprintf(&b, "> 取出总额: %s USDT（%d 笔）\n", FormatUSDT(w.WithdrawRaw), w.WithdrawTx)
	fmt.Fprintf(&b, "> 计算方式: 取出 − 存入 = %s USDT\n", FormatUSDT(w.NetOutflowRaw))
	return b.String()
}

func formatFooter(cfg *Config, now time.Time, windows []WindowSummary) string {
	latestEnd := time.Time{}
	for _, w := range windows {
		if w.End.After(latestEnd) {
			latestEnd = w.End
		}
	}
	var b strings.Builder
	b.WriteString(">\n")
	fmt.Fprintf(&b, "> 资金池: %s\n", cfg.Pool.Address)
	fmt.Fprintf(&b, "> <https://tronscan.org/contract/%s/transfers|查看资金池转账记录>", cfg.Pool.Address)
	if !latestEnd.IsZero() && now.Sub(latestEnd) > 10*time.Minute {
		fmt.Fprintf(&b, "\n>\n> ⚠️ 本条为延迟补算告警，窗口已于 %s 结束", latestEnd.In(cfg.Location()).Format("2006-01-02 15:04"))
	}
	return b.String()
}

func formatAlert(w WindowSummary, cfg *Config, now time.Time) string {
	rule := cfg.Monitor.Hourly
	if w.Period == PeriodDaily {
		rule = cfg.Monitor.Daily
	}
	title := alertIconTitle(w.Level, cfg.Pool.Name, w.Period)
	return title + "\n" + formatWindowBody(w, rule) + formatFooter(cfg, now, []WindowSummary{w})
}

func formatCombinedAlert(hw, dw WindowSummary, cfg *Config, now time.Time) string {
	level := maxLevel(hw.Level, dw.Level)
	title := alertIconTitle(level, cfg.Pool.Name, "1h + 24h")
	return title + "\n" +
		formatWindowBody(hw, cfg.Monitor.Hourly) + ">\n" +
		formatWindowBody(dw, cfg.Monitor.Daily) +
		formatFooter(cfg, now, []WindowSummary{hw, dw})
}

func formatCorrectionAlert(old SettledWindow, s WindowSummary, cfg *Config, now time.Time) string {
	oldLabel := levelLabel(old.Level)
	newLabel := levelLabel(s.Level)
	status := fmt.Sprintf("级别变化: %s → %s", oldLabel, newLabel)
	var title string
	switch {
	case s.Level == LevelNone && old.Level != LevelNone:
		title = fmt.Sprintf("ℹ️ *【更正】%s 匿名池 %s 净流出告警撤销*", cfg.Pool.Name, s.Period)
	case old.Level == LevelNone:
		title = fmt.Sprintf("⚠️ *【更正】%s 匿名池 %s 分叉重算后触发告警*", cfg.Pool.Name, s.Period)
	default:
		title = fmt.Sprintf("⚠️ *【更正】%s 匿名池 %s 净流出告警数据修正*", cfg.Pool.Name, s.Period)
	}
	rule := cfg.Monitor.Hourly
	if s.Period == PeriodDaily {
		rule = cfg.Monitor.Daily
	}
	body := fmt.Sprintf("> 原判断: %s（净流出 %s USDT）\n> 新判断: %s（净流出 %s USDT）\n> %s\n>\n",
		oldLabel, FormatUSDT(old.NetOutflowRaw), newLabel, FormatUSDT(s.NetOutflowRaw), status)
	return title + "\n" + body + formatWindowBody(s, rule) + formatFooter(cfg, now, []WindowSummary{s})
}

func levelLabel(l string) string {
	switch l {
	case LevelCritical:
		return "紧急"
	case LevelWarning:
		return "提醒"
	default:
		return "未超阈值"
	}
}
