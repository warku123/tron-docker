package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	KindTRXTransfer      = "trx_transfer"
	KindUSDTTransfer     = "usdt_transfer"
	KindPermissionUpdate = "permission_update"
)

// Activity is one matched transaction or contract log belonging to a watched
// address.
type Activity struct {
	Key           string
	TxID          string
	ContractIndex int
	BlockNum      int64
	BlockHash     string
	BlockTimeMS   int64
	Owner         string
	To            string
	ContractType  string
	Kind          string
	AmountSun     int64 // TRX amount in SUN
	AmountUSDT    int64 // USDT amount in six-decimal raw units
	Result        string
	Source        string
}

func activityKey(txID string, contractIndex int, blockHash string) string {
	return fmt.Sprintf("%s:%d:%s", txID, contractIndex, blockHash)
}

type transferValue struct {
	OwnerAddress string `json:"owner_address"`
	ToAddress    string `json:"to_address"`
	Amount       int64  `json:"amount"`
}

type ownerOnlyValue struct {
	OwnerAddress string `json:"owner_address"`
}

// blockActivities returns the watched-address contracts the watcher reports
// directly from the block body: outgoing TRX transfers and account permission
// updates. USDT transfers need transaction logs and are handled separately.
func blockActivities(b *Block, wl *Watchlist) []Activity {
	var out []Activity
	for _, tx := range b.Transactions {
		for ci, c := range tx.RawData.Contract {
			a, ok := activityFromContract(tx, c, ci, b)
			if !ok {
				continue
			}
			if _, watched := wl.Lookup(a.Owner); !watched {
				continue
			}
			out = append(out, a)
		}
	}
	return out
}

func activityFromContract(tx Transaction, c Contract, ci int, b *Block) (Activity, bool) {
	var owner ownerOnlyValue
	if err := json.Unmarshal(c.Parameter.Value, &owner); err != nil {
		return Activity{}, false
	}
	ownerB58, err := HexAddressToBase58(owner.OwnerAddress)
	if err != nil {
		return Activity{}, false
	}

	contractType := ContractTypeName(c)
	a := Activity{
		Key:           activityKey(tx.TxID, ci, b.BlockID),
		TxID:          tx.TxID,
		ContractIndex: ci,
		BlockNum:      b.Number(),
		BlockHash:     b.BlockID,
		BlockTimeMS:   b.TimestampMS(),
		Owner:         ownerB58,
		ContractType:  contractType,
		Result:        tx.Result(),
		Source:        "scan",
	}

	switch contractType {
	case "TransferContract":
		var v transferValue
		if err := json.Unmarshal(c.Parameter.Value, &v); err != nil {
			return Activity{}, false
		}
		a.Kind = KindTRXTransfer
		a.AmountSun = v.Amount
		a.To = toBase58(v.ToAddress)
	case "AccountPermissionUpdateContract":
		a.Kind = KindPermissionUpdate
	default:
		return Activity{}, false
	}
	return a, true
}

func toBase58(hexAddr string) string {
	if hexAddr == "" {
		return ""
	}
	addr, err := HexAddressToBase58(hexAddr)
	if err != nil {
		return ""
	}
	return addr
}

// shouldNotify applies the per-address thresholds. Permission updates are
// always reported, because they can hand control of the account to another key.
func shouldNotify(a Activity, entry WatchEntry) bool {
	switch a.Kind {
	case KindTRXTransfer:
		return a.AmountSun >= entry.MinTRXSun
	case KindUSDTTransfer:
		return a.AmountUSDT >= entry.MinUSDTRaw
	case KindPermissionUpdate:
		return true
	default:
		return false
	}
}

func activityAmountText(a Activity) string {
	switch a.Kind {
	case KindTRXTransfer:
		return formatTRX(a.AmountSun) + " TRX"
	case KindUSDTTransfer:
		return formatUSDT(a.AmountUSDT) + " USDT"
	default:
		return "-"
	}
}

func kindLabel(a Activity) string {
	switch a.Kind {
	case KindTRXTransfer:
		return "TRX transfer"
	case KindUSDTTransfer:
		return "USDT transfer"
	case KindPermissionUpdate:
		return "account permission update"
	default:
		return "account activity"
	}
}

func formatAlert(a Activity, snap accountSnapshot) string {
	var b strings.Builder
	switch a.Kind {
	case KindPermissionUpdate:
		b.WriteString(":warning: *PQ 候选账户权限变更（已打包，未固化）*\n")
	case KindUSDTTransfer:
		b.WriteString(":rotating_light: *PQ 候选账户 USDT 转出（已打包，未固化）*\n")
	default:
		b.WriteString(":rotating_light: *PQ 候选账户 TRX 转出（已打包，未固化）*\n")
	}
	fmt.Fprintf(&b, "> 地址: `%s`\n", a.Owner)
	name := snap.Name
	if name == "" {
		name = "未查询"
	}
	fmt.Fprintf(&b, "> 账户名: %s\n", name)
	switch a.Kind {
	case KindTRXTransfer:
		fmt.Fprintf(&b, "> 转出金额: %s TRX\n", formatTRX(a.AmountSun))
		b.WriteString("> 当前 TRX 余额（查询时）: " + formatSnapshotTRX(snap) + "\n")
	case KindUSDTTransfer:
		fmt.Fprintf(&b, "> 转出金额: %s USDT\n", formatUSDT(a.AmountUSDT))
		b.WriteString("> 当前 USDT 余额（查询时）: " + formatSnapshotUSDT(snap) + "\n")
		b.WriteString("> 当前 TRX 余额（查询时）: " + formatSnapshotTRX(snap) + "\n")
	case KindPermissionUpdate:
		b.WriteString("> 当前 TRX 余额（查询时）: " + formatSnapshotTRX(snap) + "\n")
		b.WriteString("> 当前 USDT 余额（查询时）: " + formatSnapshotUSDT(snap) + "\n")
	}
	if a.To != "" {
		fmt.Fprintf(&b, "> 对方地址: `%s`\n", a.To)
	}
	fmt.Fprintf(&b, "> 交易: <https://tronscan.org/#/transaction/%s|%s>\n", a.TxID, shortHash(a.TxID))
	fmt.Fprintf(&b, "> 区块: %s  结果: %s\n", addThousands(strconv.FormatInt(a.BlockNum, 10)), orUnknown(a.Result))
	fmt.Fprintf(&b, "> 时间: %s（来源: %s）\n",
		time.UnixMilli(a.BlockTimeMS).UTC().Format("2006-01-02 15:04:05 MST"), a.Source)
	if a.Kind == KindPermissionUpdate {
		if a.Result != "" && a.Result != "SUCCESS" {
			b.WriteString("> 说明: 交易未成功，权限变更未生效。\n")
		} else {
			b.WriteString("> 说明: 权限变更不设金额门槛，请与账户所有者核实。\n")
		}
	}
	return b.String()
}

func formatSnapshotTRX(snap accountSnapshot) string {
	if !snap.TRXKnown {
		return "查询失败"
	}
	return formatTRX(snap.TRXSun) + " TRX"
}

func formatSnapshotUSDT(snap accountSnapshot) string {
	if !snap.USDTKnown {
		return "查询失败"
	}
	return formatUSDT(snap.USDTRaw) + " USDT"
}

// phoneAlertText is a short Chinese summary suitable for text-to-speech.
func phoneAlertText(a Activity) string {
	switch a.Kind {
	case KindTRXTransfer:
		return fmt.Sprintf("PQ 告警：地址 %s 在区块 %d 转出 %s TRX。交易 %s。",
			a.Owner, a.BlockNum, formatTRX(a.AmountSun), a.TxID)
	case KindUSDTTransfer:
		return fmt.Sprintf("PQ 告警：地址 %s 在区块 %d 转出 %s USDT。交易 %s。",
			a.Owner, a.BlockNum, formatUSDT(a.AmountUSDT), a.TxID)
	case KindPermissionUpdate:
		return fmt.Sprintf("PQ 告警：地址 %s 在区块 %d 提交权限变更。交易 %s。",
			a.Owner, a.BlockNum, a.TxID)
	default:
		return fmt.Sprintf("PQ 告警：地址 %s 在区块 %d 有账户活动。交易 %s。",
			a.Owner, a.BlockNum, a.TxID)
	}
}

func formatCorrection(rec NotifiedRecord) string {
	var b strings.Builder
	b.WriteString(":warning: *PQ 告警更正：交易已回滚*\n")
	fmt.Fprintf(&b, "> 地址: `%s`\n", rec.Owner)
	fmt.Fprintf(&b, "> 交易: <https://tronscan.org/#/transaction/%s|%s>\n", rec.TxID, shortHash(rec.TxID))
	fmt.Fprintf(&b, "> 原区块: %s\n", addThousands(strconv.FormatInt(rec.BlockNum, 10)))
	b.WriteString("> 说明: 原区块已被分叉替换，之前的告警不再代表主链状态。\n")
	return b.String()
}

func formatCorrectionPhone(rec NotifiedRecord) string {
	return fmt.Sprintf("PQ 告警更正：交易 %s（原区块 %d）已被分叉回滚。",
		rec.TxID, rec.BlockNum)
}

func formatTRX(sun int64) string {
	return formatDecimal6(sun)
}

func formatUSDT(raw int64) string {
	return formatDecimal6(raw)
}

func formatDecimal6(value int64) string {
	negative := value < 0
	if negative {
		value = -value
	}
	whole := value / 1_000_000
	frac := value % 1_000_000
	out := addThousands(strconv.FormatInt(whole, 10))
	if frac > 0 {
		f := fmt.Sprintf("%06d", frac)
		f = strings.TrimRight(f, "0")
		out += "." + f
	}
	if negative {
		out = "-" + out
	}
	return out
}

func addThousands(s string) string {
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	var parts []string
	for len(s) > 3 {
		parts = append([]string{s[len(s)-3:]}, parts...)
		s = s[:len(s)-3]
	}
	parts = append([]string{s}, parts...)
	out := strings.Join(parts, ",")
	if neg {
		out = "-" + out
	}
	return out
}

func shortHash(h string) string {
	if len(h) <= 16 {
		return h
	}
	return h[:8] + "..." + h[len(h)-6:]
}

func orUnknown(s string) string {
	if s == "" {
		return "未知"
	}
	return s
}
