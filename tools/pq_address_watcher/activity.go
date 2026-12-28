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
	KindActive           = "active"
	KindApproval         = "usdt_approval"
	KindReceiptGap       = "receipt_gap"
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
	Owner         string // account whose funds moved, or whose permission changed
	Initiator     string // transaction owner when it differs from Owner
	To            string
	ContractType  string
	Kind          string
	AmountSun     int64 // TRX amount in SUN
	AmountUSDT    int64 // USDT amount in six-decimal raw units
	Result        string
	Note          string
	Source        string
	// ApprovalDebit is set only when the transaction directly calls the
	// configured USDT contract with transferFrom(from, to, amount).
	ApprovalDebit bool
	Allowance     string
	Permissions   *permissionSet
	Operation     string // classified owner operation for category policies
}

func activityKey(txID string, contractIndex int, blockHash string) string {
	return fmt.Sprintf("%s:%d:%s", txID, contractIndex, blockHash)
}

type transferValue struct {
	OwnerAddress string `json:"owner_address"`
	ToAddress    string `json:"to_address"`
	Amount       int64  `json:"amount"`
}

type callValue struct {
	OwnerAddress    string `json:"owner_address"`
	ContractAddress string `json:"contract_address"`
	CallValue       int64  `json:"call_value"`
	Data            string `json:"data"`
	NewContract     struct {
		CallValue int64 `json:"call_value"`
	} `json:"new_contract"`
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
		if v.Amount <= 0 {
			return Activity{}, false
		}
		a.Kind = KindTRXTransfer
		a.AmountSun = v.Amount
		a.To = toBase58(v.ToAddress)
	case "TriggerSmartContract":
		// TRX attached to a contract call is an outgoing transfer from the
		// caller. It is separate from any internal transfer in the receipt.
		var v callValue
		if err := json.Unmarshal(c.Parameter.Value, &v); err != nil {
			return Activity{}, false
		}
		if v.CallValue <= 0 {
			return Activity{}, false
		}
		a.Kind = KindTRXTransfer
		a.AmountSun = v.CallValue
		a.To = toBase58(v.ContractAddress)
		a.Note = "随合约调用附带"
	case "CreateSmartContract":
		var v callValue
		if err := json.Unmarshal(c.Parameter.Value, &v); err != nil {
			return Activity{}, false
		}
		if v.NewContract.CallValue <= 0 {
			return Activity{}, false
		}
		a.Kind = KindTRXTransfer
		a.AmountSun = v.NewContract.CallValue
		a.Note = "合约部署附带"
	case "AccountPermissionUpdateContract":
		a.Kind = KindPermissionUpdate
		var proposed permissionSet
		if json.Unmarshal(c.Parameter.Value, &proposed) == nil && proposed.Owner != nil {
			a.Permissions = &proposed
		}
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
	if entry.Policy != nil {
		return entry.Policy.matches(a)
	}
	switch a.Kind {
	case KindTRXTransfer:
		return a.AmountSun >= entry.MinTRXSun
	case KindUSDTTransfer:
		return a.AmountUSDT >= entry.MinUSDTRaw
	case KindActive:
		return entry.Dormant
	case KindPermissionUpdate, KindApproval:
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

func activityFailed(a Activity) bool {
	return a.Result != "" && a.Result != "SUCCESS"
}

// formatAlert is the fixed legacy-format message (per-address thresholds).
func formatAlert(a Activity, snap accountSnapshot) string {
	var b strings.Builder
	switch {
	case a.Kind == KindActive:
		b.WriteString(":warning: *PQ 沉睡账户主动交易（已打包，未固化）*\n")
	case a.Kind == KindApproval:
		b.WriteString(":warning: *PQ 候选账户 USDT 授权变更（已打包，未固化）*\n")
	case a.Kind == KindPermissionUpdate:
		b.WriteString(":warning: *PQ 候选账户权限变更（已打包，未固化）*\n")
	case a.Kind == KindUSDTTransfer:
		if activityFailed(a) {
			b.WriteString(":warning: *PQ 候选账户 USDT 转出尝试（执行失败，未生效）*\n")
		} else {
			b.WriteString(":rotating_light: *PQ 候选账户 USDT 转出（已打包，未固化）*\n")
		}
	default:
		if activityFailed(a) {
			b.WriteString(":warning: *PQ 候选账户 TRX 转出尝试（执行失败，未生效）*\n")
		} else {
			b.WriteString(":rotating_light: *PQ 候选账户 TRX 转出（已打包，未固化）*\n")
		}
	}
	b.WriteString(formatFacts(a, snap))
	return b.String()
}

// formatFacts renders the factual lines shared by every alert format.
func formatFacts(a Activity, snap accountSnapshot) string {
	var b strings.Builder
	failed := activityFailed(a)
	switch a.Kind {
	case KindActive:
		fmt.Fprintf(&b, "> 类型: %s\n", a.ContractType)
		if failed {
			b.WriteString("> 交易执行失败，未生效。\n")
		}
	case KindApproval:
		fmt.Fprintf(&b, "> 授权对象: %s\n> 授权额度: %s\n", a.To, a.Allowance)
	}
	fmt.Fprintf(&b, "> 地址: `%s`\n", a.Owner)
	name := snap.Name
	if name == "" {
		name = "未查询"
	}
	fmt.Fprintf(&b, "> 账户名: %s\n", name)
	if a.Initiator != "" && a.Initiator != a.Owner {
		fmt.Fprintf(&b, "> 交易发起方: `%s`\n", a.Initiator)
	}
	switch a.Kind {
	case KindTRXTransfer:
		fmt.Fprintf(&b, "> 转出金额: %s TRX\n", formatTRX(a.AmountSun))
	case KindUSDTTransfer:
		fmt.Fprintf(&b, "> 转出金额: %s USDT\n", formatUSDT(a.AmountUSDT))
	}
	if a.Note != "" {
		fmt.Fprintf(&b, "> 说明: %s\n", a.Note)
	}
	if failed && (a.Kind == KindTRXTransfer || a.Kind == KindUSDTTransfer) {
		if a.Kind == KindUSDTTransfer {
			b.WriteString("> 说明: 交易执行失败，该笔 USDT 转出未生效，请核实。\n")
		} else {
			b.WriteString("> 说明: 交易执行失败，资金未转出（状态已回滚）。\n")
		}
	}
	if a.Kind == KindUSDTTransfer && !failed && a.Initiator != "" && a.Initiator != a.Owner {
		if a.ApprovalDebit {
			b.WriteString("> 说明: 该笔转出由交易发起方通过历史授权代扣完成，并非账户持有人直接发起。\n")
		} else {
			b.WriteString("> 说明: 该笔转出由其他地址发起，可能通过合约调用或授权代扣完成，请与账户所有者核实。\n")
		}
	}
	if a.To != "" && a.Kind != KindApproval {
		fmt.Fprintf(&b, "> 对方地址: `%s`\n", a.To)
	}
	fmt.Fprintf(&b, "> 交易: <https://tronscan.org/#/transaction/%s|%s>\n", a.TxID, shortHash(a.TxID))
	fmt.Fprintf(&b, "> 区块: %s  结果: %s\n", addThousands(strconv.FormatInt(a.BlockNum, 10)), orUnknown(a.Result))
	fmt.Fprintf(&b, "> 时间: %s（来源: %s）\n",
		time.UnixMilli(a.BlockTimeMS).UTC().Format("2006-01-02 15:04:05 MST"), a.Source)
	if a.Kind == KindPermissionUpdate {
		if failed {
			b.WriteString("> 说明: 交易未成功，权限变更未生效。\n")
		} else {
			b.WriteString("> 说明: 权限变更不设金额门槛，请与账户所有者核实。\n")
		}
	}
	return b.String()
}

// phoneAlertText is a short Chinese summary suitable for text-to-speech.
func phoneAlertText(a Activity) string {
	failed := activityFailed(a)
	switch a.Kind {
	case KindActive:
		return fmt.Sprintf("PQ 告警：沉睡地址 %s 主动发起交易，结果 %s，区块 %d。", a.Owner, orUnknown(a.Result), a.BlockNum)
	case KindApproval:
		return fmt.Sprintf("PQ 告警：地址 %s 变更 USDT 授权，额度 %s，区块 %d。", a.Owner, a.Allowance, a.BlockNum)
	case KindTRXTransfer:
		if failed {
			return fmt.Sprintf("PQ 告警：地址 %s 在区块 %d 尝试转出 %s TRX，交易执行失败，未生效。交易 %s。",
				a.Owner, a.BlockNum, formatTRX(a.AmountSun), a.TxID)
		}
		return fmt.Sprintf("PQ 告警：地址 %s 在区块 %d 转出 %s TRX。交易 %s。",
			a.Owner, a.BlockNum, formatTRX(a.AmountSun), a.TxID)
	case KindUSDTTransfer:
		if failed {
			return fmt.Sprintf("PQ 告警：地址 %s 在区块 %d 尝试转出 %s USDT，交易执行失败，未生效。交易 %s。",
				a.Owner, a.BlockNum, formatUSDT(a.AmountUSDT), a.TxID)
		}
		return fmt.Sprintf("PQ 告警：地址 %s 在区块 %d 转出 %s USDT。交易 %s。",
			a.Owner, a.BlockNum, formatUSDT(a.AmountUSDT), a.TxID)
	case KindPermissionUpdate:
		if failed {
			return fmt.Sprintf("PQ 告警：地址 %s 在区块 %d 提交权限变更，交易执行失败，未生效。交易 %s。",
				a.Owner, a.BlockNum, a.TxID)
		}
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
	b.WriteString(rec.Context)
	fmt.Fprintf(&b, "> 地址: `%s`\n", rec.Owner)
	fmt.Fprintf(&b, "> 交易: <https://tronscan.org/#/transaction/%s|%s>\n", rec.TxID, shortHash(rec.TxID))
	fmt.Fprintf(&b, "> 原区块: %s\n", addThousands(strconv.FormatInt(rec.BlockNum, 10)))
	b.WriteString("> 说明: 原区块已被分叉替换，之前的告警不再代表主链状态。\n")
	return b.String()
}

func correctionPhone(cfg *Config, rec NotifiedRecord) string {
	if cfg.PhoneAlertURL == "" || rec.SlackOnly {
		return ""
	}
	return fmt.Sprintf("PQ 告警更正：交易 %s（原区块 %d）已被分叉回滚。",
		rec.TxID, rec.BlockNum)
}

// formatReceiptGap explains that a block's contract receipts could not be read.
// It is deliberately about coverage, not about a claimed transfer: without the
// receipt the watcher cannot know whether watched funds moved.
func formatReceiptGap(num int64, hash string, txids []string, inferred []string, reason string) string {
	var b strings.Builder
	b.WriteString(":warning: *PQ 监控覆盖缺口：合约回执暂不可用*\n")
	fmt.Fprintf(&b, "> 区块: %s\n", addThousands(strconv.FormatInt(num, 10)))
	if len(txids) > 0 {
		shown := txids
		if len(shown) > 10 {
			shown = shown[:10]
		}
		fmt.Fprintf(&b, "> 名单地址发起的合约交易: %s\n", strings.Join(shown, ", "))
		if len(txids) > len(shown) {
			fmt.Fprintf(&b, "> （另有 %d 笔未列出）\n", len(txids)-len(shown))
		}
	}
	if len(inferred) > 0 {
		shown := inferred
		if len(shown) > 5 {
			shown = shown[:5]
		}
		b.WriteString("> 按交易参数推断的 USDT 转出（尚未由回执确认）:\n")
		for _, line := range shown {
			fmt.Fprintf(&b, "> - %s\n", line)
		}
		if len(inferred) > len(shown) {
			fmt.Fprintf(&b, "> （另有 %d 笔未列出）\n", len(inferred)-len(shown))
		}
	}
	if reason != "" {
		fmt.Fprintf(&b, "> 原因: %s\n", reason)
	}
	b.WriteString("> 说明: 该块包含合约调用，但暂时读不到执行回执，无法核实名单地址的 USDT 转出（包括第三方授权代扣）和内部 TRX 转账。" +
		"若该块仍在持久补查队列中，读到回执后会补发告警；若持续缺失，请检查节点是否保存交易回执（transHistory.switch）。\n")
	return b.String()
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
