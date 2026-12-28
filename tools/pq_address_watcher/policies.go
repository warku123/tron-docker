package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode"
)

const policyFile = "monitoring_policies.json"

const (
	policyTypeDormant        = "沉睡候选账户"
	policyTypeLowFrequency   = "低频观察账户"
	policyTypeRecentlyActive = "近期活跃账户"
	policyTypeResourceActive = "资源委托活跃账户"
)

// Monetary amounts are decimal strings in token units, never floating point.
type EventPolicy struct {
	Enabled   bool   `json:"enabled"`
	MinAmount string `json:"min_amount,omitempty"`
	minimum   int64
}

type MonitoringPolicy struct {
	Name         string                 `json:"name"`
	Description  string                 `json:"description,omitempty"`
	NotifyFailed bool                   `json:"notify_failed"`
	Events       map[string]EventPolicy `json:"events"`
}

func validPolicyType(s string) bool {
	if strings.TrimSpace(s) != s || s == "" || len([]rune(s)) > 32 {
		return false
	}
	for _, r := range s {
		if unicode.IsSpace(r) || unicode.IsControl(r) || strings.ContainsRune(`{}"\\`, r) {
			return false
		}
	}
	return true
}

var operationNames = map[string]string{
	KindTRXTransfer: "TRX 转出", KindUSDTTransfer: "USDT 转出",
	KindPermissionUpdate: "账户权限变更", KindApproval: "USDT 授权变更",
	"delegate_resource": "资源委托", "undelegate_resource": "取消资源委托",
	"stake": "质押", "unstake": "解除质押", "vote": "投票",
	"contract_call": "智能合约调用", "other_transactions": "其他主动交易",
}

func parsePolicies(data []byte) (map[string]*MonitoringPolicy, error) {
	if data == nil {
		return nil, nil
	}
	var policies map[string]*MonitoringPolicy
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&policies); err != nil {
		return nil, err
	}
	if len(policies) == 0 || !errors.Is(dec.Decode(new(any)), io.EOF) {
		return nil, errors.New("expected one non-empty category object")
	}
	for category, p := range policies {
		if !validPolicyType(category) || p == nil || strings.TrimSpace(p.Name) == "" || len(p.Events) == 0 {
			return nil, fmt.Errorf("invalid category %q: require name and events", category)
		}
		for kind, e := range p.Events {
			if _, ok := operationNames[kind]; !ok {
				return nil, fmt.Errorf("category %s: unknown event %q", category, kind)
			}
			if strings.ContainsAny(p.Name, "{}\r\n") {
				return nil, fmt.Errorf("category %s: name must be one line without braces", category)
			}
			var err error
			switch kind {
			case KindTRXTransfer, KindUSDTTransfer:
				if e.MinAmount == "" {
					return nil, fmt.Errorf("category %s event %s: min_amount is required", category, kind)
				}
				if kind == KindUSDTTransfer {
					e.minimum, err = ParseUSDTToRaw(e.MinAmount)
				} else {
					e.minimum, err = ParseTRXToSun(e.MinAmount)
				}
			default:
				if e.MinAmount != "" {
					err = errors.New("min_amount is only valid for TRX/USDT transfers")
				}
			}
			if err != nil {
				return nil, fmt.Errorf("category %s event %s: %w", category, kind, err)
			}
			p.Events[kind] = e
		}
	}
	return policies, nil
}

// Only owner-initiated operations enter the generic path. Token logs and
// internal transfers keep their actual asset owner and their specific rules.
func policyEvent(a Activity) string {
	if a.Operation != "" {
		return a.Operation
	}
	if a.Kind != KindActive {
		return a.Kind
	}
	switch a.ContractType {
	case "DelegateResourceContract":
		return "delegate_resource"
	case "UnDelegateResourceContract":
		return "undelegate_resource"
	case "FreezeBalanceContract", "FreezeBalanceV2Contract":
		return "stake"
	case "UnfreezeBalanceContract", "UnfreezeBalanceV2Contract":
		return "unstake"
	case "VoteWitnessContract", "VoteAssetContract":
		return "vote"
	case "TriggerSmartContract", "CreateSmartContract":
		return "contract_call"
	case "TransferContract":
		return KindTRXTransfer
	case "AccountPermissionUpdateContract":
		return KindPermissionUpdate
	default:
		return "other_transactions"
	}
}

func policyOwnerActivity(tx Transaction, c Contract, ci int, b *Block, entry WatchEntry, usdt string) (Activity, bool) {
	var v struct {
		Owner           string          `json:"owner_address"`
		Receiver        string          `json:"receiver_address"`
		Resource        json.RawMessage `json:"resource"`
		Balance         jsonInt64       `json:"balance"`
		FrozenBalance   jsonInt64       `json:"frozen_balance"`
		UnfreezeBalance jsonInt64       `json:"unfreeze_balance"`
	}
	if json.Unmarshal(c.Parameter.Value, &v) != nil || toBase58(v.Owner) != entry.Address {
		return Activity{}, false
	}
	a := Activity{Key: fmt.Sprintf("%s:operation:%d:%s", tx.TxID, ci, b.BlockID), TxID: tx.TxID,
		BlockNum: b.Number(), BlockHash: b.BlockID, BlockTimeMS: b.TimestampMS(),
		Owner: entry.Address, Kind: KindActive, ContractType: ContractTypeName(c), Result: tx.Result(), Source: "scan"}
	// These operations have their own authoritative extraction paths. Never
	// bypass their switches or thresholds through a generic owner alert.
	if a.ContractType == "AccountPermissionUpdateContract" {
		return a, false
	}
	if a.ContractType == "TransferContract" {
		var transfer transferValue
		if json.Unmarshal(c.Parameter.Value, &transfer) != nil || transfer.Amount != 0 {
			return a, false
		}
		a.Operation = "other_transactions"
		a.Note = "零金额转账请求（不代表正额资金转出）"
	}
	if a.ContractType == "TriggerSmartContract" || a.ContractType == "CreateSmartContract" {
		var call callValue
		if json.Unmarshal(c.Parameter.Value, &call) != nil {
			return a, false
		}
		if call.CallValue > 0 || call.NewContract.CallValue > 0 {
			return a, false
		}
		data := strings.ToLower(trimHexPrefix(call.Data))
		if toBase58(call.ContractAddress) == usdt && len(data) >= 8 {
			kind := ""
			switch data[:8] {
			case "a9059cbb", "23b872dd":
				kind = KindUSDTTransfer
			case "095ea7b3":
				kind = KindApproval
			}
			if kind != "" && !entry.Policy.Events[kind].Enabled {
				return a, false
			}
		}
		a.To = toBase58(call.ContractAddress)
	}
	if v.Receiver != "" {
		a.To = toBase58(v.Receiver)
	}
	if len(v.Resource) > 0 {
		a.Note = "资源类型 " + string(v.Resource)
	}
	// Resource balances are locked/delegated principal, never liquid outflow.
	amount := int64(v.Balance)
	if v.FrozenBalance != 0 {
		amount = int64(v.FrozenBalance)
	}
	if v.UnfreezeBalance != 0 {
		amount = int64(v.UnfreezeBalance)
	}
	if amount > 0 {
		a.Note += " 质押/委托本金 " + formatTRX(amount) + " TRX"
	}
	return a, true
}

func (p *MonitoringPolicy) monitorsOwnerOperations() bool {
	for kind, e := range p.Events {
		if kind != KindTRXTransfer && kind != KindUSDTTransfer && kind != KindPermissionUpdate && kind != KindApproval && e.Enabled {
			return true
		}
	}
	return false
}

func (p *MonitoringPolicy) matches(a Activity) bool {
	e := p.Events[policyEvent(a)]
	if !e.Enabled || (!p.NotifyFailed && a.Result != "SUCCESS") {
		return false
	}
	switch policyEvent(a) {
	case KindTRXTransfer:
		// A zero-value owner transaction can still be activity of a dormant
		// account, but it is never represented as a positive transfer.
		return a.AmountSun > 0 && a.AmountSun >= e.minimum
	case KindUSDTTransfer:
		return a.AmountUSDT > 0 && a.AmountUSDT >= e.minimum
	default:
		return true
	}
}

func policyRule(a Activity, entry WatchEntry) string {
	kind := policyEvent(a)
	e := entry.Policy.Events[kind]
	switch kind {
	case KindTRXTransfer, KindUSDTTransfer:
		unit, amount := "TRX", formatTRX(e.minimum)
		if kind == KindUSDTTransfer {
			unit, amount = "USDT", formatUSDT(e.minimum)
		}
		if e.minimum == 0 {
			return "任何正额 " + unit + " 转出均告警"
		}
		return "单笔 " + unit + " 转出 ≥ " + amount + " " + unit
	default:
		return operationNames[kind] + "监控已开启（不设金额门槛）"
	}
}

// policyText renders the single Slack template shared by all categories. Only
// the address label and the alert type change with the event; the category is
// shown as an informational line. Returns the message and its context lines.
func policyText(a Activity, entry WatchEntry, snap accountSnapshot) (string, string) {
	kind := policyEvent(a)
	typeName := operationNames[kind]
	status := "（已打包，未固化）"
	if activityFailed(a) {
		if kind == KindTRXTransfer || kind == KindUSDTTransfer {
			typeName += "尝试"
		}
		status = "（执行失败，未生效）"
	} else if a.Result == "" {
		status = "（执行结果待核实）"
	}
	label := entry.Label
	if label == "" {
		label = defaultLabel
	}
	context := fmt.Sprintf("> 地址标签: %s\n> 账户分类: %s\n> 告警类型: %s\n> 命中规则: %s\n",
		label, entry.Policy.Name, typeName, policyRule(a, entry))
	text := fmt.Sprintf("⚠️ *【%s】%s%s*\n%s%s", label, typeName, status, context, formatFacts(a, snap))
	return text, context
}
