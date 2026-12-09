package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	KindTRXTransfer      = "trx_transfer"
	KindTRC10Transfer    = "trc10_transfer"
	KindContractCall     = "contract_call"
	KindPermissionUpdate = "permission_update"
	KindOtherActivity    = "other_activity"
)

// Activity is one matched transaction contract belonging to a watched address.
type Activity struct {
	Key           string
	TxID          string
	ContractIndex int
	BlockNum      int64
	BlockHash     string
	BlockTimeMS   int64
	Owner         string
	Label         string
	To            string
	ContractType  string
	Kind          string
	AmountSun     int64
	AssetName     string
	AssetAmount   int64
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

type transferAssetValue struct {
	OwnerAddress string `json:"owner_address"`
	ToAddress    string `json:"to_address"`
	AssetName    string `json:"asset_name"`
	Amount       int64  `json:"amount"`
}

type triggerSmartContractValue struct {
	OwnerAddress    string `json:"owner_address"`
	ContractAddress string `json:"contract_address"`
	CallValue       int64  `json:"call_value"`
}

type ownerOnlyValue struct {
	OwnerAddress string `json:"owner_address"`
}

// blockActivities returns every contract in the block whose owner is on the
// watchlist. Amount thresholds are applied later, so a transaction that is
// reported once and then re-scanned keeps the same classification.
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
		a.AssetName = "TRX"
		a.To = toBase58(v.ToAddress)
	case "TransferAssetContract":
		var v transferAssetValue
		if err := json.Unmarshal(c.Parameter.Value, &v); err != nil {
			return Activity{}, false
		}
		a.Kind = KindTRC10Transfer
		a.AssetName = decodeAssetName(v.AssetName)
		a.AssetAmount = v.Amount
		a.To = toBase58(v.ToAddress)
	case "TriggerSmartContract":
		var v triggerSmartContractValue
		if err := json.Unmarshal(c.Parameter.Value, &v); err != nil {
			return Activity{}, false
		}
		a.Kind = KindContractCall
		a.AmountSun = v.CallValue
		a.To = toBase58(v.ContractAddress)
	case "CreateSmartContract":
		a.Kind = KindContractCall
	case "AccountPermissionUpdateContract":
		a.Kind = KindPermissionUpdate
	default:
		a.Kind = KindOtherActivity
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

// decodeAssetName handles the bytes field being hex-encoded in the HTTP JSON.
func decodeAssetName(raw string) string {
	if raw == "" {
		return ""
	}
	decoded, err := hex.DecodeString(strings.TrimPrefix(raw, "0x"))
	if err != nil {
		return raw
	}
	for _, b := range decoded {
		if b < 0x20 || b > 0x7e {
			return raw
		}
	}
	return string(decoded)
}

// shouldNotify applies the configured thresholds and switches.
func shouldNotify(cfg *Config, a Activity) (bool, string) {
	switch a.Kind {
	case KindTRXTransfer:
		if a.AmountSun < cfg.MinTRXSun {
			return false, "below min_trx"
		}
	case KindContractCall:
		if cfg.NotifyContractCall != nil && !*cfg.NotifyContractCall {
			return false, "contract calls disabled"
		}
	case KindPermissionUpdate, KindOtherActivity:
		if cfg.NotifyOtherActivity != nil && !*cfg.NotifyOtherActivity {
			return false, "other activity disabled"
		}
	}
	return true, ""
}

func activityAmountText(a Activity) string {
	switch a.Kind {
	case KindTRXTransfer:
		return formatTRX(a.AmountSun) + " TRX"
	case KindTRC10Transfer:
		return fmt.Sprintf("%d %s (raw units)", a.AssetAmount, a.AssetName)
	case KindContractCall:
		if a.AmountSun > 0 {
			return formatTRX(a.AmountSun) + " TRX call value"
		}
	}
	return "-"
}

func kindLabel(a Activity) string {
	switch a.Kind {
	case KindTRXTransfer:
		return "TRX transfer"
	case KindTRC10Transfer:
		return "TRC10 transfer"
	case KindContractCall:
		if a.ContractType == "CreateSmartContract" {
			return "contract deployment"
		}
		return "contract call"
	case KindPermissionUpdate:
		return "account permission update"
	default:
		if a.ContractType != "" {
			return "account activity (" + a.ContractType + ")"
		}
		return "account activity"
	}
}

func formatAlert(a Activity) string {
	var b strings.Builder
	b.WriteString(":rotating_light: *PQ candidate activity (packed, not solidified)*\n")
	fmt.Fprintf(&b, "> address: `%s`", a.Owner)
	if a.Label != "" {
		fmt.Fprintf(&b, " (%s)", a.Label)
	}
	b.WriteString("\n")
	fmt.Fprintf(&b, "> activity: %s\n", kindLabel(a))
	switch a.Kind {
	case KindTRXTransfer:
		fmt.Fprintf(&b, "> amount: %s TRX\n", formatTRX(a.AmountSun))
	case KindTRC10Transfer:
		fmt.Fprintf(&b, "> asset: %s, amount: %d (raw units)\n", a.AssetName, a.AssetAmount)
	case KindContractCall:
		if a.AmountSun > 0 {
			fmt.Fprintf(&b, "> call value: %s TRX\n", formatTRX(a.AmountSun))
		}
	}
	if a.To != "" {
		fmt.Fprintf(&b, "> counterparty: `%s`\n", a.To)
	}
	fmt.Fprintf(&b, "> tx: <https://tronscan.org/#/transaction/%s|%s>\n", a.TxID, shortHash(a.TxID))
	fmt.Fprintf(&b, "> block: %s  result: %s\n", addThousands(strconv.FormatInt(a.BlockNum, 10)), orUnknown(a.Result))
	fmt.Fprintf(&b, "> seen: %s (source: %s)\n",
		time.UnixMilli(a.BlockTimeMS).UTC().Format("2006-01-02 15:04:05 MST"), a.Source)
	return b.String()
}

// phoneAlertText is a short ASCII summary suitable for text-to-speech.
func phoneAlertText(a Activity) string {
	switch a.Kind {
	case KindTRXTransfer:
		return fmt.Sprintf("PQ ALERT: %s sent %s TRX at block %d. Tx %s.",
			a.Owner, formatTRX(a.AmountSun), a.BlockNum, a.TxID)
	case KindTRC10Transfer:
		return fmt.Sprintf("PQ ALERT: %s sent TRC10 asset %s at block %d. Tx %s.",
			a.Owner, a.AssetName, a.BlockNum, a.TxID)
	default:
		return fmt.Sprintf("PQ ALERT: %s performed %s at block %d. Tx %s.",
			a.Owner, kindLabel(a), a.BlockNum, a.TxID)
	}
}

func formatCorrection(rec NotifiedRecord) string {
	var b strings.Builder
	b.WriteString(":warning: *PQ alert correction: transaction rolled back*\n")
	fmt.Fprintf(&b, "> address: `%s`\n", rec.Owner)
	fmt.Fprintf(&b, "> tx: <https://tronscan.org/#/transaction/%s|%s>\n", rec.TxID, shortHash(rec.TxID))
	fmt.Fprintf(&b, "> original block: %s\n", addThousands(strconv.FormatInt(rec.BlockNum, 10)))
	b.WriteString("> note: the block that contained this transaction was replaced by a fork; " +
		"the original alert no longer reflects the canonical chain.\n")
	return b.String()
}

func formatCorrectionPhone(rec NotifiedRecord) string {
	return fmt.Sprintf("PQ ALERT CORRECTION: transaction %s from block %d was rolled back by a fork.",
		rec.TxID, rec.BlockNum)
}

func formatTRX(sun int64) string {
	negative := sun < 0
	if negative {
		sun = -sun
	}
	whole := sun / 1_000_000
	frac := sun % 1_000_000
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
		return "UNKNOWN"
	}
	return s
}
