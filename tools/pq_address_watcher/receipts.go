package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/big"
	"strings"
	"time"
)

// ReceiptSource is the receipt part of the FullNode HTTP API. Receipts are
// scanned separately from block bodies so a missing receipt cannot block TRX or
// permission alerts.
type ReceiptSource interface {
	BlockByNum(ctx context.Context, num int64) (*Block, error)
	TransactionInfoByBlockNum(ctx context.Context, num int64) ([]TransactionInfo, error)
}

// blockHasContractCalls reports whether a block can contain TRC20 logs or
// internal value transfers. Pure TRX blocks need no receipt request.
func blockHasContractCalls(b *Block) bool {
	for _, tx := range b.Transactions {
		for _, c := range tx.RawData.Contract {
			switch ContractTypeName(c) {
			case "TriggerSmartContract", "CreateSmartContract":
				return true
			}
		}
	}
	return false
}

// receiptsByTxID indexes receipts by transaction id. If the node omits ids but
// returns one receipt per transaction, block order is the fallback.
func receiptsByTxID(b *Block, infos []TransactionInfo) map[string]*TransactionInfo {
	byID := make(map[string]*TransactionInfo, len(infos))
	for i := range infos {
		if infos[i].BlockNumber != 0 && infos[i].BlockNumber != b.Number() {
			continue
		}
		if infos[i].ID != "" {
			byID[infos[i].ID] = &infos[i]
		}
	}
	if len(infos) == len(b.Transactions) {
		for i, tx := range b.Transactions {
			if _, ok := byID[tx.TxID]; ok {
				continue
			}
			if infos[i].ID == "" && (infos[i].BlockNumber == 0 || infos[i].BlockNumber == b.Number()) {
				byID[tx.TxID] = &infos[i]
			}
		}
	}
	return byID
}

// receiptActivities decodes every receipt in the block. USDT is matched on the
// log's actual sender, not on the transaction owner, so a transferFrom debit of
// a watched account is reported even when a third party initiated it.
func receiptActivities(b *Block, byID map[string]*TransactionInfo, wl *Watchlist, contract string) []Activity {
	var out []Activity
	contractHex, _ := Base58ToHexAddress(contract)
	for _, tx := range b.Transactions {
		info := byID[tx.TxID]
		if info == nil {
			continue
		}
		// A mismatched receipt must not be attributed to this block.
		if info.BlockNumber != 0 && info.BlockNumber != b.Number() {
			continue
		}
		initiator, _ := transactionOwner(tx)
		for li, lg := range info.Log {
			a, ok := usdtActivityFromLog(tx, lg, li, b, contract)
			if !ok {
				continue
			}
			if _, watched := wl.Lookup(a.Owner); !watched {
				continue
			}
			a.Initiator = initiator
			a.ApprovalDebit = a.Kind == KindUSDTTransfer && isApprovalDebit(tx, contractHex, a.Owner)
			out = append(out, a)
		}
		out = append(out, internalTRXActivities(tx, info, b, wl, initiator)...)
	}
	return out
}

// isApprovalDebit reports whether the transaction directly calls the USDT
// contract with transferFrom(from, ...). Only then can the alert state that the
// debit used a historical approval; a log emitted by another contract is not
// enough to tell approval from a contract-initiated transfer.
func isApprovalDebit(tx Transaction, contractHex, from string) bool {
	if contractHex == "" || from == "" {
		return false
	}
	for _, c := range tx.RawData.Contract {
		if ContractTypeName(c) != "TriggerSmartContract" {
			continue
		}
		var v callValue
		if err := json.Unmarshal(c.Parameter.Value, &v); err != nil {
			continue
		}
		if !strings.EqualFold(trimHexPrefix(v.ContractAddress), trimHexPrefix(contractHex)) {
			continue
		}
		data := trimHexPrefix(v.Data)
		if len(data) < 200 || !strings.EqualFold(data[:8], "23b872dd") {
			continue
		}
		decoded, err := TopicAddressToBase58(data[8:72])
		if err == nil && decoded == from {
			return true
		}
	}
	return false
}

const usdtApprovalTopic = "8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925"

func allowanceText(data string) string {
	data = trimHexPrefix(data)
	if len(data) != 64 {
		return ""
	}
	n, ok := new(big.Int).SetString(data, 16)
	if !ok || n.Sign() < 0 || strings.ContainsAny(data, "+-") {
		return ""
	}
	if n.Sign() == 0 {
		return "0 USDT（撤销）"
	}
	if strings.EqualFold(data, strings.Repeat("f", 64)) {
		return "无限额度（uint256 最大值）"
	}
	if n.IsInt64() {
		return formatUSDT(n.Int64()) + " USDT"
	}
	raw := n.String()
	return raw[:len(raw)-6] + "." + raw[len(raw)-6:] + " USDT"
}

func usdtActivityFromLog(tx Transaction, lg Log, index int, b *Block, contract string) (Activity, bool) {
	logContract, err := LogAddressToBase58(lg.Address)
	if err != nil || logContract != contract {
		return Activity{}, false
	}
	if len(lg.Topics) != 3 || (tx.Result() != "" && tx.Result() != "SUCCESS") {
		return Activity{}, false
	}
	topic := trimHexPrefix(lg.Topics[0])
	approval := strings.EqualFold(topic, usdtApprovalTopic)
	if !approval && !strings.EqualFold(topic, usdtTransferTopic) {
		return Activity{}, false
	}
	from, err := TopicAddressToBase58(lg.Topics[1])
	if err != nil {
		return Activity{}, false
	}
	to, err := TopicAddressToBase58(lg.Topics[2])
	if err != nil {
		return Activity{}, false
	}
	a := Activity{
		Key:          fmt.Sprintf("%s:usdt:%d:%s", tx.TxID, index, b.BlockID),
		TxID:         tx.TxID,
		BlockNum:     b.Number(),
		BlockHash:    b.BlockID,
		BlockTimeMS:  b.TimestampMS(),
		Owner:        from,
		To:           to,
		ContractType: "TriggerSmartContract",
		Kind:         KindUSDTTransfer,
		Result:       tx.Result(),
		Source:       "scan",
	}
	if approval {
		a.Kind = KindApproval
		a.Allowance = allowanceText(lg.Data)
		return a, a.Allowance != ""
	}
	a.AmountUSDT, err = parseHexAmount(lg.Data)
	return a, err == nil && a.AmountUSDT > 0
}

// A reverted direct call has no Transfer log. Calldata is evidence of an
// attempt only and must never be used to assert that a debit succeeded.
func requestedUSDT(b *Block, wl *Watchlist, contract string, failedOnly bool) []Activity {
	contractHex, err := Base58ToHexAddress(contract)
	if err != nil {
		return nil
	}
	var out []Activity
	for _, tx := range b.Transactions {
		if failedOnly && (tx.Result() == "" || tx.Result() == "SUCCESS") {
			continue
		}
		for ci, c := range tx.RawData.Contract {
			if ContractTypeName(c) != "TriggerSmartContract" {
				continue
			}
			var v callValue
			if json.Unmarshal(c.Parameter.Value, &v) != nil || !strings.EqualFold(trimHexPrefix(v.ContractAddress), contractHex) {
				continue
			}
			data := trimHexPrefix(v.Data)
			if len(data) < 136 {
				continue
			}
			from := toBase58(v.OwnerAddress)
			if from == "" {
				continue
			}
			initiator := from
			words := data[8:]
			switch strings.ToLower(data[:8]) {
			case "a9059cbb":
			case "23b872dd":
				if len(words) < 192 {
					continue
				}
				from, err = TopicAddressToBase58(words[:64])
				if err != nil {
					continue
				}
				words = words[64:]
			default:
				continue
			}
			if _, ok := wl.Lookup(from); !ok {
				continue
			}
			to, err := TopicAddressToBase58(words[:64])
			if err != nil {
				continue
			}
			amount, err := parseHexAmount(words[64:128])
			if err != nil || amount <= 0 {
				continue
			}
			out = append(out, Activity{
				Key: fmt.Sprintf("%s:attempt:%d:%s", tx.TxID, ci, b.BlockID), TxID: tx.TxID,
				BlockNum: b.Number(), BlockHash: b.BlockID, BlockTimeMS: b.TimestampMS(),
				Owner: from, Initiator: initiator, To: to, ContractType: ContractTypeName(c),
				Kind: KindUSDTTransfer, AmountUSDT: amount, Result: tx.Result(), Source: "scan",
				Note: "按调用参数识别转出请求",
			})
		}
	}
	return out
}

func inferredUSDTTransfers(b *Block, wl *Watchlist, contract string) []string {
	var out []string
	for _, a := range requestedUSDT(b, wl, contract, false) {
		out = append(out, fmt.Sprintf("%s: %s → %s %s USDT（按参数推断，结果 %s）", shortHash(a.TxID), a.Owner, a.To, formatUSDT(a.AmountUSDT), orUnknown(a.Result)))
	}
	return out
}

// internalTRXActivities extracts transfers made while a contract executed. The node only returns these when it stores internal
// transactions (vm.saveInternalTx); the alert says so through its coverage
// documentation. Rejected internal calls are not transfers and are skipped.
func internalTRXActivities(tx Transaction, info *TransactionInfo, b *Block, wl *Watchlist, initiator string) []Activity {
	var out []Activity
	for i, it := range info.InternalTransactions {
		if it.Rejected {
			continue
		}
		var sum int64
		for _, cv := range it.CallValueInfo {
			if cv.TokenID != "" {
				continue
			}
			sum += int64(cv.CallValue)
		}
		if sum <= 0 {
			continue
		}
		caller, err := LogAddressToBase58(it.CallerAddress)
		if err != nil {
			continue
		}
		if _, watched := wl.Lookup(caller); !watched {
			continue
		}
		to, _ := LogAddressToBase58(it.TransferToAddress)
		out = append(out, Activity{
			Key:          fmt.Sprintf("%s:it:%d:%s", tx.TxID, i, b.BlockID),
			TxID:         tx.TxID,
			BlockNum:     b.Number(),
			BlockHash:    b.BlockID,
			BlockTimeMS:  b.TimestampMS(),
			Owner:        caller,
			Initiator:    initiator,
			To:           to,
			ContractType: "TriggerSmartContract",
			Kind:         KindTRXTransfer,
			AmountSun:    sum,
			Result:       tx.Result(),
			Note:         "内部转账（合约执行期间）",
			Source:       "scan",
		})
	}
	return out
}

// ReceiptWorker retries blocks whose receipts could not be read during the
// block scan. It keeps retrying in the background; if a block stays unreadable
// it records a local coverage-gap notice so silence is never mistaken for no
// activity. These notices are not sent to the webhook.
type ReceiptWorker struct {
	cfg     *Config
	src     ReceiptSource
	wl      *Watchlist
	store   *Store
	pipe    *Pipeline
	log     *log.Logger
	lastGap time.Time
}

const (
	receiptGapAfterAttempts = 3
	// Gap alerts are rate limited: a node that cannot store receipts at all
	// would otherwise produce one alert per block. The backlog stays visible in
	// the health check even when an individual gap notice is skipped.
	receiptGapMinInterval = 10 * time.Minute
)

func NewReceiptWorker(cfg *Config, src ReceiptSource, wl *Watchlist, store *Store, pipe *Pipeline, logger *log.Logger) *ReceiptWorker {
	return &ReceiptWorker{cfg: cfg, src: src, wl: wl, store: store, pipe: pipe, log: logger}
}

func (w *ReceiptWorker) Run(ctx context.Context) {
	for ctx.Err() == nil {
		for _, task := range w.store.DueReceiptTasks(time.Now().Unix(), 10) {
			if ctx.Err() != nil {
				return
			}
			w.process(ctx, task)
		}
		sleepContext(ctx, 2*time.Second)
	}
}

func (w *ReceiptWorker) process(ctx context.Context, task ReceiptTask) {
	reqCtx, cancel := context.WithTimeout(ctx, w.cfg.NodeTimeout())
	defer cancel()

	block, err := w.src.BlockByNum(reqCtx, task.BlockNum)
	if err != nil {
		w.log.Printf("receipt retry: cannot fetch block %d: %v", task.BlockNum, err)
		w.fail(task, err)
		return
	}
	if task.BlockHash != "" && block.BlockID != task.BlockHash {
		// The height was replaced by a fork. The scanner reconciles alerts; this
		// receipt task no longer describes a canonical block.
		w.log.Printf("receipt retry: block %d hash changed (%s -> %s), dropping task",
			task.BlockNum, shortHash(task.BlockHash), shortHash(block.BlockID))
		w.store.CompleteReceiptTask(task.BlockNum, task.BlockHash, false)
		return
	}

	infos, err := w.src.TransactionInfoByBlockNum(reqCtx, task.BlockNum)
	if err != nil {
		w.log.Printf("receipt retry: block %d receipts unavailable: %v", task.BlockNum, err)
		w.fail(task, err)
		return
	}
	byID := receiptsByTxID(block, infos)
	missing := 0
	for _, tx := range block.Transactions {
		if _, ok := byID[tx.TxID]; !ok {
			missing++
		}
	}
	activities := receiptActivities(block, byID, w.wl, w.cfg.USDTContract)
	if len(activities) > 0 {
		// Re-check the height after reading receipts: a fork switch can make the
		// response belong to another block with the same number.
		verifyCtx, verifyCancel := context.WithTimeout(ctx, w.cfg.NodeTimeout())
		current, verifyErr := w.src.BlockByNum(verifyCtx, task.BlockNum)
		verifyCancel()
		if verifyErr != nil {
			w.log.Printf("receipt retry: cannot re-read block %d after receipts: %v", task.BlockNum, verifyErr)
			w.fail(task, verifyErr)
			return
		}
		if current.BlockID != block.BlockID {
			if task.BlockHash == "" {
				w.fail(task, fmt.Errorf("canonical block changed during range retry"))
				return
			}
			w.log.Printf("receipt retry: block %d changed while receipts were read, dropping task",
				task.BlockNum)
			w.store.CompleteReceiptTask(task.BlockNum, task.BlockHash, false)
			return
		}
	}
	for _, a := range activities {
		if err := w.pipe.Handle(a); err != nil {
			w.log.Printf("receipt retry: persist alert for block %d failed: %v", task.BlockNum, err)
			w.fail(task, err)
			return
		}
	}
	if missing > 0 {
		w.log.Printf("receipt retry: block %d still missing %d of %d receipts",
			task.BlockNum, missing, len(block.Transactions))
		w.fail(task, fmt.Errorf("%d receipts missing", missing))
		return
	}
	w.store.CompleteReceiptTask(task.BlockNum, task.BlockHash, false)
}

func (w *ReceiptWorker) fail(task ReceiptTask, cause error) {
	if task.Attempts+1 >= receiptGapAfterAttempts && time.Since(w.lastGap) >= receiptGapMinInterval {
		w.lastGap = time.Now()
		txids, inferred := w.gapDetails(task.BlockNum)
		if err := w.pipe.EnqueueGap(task.BlockNum, task.BlockHash, txids, inferred, cause.Error()); err != nil {
			w.log.Printf("receipt retry: cannot record coverage gap for block %d: %v", task.BlockNum, err)
		}
	}
	w.store.CompleteReceiptTask(task.BlockNum, task.BlockHash, true)
}

// gapDetails lists watched contract calls in the block and decodes any USDT
// transfer/transferFrom request so the gap alert names concrete transactions
// even before receipts are available.
func (w *ReceiptWorker) gapDetails(num int64) ([]string, []string) {
	ctx, cancel := context.WithTimeout(context.Background(), w.cfg.NodeTimeout())
	defer cancel()
	block, err := w.src.BlockByNum(ctx, num)
	if err != nil {
		return nil, nil
	}
	var txids []string
	for _, tx := range block.Transactions {
		if !txHasContractCall(tx) {
			continue
		}
		owner, ok := transactionOwner(tx)
		if !ok {
			continue
		}
		if _, watched := w.wl.Lookup(owner); watched {
			txids = append(txids, tx.TxID)
		}
	}
	return txids, inferredUSDTTransfers(block, w.wl, w.cfg.USDTContract)
}

func txHasContractCall(tx Transaction) bool {
	for _, c := range tx.RawData.Contract {
		switch ContractTypeName(c) {
		case "TriggerSmartContract", "CreateSmartContract":
			return true
		}
	}
	return false
}
