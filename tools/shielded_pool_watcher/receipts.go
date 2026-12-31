package main

import (
	"fmt"
	"math/big"
	"strings"
)

const usdtTransferTopic = "ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

// blockHasContractCalls reports whether a block can contain TRC20 logs. Pure
// TRX transfer blocks cannot emit USDT Transfer logs and skip receipt queries.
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

// receiptsByTxID indexes receipts by lowercase transaction ID. Receipts from a
// different block or timestamp are ignored so they show up as missing. If the
// node omits ids but returns one receipt per transaction, block order is used.
func receiptsByTxID(b *Block, infos []TransactionInfo) map[string]*TransactionInfo {
	byID := make(map[string]*TransactionInfo, len(infos))
	belongs := func(info *TransactionInfo) bool {
		if info.BlockNumber != 0 && int64(info.BlockNumber) != b.Number() {
			return false
		}
		if info.BlockTimeStamp != 0 && int64(info.BlockTimeStamp) != b.TimestampMS() {
			return false
		}
		return true
	}
	for i := range infos {
		info := &infos[i]
		if !belongs(info) {
			continue
		}
		if info.ID != "" {
			byID[strings.ToLower(info.ID)] = info
		}
	}
	if len(infos) == len(b.Transactions) {
		for i, tx := range b.Transactions {
			key := strings.ToLower(tx.TxID)
			if _, ok := byID[key]; ok {
				continue
			}
			if infos[i].ID == "" && belongs(&infos[i]) {
				byID[key] = &infos[i]
			}
		}
	}
	return byID
}

// validateReceiptCoverage ensures every transaction in the block has a
// matching receipt before any window is allowed to advance past the block.
func validateReceiptCoverage(b *Block, byID map[string]*TransactionInfo) error {
	for _, tx := range b.Transactions {
		info, ok := byID[strings.ToLower(tx.TxID)]
		if !ok || info == nil {
			return fmt.Errorf("receipt missing for tx %s", tx.TxID)
		}
		if info.ID != "" && !strings.EqualFold(info.ID, tx.TxID) {
			return fmt.Errorf("receipt id %s does not match tx %s", info.ID, tx.TxID)
		}
	}
	return nil
}

func txSucceeded(tx Transaction, info *TransactionInfo) bool {
	if r := tx.Result(); r != "" && !strings.EqualFold(r, "SUCCESS") {
		return false
	}
	if info != nil {
		if r := info.executionResult(); r != "" && !strings.EqualFold(r, "SUCCESS") {
			return false
		}
	}
	return true
}

func parseHexAmount(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X")
	if s == "" {
		return 0, fmt.Errorf("empty hex amount")
	}
	if len(s) > 64 {
		return 0, fmt.Errorf("hex amount too long (%d chars)", len(s))
	}
	value, ok := new(big.Int).SetString(s, 16)
	if !ok || value.Sign() < 0 || !value.IsInt64() {
		return 0, fmt.Errorf("invalid or overflowing hex amount %q", raw)
	}
	return value.Int64(), nil
}

func trimHexPrefix(s string) string {
	return strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X")
}

// poolFlowsFromBlock extracts real USDT Transfer events involving the pool.
// Transfers into the pool are deposits; transfers out of the pool are
// withdrawals. Internal pool-to-pool transfers do not change pool balance.
func poolFlowsFromBlock(b *Block, byID map[string]*TransactionInfo, usdtContract, poolAddress string) ([]Flow, error) {
	var flows []Flow
	for _, tx := range b.Transactions {
		info := byID[strings.ToLower(tx.TxID)]
		if info == nil || !txSucceeded(tx, info) {
			continue
		}
		if info.BlockNumber != 0 && int64(info.BlockNumber) != b.Number() {
			continue
		}
		for li, lg := range info.Log {
			if len(lg.Topics) != 3 || !strings.EqualFold(trimHexPrefix(lg.Topics[0]), usdtTransferTopic) {
				continue
			}
			logContract, err := LogAddressToBase58(lg.Address)
			if err != nil || logContract != usdtContract {
				continue
			}
			from, err := TopicAddressToBase58(lg.Topics[1])
			if err != nil {
				return nil, fmt.Errorf("tx %s log %d from topic: %w", tx.TxID, li, err)
			}
			to, err := TopicAddressToBase58(lg.Topics[2])
			if err != nil {
				return nil, fmt.Errorf("tx %s log %d to topic: %w", tx.TxID, li, err)
			}
			if from != poolAddress && to != poolAddress {
				continue
			}
			if from == poolAddress && to == poolAddress {
				continue
			}
			amount, err := parseHexAmount(lg.Data)
			if err != nil {
				return nil, fmt.Errorf("tx %s log %d amount: %w", tx.TxID, li, err)
			}
			if amount == 0 {
				continue
			}
			direction := "IN"
			if from == poolAddress {
				direction = "OUT"
			}
			flows = append(flows, Flow{
				Key:         fmt.Sprintf("%s:%d", tx.TxID, li),
				TxID:        tx.TxID,
				BlockNum:    b.Number(),
				BlockHash:   b.BlockID,
				BlockTimeMS: b.TimestampMS(),
				Direction:   direction,
				Amount:      amount,
			})
		}
	}
	return flows, nil
}
