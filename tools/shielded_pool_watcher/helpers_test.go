package main

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

const (
	testPool  = DefaultPoolAddress
	testUSDT  = DefaultUSDTContract
	testOther = DefaultUSDTContract // valid TRON address distinct from testPool
)

func mustAddrHex(t *testing.T, base58 string) string {
	t.Helper()
	h, err := Base58ToHexAddress(base58)
	if err != nil {
		t.Fatalf("bad test address %s: %v", base58, err)
	}
	return h
}

func addrTopic(t *testing.T, base58 string) string {
	t.Helper()
	h := mustAddrHex(t, base58)
	return strings.Repeat("0", 24) + h[2:]
}

func mustBase58Hex(base58 string) string {
	h, err := Base58ToHexAddress(base58)
	if err != nil {
		panic(err)
	}
	return h
}

func makeTransferTx(t *testing.T, txID, from, to string, rawAmount int64, contractAddr string) (Transaction, TransactionInfo) {
	t.Helper()
	if contractAddr == "" {
		contractAddr = testUSDT
	}
	logHex := strings.ToLower(mustBase58Hex(contractAddr)[2:])
	lg := Log{
		Address: logHex,
		Topics:  []string{usdtTransferTopic, addrTopic(t, from), addrTopic(t, to)},
		Data:    fmt.Sprintf("%064x", rawAmount),
	}
	tx := Transaction{
		TxID: txID,
		Ret:  []Ret{{ContractRet: "SUCCESS"}},
	}
	tx.RawData.Contract = []Contract{{Type: "TriggerSmartContract"}}
	info := TransactionInfo{
		ID:      txID,
		Log:     []Log{lg},
		Receipt: TransactionReceipt{Result: "SUCCESS"},
	}
	return tx, info
}

func makeBlock(num int64, tsMS int64, parentHash string, txs []Transaction) *Block {
	b := &Block{
		BlockID:      fmt.Sprintf("%064x", num+1000),
		Transactions: txs,
	}
	b.BlockHeader.RawData.Number = num
	b.BlockHeader.RawData.Timestamp = tsMS
	b.BlockHeader.RawData.ParentHash = parentHash
	return b
}

func completeReceipts(b *Block, infos []TransactionInfo) []TransactionInfo {
	out := append([]TransactionInfo(nil), infos...)
	byID := make(map[string]int)
	for i := range out {
		byID[strings.ToLower(out[i].ID)] = i
	}
	for _, tx := range b.Transactions {
		key := strings.ToLower(tx.TxID)
		idx, ok := byID[key]
		if !ok {
			out = append(out, TransactionInfo{ID: tx.TxID, Receipt: TransactionReceipt{Result: "SUCCESS"}})
			idx = len(out) - 1
			byID[key] = idx
		}
		out[idx].BlockNumber = jsonInt64(b.Number())
		out[idx].BlockTimeStamp = jsonInt64(b.TimestampMS())
	}
	return out
}

func defaultTestConfig(t *testing.T) *Config {
	t.Helper()
	cfg, err := LoadConfig(writeTempConfig(t, validConfigJSON()))
	if err != nil {
		t.Fatal(err)
	}
	cfg.StateDir = t.TempDir()
	cfg.LogDir = t.TempDir()
	return cfg
}

func shanghaiLoc(t *testing.T) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	return loc
}
