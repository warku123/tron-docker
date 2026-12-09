package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

// ErrBlockNotFound means the node does not have the requested block yet.
var ErrBlockNotFound = errors.New("block not found")

// ErrTransactionInfoNotFound means the node has no transaction info for the
// requested id yet. USDT log decoding needs it, so the block must be retried.
var ErrTransactionInfoNotFound = errors.New("transaction info not found")

// ErrAccountNotFound means the node returned no account for the address.
var ErrAccountNotFound = errors.New("account not found")

// AccountInfo is the subset of wallet/getaccount used in alert messages.
type AccountInfo struct {
	Address     string `json:"address"`
	Balance     int64  `json:"balance"`
	AccountName string `json:"account_name"`
}

// Name decodes account_name, which the HTTP API may return as plain text or as
// a hex-encoded byte string.
func (a AccountInfo) Name() string {
	raw := strings.TrimSpace(a.AccountName)
	if raw == "" {
		return ""
	}
	if decoded, err := hex.DecodeString(strings.TrimPrefix(raw, "0x")); err == nil {
		if text := strings.TrimRight(string(decoded), "\x00"); utf8.ValidString(text) {
			return text
		}
	}
	return raw
}

// Block is the subset of protocol.Block returned by wallet/getblockbynum and
// wallet/getnowblock that the watcher needs.
type Block struct {
	BlockID      string        `json:"blockID"`
	BlockHeader  BlockHeader   `json:"block_header"`
	Transactions []Transaction `json:"transactions"`
}

type BlockHeader struct {
	RawData struct {
		Number     int64  `json:"number"`
		ParentHash string `json:"parentHash"`
		Timestamp  int64  `json:"timestamp"`
	} `json:"raw_data"`
}

type Transaction struct {
	TxID    string `json:"txID"`
	Ret     []Ret  `json:"ret"`
	RawData struct {
		Timestamp int64      `json:"timestamp"`
		Contract  []Contract `json:"contract"`
	} `json:"raw_data"`
}

type Ret struct {
	ContractRet string `json:"contractRet"`
}

type Contract struct {
	Type      string    `json:"type"`
	Parameter Parameter `json:"parameter"`
}

type Parameter struct {
	Value   json.RawMessage `json:"value"`
	TypeURL string          `json:"type_url"`
}

func (b *Block) Number() int64 {
	return b.BlockHeader.RawData.Number
}

func (b *Block) ParentHash() string {
	return b.BlockHeader.RawData.ParentHash
}

func (b *Block) TimestampMS() int64 {
	return b.BlockHeader.RawData.Timestamp
}

func (tx *Transaction) Result() string {
	if len(tx.Ret) == 0 {
		return ""
	}
	return tx.Ret[0].ContractRet
}

// ContractTypeName prefers the explicit type field and falls back to the
// protobuf type URL.
func ContractTypeName(c Contract) string {
	if c.Type != "" {
		return c.Type
	}
	if idx := strings.LastIndex(c.Parameter.TypeURL, "."); idx >= 0 {
		return c.Parameter.TypeURL[idx+1:]
	}
	return ""
}

// Log is one contract log entry from wallet/gettransactioninfobyid.
type Log struct {
	Address string   `json:"address"`
	Topics  []string `json:"topics"`
	Data    string   `json:"data"`
}

// TransactionInfo is the subset of wallet/gettransactioninfobyid that the
// watcher needs to decode TRC20 Transfer events.
type TransactionInfo struct {
	ID             string `json:"id"`
	BlockNumber    int64  `json:"blockNumber"`
	BlockTimeStamp int64  `json:"blockTimeStamp"`
	Log            []Log  `json:"log"`
}

// TRONClient is a minimal FullNode HTTP client.
type TRONClient struct {
	baseURL string
	http    *http.Client
}

func NewTRONClient(baseURL string, timeout time.Duration) *TRONClient {
	return &TRONClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    &http.Client{Timeout: timeout},
	}
}

func (c *TRONClient) post(ctx context.Context, path string, req, out any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: HTTP %d: %s", path, resp.StatusCode, truncate(string(data), 200))
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("%s: decode response: %w", path, err)
	}
	return nil
}

func (c *TRONClient) NowBlock(ctx context.Context) (*Block, error) {
	var block Block
	if err := c.post(ctx, "/wallet/getnowblock", struct{}{}, &block); err != nil {
		return nil, err
	}
	if block.BlockID == "" {
		return nil, ErrBlockNotFound
	}
	return &block, nil
}

func (c *TRONClient) BlockByNum(ctx context.Context, num int64) (*Block, error) {
	var block Block
	req := struct {
		Num int64 `json:"num"`
	}{Num: num}
	if err := c.post(ctx, "/wallet/getblockbynum", req, &block); err != nil {
		return nil, err
	}
	if block.BlockID == "" {
		return nil, ErrBlockNotFound
	}
	return &block, nil
}

func (c *TRONClient) TransactionInfo(ctx context.Context, txID string) (*TransactionInfo, error) {
	var info TransactionInfo
	req := struct {
		Value string `json:"value"`
	}{Value: txID}
	if err := c.post(ctx, "/wallet/gettransactioninfobyid", req, &info); err != nil {
		return nil, err
	}
	if info.ID == "" {
		return nil, ErrTransactionInfoNotFound
	}
	return &info, nil
}

// Account returns the account name and current TRX balance. A missing account
// is reported as ErrAccountNotFound.
func (c *TRONClient) Account(ctx context.Context, addr string) (*AccountInfo, error) {
	var info AccountInfo
	req := struct {
		Address string `json:"address"`
		Visible bool   `json:"visible"`
	}{Address: addr, Visible: true}
	if err := c.post(ctx, "/wallet/getaccount", req, &info); err != nil {
		return nil, err
	}
	if info.Address == "" {
		return nil, ErrAccountNotFound
	}
	return &info, nil
}

// USDTBalance calls balanceOf(address) with a constant call. It requires a node
// with constant-call support; callers must treat an error as "unknown", not as
// a zero balance.
func (c *TRONClient) USDTBalance(ctx context.Context, owner, contract string) (int64, error) {
	ownerHex, err := Base58ToHexAddress(owner)
	if err != nil {
		return 0, err
	}
	contractHex, err := Base58ToHexAddress(contract)
	if err != nil {
		return 0, err
	}
	parameter := strings.Repeat("0", 24) + ownerHex[2:]
	req := struct {
		OwnerAddress     string `json:"owner_address"`
		ContractAddress  string `json:"contract_address"`
		FunctionSelector string `json:"function_selector"`
		Parameter        string `json:"parameter"`
		Visible          bool   `json:"visible"`
	}{
		OwnerAddress:     ownerHex,
		ContractAddress:  contractHex,
		FunctionSelector: "balanceOf(address)",
		Parameter:        parameter,
		Visible:          false,
	}
	var resp struct {
		Result struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"result"`
		ConstantResult []string `json:"constant_result"`
	}
	if err := c.post(ctx, "/wallet/triggerconstantcontract", req, &resp); err != nil {
		return 0, err
	}
	if len(resp.ConstantResult) == 0 {
		if resp.Result.Code != "" {
			return 0, fmt.Errorf("balanceOf constant call failed: %s", resp.Result.Code)
		}
		return 0, errors.New("balanceOf returned no constant result")
	}
	return parseHexAmount(resp.ConstantResult[0])
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
