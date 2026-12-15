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
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// ErrBlockNotFound means the node does not have the requested block yet.
var ErrBlockNotFound = errors.New("block not found")

// ErrAccountNotFound means the node returned no account for the address.
var ErrAccountNotFound = errors.New("account not found")

// AccountInfo is the subset of wallet/getaccount used in alert messages.
type AccountInfo struct {
	Address     string       `json:"address"`
	AccountName string       `json:"account_name"`
	Owner       *permission  `json:"owner_permission"`
	Witness     *permission  `json:"witness_permission"`
	Actives     []permission `json:"active_permission"`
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
// wallet/getblock that the watcher needs.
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
// watcher needs to decode TRC20 Transfer events and internal TRX transfers.
type TransactionInfo struct {
	ID                   string                `json:"id"`
	BlockNumber          int64                 `json:"blockNumber"`
	BlockTimeStamp       int64                 `json:"blockTimeStamp"`
	Log                  []Log                 `json:"log"`
	InternalTransactions []InternalTransaction `json:"internal_transactions"`
}

// InternalTransaction is one value transfer made while a contract executed.
// rejected entries were rolled back and must not be reported as transfers.
type InternalTransaction struct {
	CallerAddress     string          `json:"caller_address"`
	TransferToAddress string          `json:"transferTo_address"`
	CallValueInfo     []CallValueInfo `json:"callValueInfo"`
	Rejected          bool            `json:"rejected"`
}

type CallValueInfo struct {
	CallValue jsonInt64 `json:"callValue"`
	TokenID   string    `json:"tokenId"`
}

// jsonInt64 accepts both JSON numbers and quoted numbers. java-tron has
// serialized int64 fields both ways over time.
type jsonInt64 int64

func (v *jsonInt64) UnmarshalJSON(raw []byte) error {
	s := strings.TrimSpace(string(raw))
	if s == "null" || s == "" {
		*v = 0
		return nil
	}
	s = strings.Trim(s, `"`)
	if s == "" {
		*v = 0
		return nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid int64 %q", s)
	}
	*v = jsonInt64(n)
	return nil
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
	if err := c.post(ctx, "/wallet/getblock", map[string]bool{"detail": false}, &block); err != nil {
		return nil, err
	}
	if block.BlockID == "" || block.TimestampMS() <= 0 || block.Number() <= 0 {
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
	if block.BlockID == "" || block.Number() != num {
		return nil, ErrBlockNotFound
	}
	return &block, nil
}

// Account returns the account name. A missing account is reported as
// ErrAccountNotFound. The request uses visible=false with a hex address so
// account_name is always returned as a hex byte string and Name decodes it
// deterministically. With visible=true a name such as "4142" comes back as
// plain text and could be mistaken for hex.
func (c *TRONClient) Account(ctx context.Context, addr string) (*AccountInfo, error) {
	hexAddr, err := Base58ToHexAddress(addr)
	if err != nil {
		return nil, err
	}
	var info AccountInfo
	req := struct {
		Address string `json:"address"`
		Visible bool   `json:"visible"`
	}{Address: hexAddr, Visible: false}
	if err := c.post(ctx, "/wallet/getaccount", req, &info); err != nil {
		return nil, err
	}
	if info.Address == "" {
		return nil, ErrAccountNotFound
	}
	return &info, nil
}

// TransactionInfoByBlockNum returns every receipt the node keeps for a block.
// It is one request per block, which is what makes scanning all contract calls
// affordable. Missing receipts are not an error here: the caller compares the
// result with the block's transaction list and queues a retry.
func (c *TRONClient) TransactionInfoByBlockNum(ctx context.Context, num int64) ([]TransactionInfo, error) {
	var infos []TransactionInfo
	req := struct {
		Num int64 `json:"num"`
	}{Num: num}
	if err := c.post(ctx, "/wallet/gettransactioninfobyblocknum", req, &infos); err != nil {
		return nil, err
	}
	return infos, nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
