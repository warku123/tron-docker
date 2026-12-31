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
)

var ErrBlockNotFound = errors.New("block not found")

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

func ContractTypeName(c Contract) string {
	if c.Type != "" {
		return c.Type
	}
	if idx := strings.LastIndex(c.Parameter.TypeURL, "."); idx >= 0 {
		return c.Parameter.TypeURL[idx+1:]
	}
	return ""
}

type Log struct {
	Address string   `json:"address"`
	Topics  []string `json:"topics"`
	Data    string   `json:"data"`
}

// jsonInt64 accepts both JSON numbers and quoted numbers because java-tron
// serializes int64 fields both ways depending on the endpoint.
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

type TransactionReceipt struct {
	Result string `json:"result"`
}

type TransactionInfo struct {
	ID             string             `json:"id"`
	BlockNumber    jsonInt64          `json:"blockNumber"`
	BlockTimeStamp jsonInt64          `json:"blockTimeStamp"`
	Log            []Log              `json:"log"`
	Receipt        TransactionReceipt `json:"receipt"`
}

func (i *TransactionInfo) executionResult() string {
	if i.Receipt.Result != "" {
		return i.Receipt.Result
	}
	return ""
}

type nodeInfo struct {
	SolidityBlock string `json:"solidityBlock"`
	Block         string `json:"block"`
}

type TRONClient struct {
	baseURL string
	http    *http.Client
}

func NewTRONClient(baseURL string, timeout time.Duration) *TRONClient {
	// Keep idle connections warm across concurrent waves (default transport
	// only keeps 2 idle per host, causing TCP churn under concurrency) and cap
	// total connections to the node so we never overload it.
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 32
	tr.MaxIdleConnsPerHost = 16
	tr.MaxConnsPerHost = 32
	return &TRONClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    &http.Client{Timeout: timeout, Transport: tr},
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

// SolidityHead returns the current solidified block number and block ID from
// the FullNode's standard HTTP port, so a separate Solidity HTTP port is not
// required.
func (c *TRONClient) SolidityHead(ctx context.Context) (int64, string, error) {
	var info nodeInfo
	if err := c.post(ctx, "/wallet/getnodeinfo", struct{}{}, &info); err != nil {
		return 0, "", err
	}
	return parseSolidityBlockRef(info.SolidityBlock)
}

func parseSolidityBlockRef(raw string) (int64, string, error) {
	parts := strings.Split(raw, ",")
	if len(parts) != 2 {
		return 0, "", fmt.Errorf("unexpected solidityBlock format %q", raw)
	}
	left, right := strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])
	if !strings.HasPrefix(left, "Num:") || !strings.HasPrefix(right, "ID:") {
		return 0, "", fmt.Errorf("unexpected solidityBlock format %q", raw)
	}
	num, err := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(left, "Num:")), 10, 64)
	if err != nil || num <= 0 {
		return 0, "", fmt.Errorf("invalid solidityBlock number in %q", raw)
	}
	id := strings.TrimSpace(strings.TrimPrefix(right, "ID:"))
	b, err := hex.DecodeString(id)
	if err != nil || len(b) != 32 {
		return 0, "", fmt.Errorf("invalid solidityBlock hash in %q", raw)
	}
	return num, strings.ToLower(id), nil
}

func (c *TRONClient) NowBlock(ctx context.Context) (*Block, error) {
	var block Block
	if err := c.post(ctx, "/wallet/getnowblock", struct{}{}, &block); err != nil {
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
		Num    int64 `json:"num"`
		Detail bool  `json:"detail"`
	}{Num: num, Detail: true}
	if err := c.post(ctx, "/wallet/getblockbynum", req, &block); err != nil {
		return nil, err
	}
	if block.BlockID == "" || block.Number() != num {
		return nil, ErrBlockNotFound
	}
	return &block, nil
}

func (c *TRONClient) TransactionInfoByBlockNum(ctx context.Context, num int64) ([]TransactionInfo, error) {
	body, err := json.Marshal(struct {
		Num int64 `json:"num"`
	}{Num: num})
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/wallet/gettransactioninfobyblocknum", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("gettransactioninfobyblocknum: HTTP %d: %s", resp.StatusCode, truncate(string(data), 200))
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		// java-tron answers "{}" when no receipts are available, or a JSON
		// error object (e.g. lite-fullnode history restriction).
		if bytes.Equal(trimmed, []byte("{}")) {
			return nil, nil
		}
		return nil, fmt.Errorf("gettransactioninfobyblocknum: unexpected response: %s", truncate(string(trimmed), 200))
	}
	var infos []TransactionInfo
	if err := json.Unmarshal(data, &infos); err != nil {
		return nil, fmt.Errorf("gettransactioninfobyblocknum: decode response: %w", err)
	}
	return infos, nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
