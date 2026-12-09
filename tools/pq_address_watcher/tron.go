package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// ErrBlockNotFound means the node does not have the requested block yet.
var ErrBlockNotFound = errors.New("block not found")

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

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
