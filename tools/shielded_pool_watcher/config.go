package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultPoolAddress  = "TQEuSEVRk1GtfExm5q9T8a1w84GvgQJ13V"
	DefaultUSDTContract = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
)

// DecimalUSDT holds a USDT amount in micro-USDT (six decimal places) and
// unmarshals JSON strings or plain JSON numbers without float arithmetic.
type DecimalUSDT int64

func (d *DecimalUSDT) UnmarshalJSON(raw []byte) error {
	s := strings.TrimSpace(string(raw))
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		var str string
		if err := json.Unmarshal(raw, &str); err != nil {
			return err
		}
		s = str
	}
	v, err := ParseDecimal6(s)
	if err != nil {
		return err
	}
	*d = DecimalUSDT(v)
	return nil
}

func (d DecimalUSDT) MarshalJSON() ([]byte, error) {
	return json.Marshal(strconv.FormatInt(int64(d), 10))
}

type NodeConfig struct {
	URL                 string `json:"url"`
	PollIntervalSeconds int    `json:"poll_interval_seconds"`
	TimeoutSeconds      int    `json:"timeout_seconds"`
	SolidifiedOnly      *bool  `json:"solidified_only"`
	StartBlock          int64  `json:"start_block"`
	BatchSize           int    `json:"batch_size"`
	Concurrency         int    `json:"concurrency"`
}

type PoolConfig struct {
	Name         string `json:"name"`
	Address      string `json:"address"`
	USDTContract string `json:"usdt_contract"`
}

type WindowRuleConfig struct {
	Enabled      *bool       `json:"enabled"`
	WarningUSDT  DecimalUSDT `json:"warning_usdt"`
	CriticalUSDT DecimalUSDT `json:"critical_usdt"`
}

func (r WindowRuleConfig) IsEnabled() bool {
	return r.Enabled == nil || *r.Enabled
}

type MonitorConfig struct {
	Timezone string           `json:"timezone"`
	Hourly   WindowRuleConfig `json:"hourly"`
	Daily    WindowRuleConfig `json:"daily"`
}

type SlackConfig struct {
	WebhookURL     string `json:"webhook_url"`
	TimeoutSeconds int    `json:"timeout_seconds"`
}

type Config struct {
	Node     NodeConfig    `json:"node"`
	Pool     PoolConfig    `json:"pool"`
	Monitor  MonitorConfig `json:"monitor"`
	Slack    SlackConfig   `json:"slack"`
	StateDir string        `json:"state_dir"`
	LogDir   string        `json:"log_dir"`
}

func LoadConfig(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	cfg := &Config{}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(cfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	if err := ensureEOF(dec); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("invalid config %s: %w", path, err)
	}
	return cfg, nil
}

func ensureEOF(dec *json.Decoder) error {
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("unexpected trailing JSON value")
		}
		return err
	}
	return nil
}

func (c *Config) applyDefaults() {
	if c.Node.URL == "" {
		c.Node.URL = "http://127.0.0.1:8090"
	}
	if c.Node.PollIntervalSeconds == 0 {
		c.Node.PollIntervalSeconds = 15
	}
	if c.Node.TimeoutSeconds == 0 {
		c.Node.TimeoutSeconds = 20
	}
	if c.Node.BatchSize == 0 {
		c.Node.BatchSize = 50
	}
	if c.Node.Concurrency == 0 {
		c.Node.Concurrency = 4
	}
	if c.Pool.Name == "" {
		c.Pool.Name = "ShieldedUSDT"
	}
	if c.Pool.USDTContract == "" {
		c.Pool.USDTContract = DefaultUSDTContract
	}
	if c.Monitor.Timezone == "" {
		c.Monitor.Timezone = "Asia/Shanghai"
	}
	if c.Slack.TimeoutSeconds == 0 {
		c.Slack.TimeoutSeconds = 10
	}
	if c.StateDir == "" {
		c.StateDir = "data"
	}
	if c.LogDir == "" {
		c.LogDir = "logs"
	}
}

func (c *Config) validate() error {
	if err := validateHTTPURL("node.url", c.Node.URL); err != nil {
		return err
	}
	if c.Node.PollIntervalSeconds < 1 || c.Node.PollIntervalSeconds > 300 {
		return errors.New("node.poll_interval_seconds must be between 1 and 300")
	}
	if c.Node.TimeoutSeconds < 1 || c.Node.TimeoutSeconds > 120 {
		return errors.New("node.timeout_seconds must be between 1 and 120")
	}
	if c.Node.BatchSize < 1 || c.Node.BatchSize > 200 {
		return errors.New("node.batch_size must be between 1 and 200")
	}
	if c.Node.Concurrency < 1 || c.Node.Concurrency > 32 {
		return errors.New("node.concurrency must be between 1 and 32")
	}
	if c.Node.StartBlock < 0 {
		return errors.New("node.start_block must be 0 (next full period) or a positive block number")
	}
	if strings.TrimSpace(c.Pool.Address) == "" {
		return errors.New("pool.address is required")
	}
	if err := ValidateAddress(c.Pool.Address); err != nil {
		return fmt.Errorf("pool.address: %w", err)
	}
	if err := ValidateAddress(c.Pool.USDTContract); err != nil {
		return fmt.Errorf("pool.usdt_contract: %w", err)
	}
	if _, err := time.LoadLocation(c.Monitor.Timezone); err != nil {
		return fmt.Errorf("monitor.timezone %q: %w", c.Monitor.Timezone, err)
	}
	if err := validateWindowRule("monitor.hourly", c.Monitor.Hourly); err != nil {
		return err
	}
	if err := validateWindowRule("monitor.daily", c.Monitor.Daily); err != nil {
		return err
	}
	if strings.TrimSpace(c.Slack.WebhookURL) == "" {
		return errors.New("slack.webhook_url is required")
	}
	if err := validateHTTPURL("slack.webhook_url", c.Slack.WebhookURL); err != nil {
		return err
	}
	if c.Slack.TimeoutSeconds < 1 || c.Slack.TimeoutSeconds > 120 {
		return errors.New("slack.timeout_seconds must be between 1 and 120")
	}
	return nil
}

func validateWindowRule(name string, r WindowRuleConfig) error {
	w, c := int64(r.WarningUSDT), int64(r.CriticalUSDT)
	if w < 0 || c < 0 {
		return fmt.Errorf("%s thresholds must not be negative", name)
	}
	if !r.IsEnabled() {
		return nil
	}
	if w <= 0 || c <= w {
		return fmt.Errorf("%s requires 0 < warning_usdt < critical_usdt", name)
	}
	return nil
}

func validateHTTPURL(field, raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		// url.Error includes the full raw URL (and therefore webhook tokens in
		// its path). Only report the inner cause or a generic message.
		var urlErr *url.Error
		if errors.As(err, &urlErr) && urlErr.Err != nil {
			return fmt.Errorf("%s: invalid URL: %v", field, urlErr.Err)
		}
		return fmt.Errorf("%s: invalid URL format", field)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("%s must be an http(s) URL", field)
	}
	if u.Host == "" {
		return fmt.Errorf("%s must include a host", field)
	}
	return nil
}

func (c *Config) PollInterval() time.Duration {
	return time.Duration(c.Node.PollIntervalSeconds) * time.Second
}

func (c *Config) NodeTimeout() time.Duration {
	return time.Duration(c.Node.TimeoutSeconds) * time.Second
}

func (c *Config) WebhookTimeout() time.Duration {
	return time.Duration(c.Slack.TimeoutSeconds) * time.Second
}

func (c *Config) IsSolidifiedOnly() bool {
	return c.Node.SolidifiedOnly == nil || *c.Node.SolidifiedOnly
}

// ConfigFingerprint identifies settings whose change cannot be applied in
// place to accumulated windows. Threshold edits deliberately do not change it.
func (c *Config) ConfigFingerprint() string {
	return fmt.Sprintf("%s|%s|%s", c.Pool.Address, c.Pool.USDTContract, c.Monitor.Timezone)
}

func (c *Config) Location() *time.Location {
	loc, err := time.LoadLocation(c.Monitor.Timezone)
	if err != nil {
		return time.FixedZone(c.Monitor.Timezone, 8*3600)
	}
	return loc
}

// ParseDecimal6 converts a decimal amount with at most six decimal places into
// its smallest unit without floating point arithmetic.
func ParseDecimal6(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("empty amount")
	}
	if strings.HasPrefix(s, "-") || strings.HasPrefix(s, "+") {
		return 0, errors.New("amount must not be negative or signed")
	}
	parts := strings.Split(s, ".")
	if len(parts) > 2 {
		return 0, fmt.Errorf("invalid amount %q", raw)
	}
	whole := parts[0]
	if whole == "" || !isDigits(whole) {
		return 0, fmt.Errorf("invalid amount %q (use plain decimal notation)", raw)
	}
	frac := "000000"
	if len(parts) == 2 {
		frac = parts[1]
		if frac == "" || !isDigits(frac) {
			return 0, fmt.Errorf("invalid amount %q", raw)
		}
		if len(frac) > 6 {
			return 0, fmt.Errorf("amount %q has more than six decimal places", raw)
		}
		frac += strings.Repeat("0", 6-len(frac))
	}
	combined := strings.TrimLeft(whole+frac, "0")
	if combined == "" {
		return 0, nil
	}
	if len(combined) > 18 {
		return 0, fmt.Errorf("amount %q overflows int64 smallest units", raw)
	}
	value, err := strconv.ParseInt(combined, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("amount %q overflows int64 smallest units", raw)
	}
	return value, nil
}

func isDigits(s string) bool {
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return s != ""
}
