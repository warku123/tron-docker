package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is loaded from a standalone JSON file. See config.example.json.
type Config struct {
	NodeHTTP            string `json:"node_http"`
	ZMQEndpoint         string `json:"zmq_endpoint"`
	WebhookURL          string `json:"webhook_url"`
	PhoneAlertURL       string `json:"phone_alert_url"`
	MinTRX              string `json:"min_trx"`
	StartBlock          int64  `json:"start_block"`
	PollIntervalSeconds int    `json:"poll_interval_seconds"`
	WebhookTimeoutSecs  int    `json:"webhook_timeout_seconds"`
	NodeTimeoutSecs     int    `json:"node_timeout_seconds"`
	NotifyContractCall  *bool  `json:"notify_contract_call"`
	NotifyOtherActivity *bool  `json:"notify_other_activity"`
	StateDir            string `json:"state_dir"`
	LogDir              string `json:"log_dir"`

	// MinTRXSun is MinTRX converted to SUN. It is derived, not read from JSON.
	MinTRXSun int64 `json:"-"`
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
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("invalid config %s: %w", path, err)
	}
	sun, err := ParseTRXToSun(cfg.MinTRX)
	if err != nil {
		return nil, fmt.Errorf("invalid config %s: min_trx: %w", path, err)
	}
	cfg.MinTRXSun = sun
	return cfg, nil
}

func (c *Config) applyDefaults() {
	if c.NodeHTTP == "" {
		c.NodeHTTP = "http://127.0.0.1:8090"
	}
	if c.PollIntervalSeconds == 0 {
		c.PollIntervalSeconds = 1
	}
	if c.WebhookTimeoutSecs == 0 {
		c.WebhookTimeoutSecs = 10
	}
	if c.NodeTimeoutSecs == 0 {
		c.NodeTimeoutSecs = 15
	}
	if c.StateDir == "" {
		c.StateDir = "data"
	}
	if c.LogDir == "" {
		c.LogDir = "logs"
	}
	if c.NotifyContractCall == nil {
		enabled := true
		c.NotifyContractCall = &enabled
	}
	if c.NotifyOtherActivity == nil {
		enabled := true
		c.NotifyOtherActivity = &enabled
	}
}

func (c *Config) validate() error {
	if err := validateHTTPURL("node_http", c.NodeHTTP); err != nil {
		return err
	}
	if c.ZMQEndpoint != "" && !strings.HasPrefix(c.ZMQEndpoint, "tcp://") {
		return errors.New("zmq_endpoint must start with tcp://")
	}
	if strings.TrimSpace(c.WebhookURL) == "" {
		return errors.New("webhook_url is required")
	}
	if err := validateHTTPURL("webhook_url", c.WebhookURL); err != nil {
		return err
	}
	if c.PhoneAlertURL != "" {
		if err := validateHTTPURL("phone_alert_url", c.PhoneAlertURL); err != nil {
			return err
		}
	}
	if strings.TrimSpace(c.MinTRX) == "" {
		return errors.New("min_trx is required (use \"0\" to alert on every TRX transfer)")
	}
	if c.StartBlock < 0 {
		return errors.New("start_block must be 0 (follow the chain head) or a positive block number")
	}
	if c.PollIntervalSeconds < 1 || c.PollIntervalSeconds > 60 {
		return errors.New("poll_interval_seconds must be between 1 and 60")
	}
	if c.WebhookTimeoutSecs < 1 || c.WebhookTimeoutSecs > 60 {
		return errors.New("webhook_timeout_seconds must be between 1 and 60")
	}
	if c.NodeTimeoutSecs < 1 || c.NodeTimeoutSecs > 120 {
		return errors.New("node_timeout_seconds must be between 1 and 120")
	}
	return nil
}

func validateHTTPURL(field, raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s: %w", field, err)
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
	return time.Duration(c.PollIntervalSeconds) * time.Second
}

func (c *Config) WebhookTimeout() time.Duration {
	return time.Duration(c.WebhookTimeoutSecs) * time.Second
}

func (c *Config) NodeTimeout() time.Duration {
	return time.Duration(c.NodeTimeoutSecs) * time.Second
}

// ParseTRXToSun converts a decimal TRX amount into SUN without floating point
// arithmetic. At most six decimal places are accepted.
func ParseTRXToSun(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("empty amount")
	}
	if strings.HasPrefix(s, "-") || strings.HasPrefix(s, "+") {
		return 0, errors.New("amount must be positive")
	}
	parts := strings.Split(s, ".")
	if len(parts) > 2 {
		return 0, fmt.Errorf("invalid amount %q", raw)
	}
	whole := parts[0]
	if whole == "" {
		return 0, fmt.Errorf("invalid amount %q", raw)
	}
	if !isDigits(whole) {
		return 0, fmt.Errorf("invalid amount %q", raw)
	}
	frac := ""
	if len(parts) == 2 {
		frac = parts[1]
		if frac == "" || !isDigits(frac) {
			return 0, fmt.Errorf("invalid amount %q", raw)
		}
		if len(frac) > 6 {
			return 0, fmt.Errorf("amount %q has more than six decimal places", raw)
		}
		frac += strings.Repeat("0", 6-len(frac))
	} else {
		frac = "000000"
	}
	combined := strings.TrimLeft(whole+frac, "0")
	if combined == "" {
		return 0, nil
	}
	if len(combined) > 18 {
		return 0, fmt.Errorf("amount %q overflows int64 SUN", raw)
	}
	sun, err := strconv.ParseInt(combined, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("amount %q overflows int64 SUN", raw)
	}
	return sun, nil
}

func isDigits(s string) bool {
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return s != ""
}
