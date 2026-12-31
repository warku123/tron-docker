package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTempConfig(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func validConfigJSON() string {
	return `{
  "node": {"url": "http://127.0.0.1:8090"},
  "pool": {"address": "` + DefaultPoolAddress + `"},
  "monitor": {
    "hourly": {"warning_usdt": 300000, "critical_usdt": 500000},
    "daily": {"warning_usdt": 300000, "critical_usdt": 500000}
  },
  "slack": {"webhook_url": "https://hooks.slack.com/services/A/B/C"}
}`
}

func TestExampleConfigLoads(t *testing.T) {
	cfg, err := LoadConfig("config.example.json")
	if err != nil {
		t.Fatalf("config.example.json failed to load: %v", err)
	}
	if !cfg.IsSolidifiedOnly() {
		t.Fatal("expected solidified_only default true")
	}
	if cfg.Monitor.Timezone != "Asia/Shanghai" || cfg.Node.PollIntervalSeconds != 15 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestConfigDefaultsAndFingerprint(t *testing.T) {
	cfg, err := LoadConfig(writeTempConfig(t, validConfigJSON()))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.IsSolidifiedOnly() || cfg.Pool.USDTContract != DefaultUSDTContract || cfg.Node.BatchSize != 50 || cfg.Node.Concurrency != 4 || cfg.Node.TimeoutSeconds != 20 {
		t.Fatalf("defaults not applied: %+v", cfg)
	}
	fp := cfg.ConfigFingerprint()

	// Threshold-only change must not change fingerprint.
	mod := strings.Replace(validConfigJSON(), `"warning_usdt": 300000`, `"warning_usdt": "12345.678901"`, 1)
	cfg2, err := LoadConfig(writeTempConfig(t, mod))
	if err != nil {
		t.Fatal(err)
	}
	if int64(cfg2.Monitor.Hourly.WarningUSDT) != 12345678901 {
		t.Fatalf("decimal string parsed wrong: %d", cfg2.Monitor.Hourly.WarningUSDT)
	}
	if cfg2.ConfigFingerprint() != fp {
		t.Fatal("threshold change must not change fingerprint")
	}

	// Timezone change must change fingerprint.
	tzCfg := strings.Replace(validConfigJSON(), `"monitor": {`, `"monitor": {"timezone": "UTC",`, 1)
	cfg3, err := LoadConfig(writeTempConfig(t, tzCfg))
	if err != nil {
		t.Fatal(err)
	}
	if cfg3.ConfigFingerprint() == fp {
		t.Fatal("timezone change must change fingerprint")
	}
}

func TestConfigValidationErrors(t *testing.T) {
	base := validConfigJSON()
	cases := map[string]string{
		"unknown field":          strings.Replace(base, `"node": {`, `"unknown_top": 1, "node": {`, 1),
		"trailing json":          base + "\n{}",
		"warning equals crit":    strings.Replace(base, `"warning_usdt": 300000`, `"warning_usdt": 500000`, 1),
		"warning above crit":     strings.Replace(base, `"warning_usdt": 300000`, `"warning_usdt": 600000`, 1),
		"negative threshold":     strings.Replace(base, `"warning_usdt": 300000`, `"warning_usdt": -1`, 1),
		"too many decimals":      strings.Replace(base, `"warning_usdt": 300000`, `"warning_usdt": 300000.0000001`, 1),
		"exponent notation":      strings.Replace(base, `"warning_usdt": 300000`, `"warning_usdt": 3e5`, 1),
		"bad pool address":       strings.Replace(base, DefaultPoolAddress, "TInvalidAddress", 1),
		"missing pool":           strings.Replace(base, `"pool": {"address": "`+DefaultPoolAddress+`"}`, `"pool": {}`, 1),
		"bad timezone":           strings.Replace(base, `"monitor": {`, `"monitor": {"timezone": "Mars/Base",`, 1),
		"empty webhook":          strings.Replace(base, "https://hooks.slack.com/services/A/B/C", "", 1),
		"non-http webhook":       strings.Replace(base, "https://hooks.slack.com/services/A/B/C", "tcp://localhost:1", 1),
		"bad node url":           strings.Replace(base, "http://127.0.0.1:8090", "not-a-url", 1),
		"poll interval too high": strings.Replace(base, `"node": {`, `"node": {"poll_interval_seconds": 999,`, 1),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := LoadConfig(writeTempConfig(t, body)); err == nil {
				t.Fatalf("expected error for %s", name)
			}
		})
	}
}

func TestDisabledRuleAllowsZeroThresholds(t *testing.T) {
	body := `{
  "node": {"url": "http://127.0.0.1:8090"},
  "pool": {"address": "` + DefaultPoolAddress + `"},
  "monitor": {
    "hourly": {"enabled": false, "warning_usdt": 0, "critical_usdt": 0},
    "daily": {"enabled": true, "warning_usdt": 50000, "critical_usdt": 100000}
  },
  "slack": {"webhook_url": "https://hooks.slack.com/services/A/B/C"}
}`
	cfg, err := LoadConfig(writeTempConfig(t, body))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Monitor.Hourly.IsEnabled() || !cfg.Monitor.Daily.IsEnabled() {
		t.Fatal("enabled flags wrong")
	}
}
