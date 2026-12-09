package main

import "testing"

func TestParseTRXToSun(t *testing.T) {
	cases := []struct {
		in   string
		want int64
		ok   bool
	}{
		{"0", 0, true},
		{"1", 1_000_000, true},
		{"100", 100_000_000, true},
		{"0.000001", 1, true},
		{"1.5", 1_500_000, true},
		{" 12.345678 ", 12_345_678, true},
		{"1.", 0, false},
		{".5", 0, false},
		{"-1", 0, false},
		{"1.0000001", 0, false},
		{"abc", 0, false},
		{"1,000", 0, false},
		{"999999999999999999999", 0, false},
	}
	for _, tc := range cases {
		got, err := ParseTRXToSun(tc.in)
		if tc.ok && err != nil {
			t.Fatalf("ParseTRXToSun(%q): %v", tc.in, err)
		}
		if !tc.ok && err == nil {
			t.Fatalf("ParseTRXToSun(%q): expected an error", tc.in)
		}
		if tc.ok && got != tc.want {
			t.Fatalf("ParseTRXToSun(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestConfigDefaultsAndValidation(t *testing.T) {
	cfg := &Config{WebhookURL: "https://example.com/hook"}
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		t.Fatalf("defaults should validate: %v", err)
	}
	if cfg.PollIntervalSeconds != 1 || cfg.StateDir != "data" || cfg.LogDir != "logs" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.NodeTimeoutSecs != 15 {
		t.Fatalf("node timeout default = %d, want 15", cfg.NodeTimeoutSecs)
	}
	if cfg.USDTContract != DefaultUSDTContract {
		t.Fatalf("usdt_contract default = %q", cfg.USDTContract)
	}

	bad := &Config{WebhookURL: "ftp://example.com/hook"}
	bad.applyDefaults()
	if err := bad.validate(); err == nil {
		t.Fatal("expected a non-http webhook to be rejected")
	}

	bad = &Config{WebhookURL: "https://example.com/hook", ZMQEndpoint: "127.0.0.1:5555"}
	bad.applyDefaults()
	if err := bad.validate(); err == nil {
		t.Fatal("expected a malformed zmq endpoint to be rejected")
	}

	bad = &Config{WebhookURL: "https://example.com/hook", USDTContract: "not-an-address"}
	bad.applyDefaults()
	if err := bad.validate(); err == nil {
		t.Fatal("expected a malformed usdt_contract to be rejected")
	}
}
