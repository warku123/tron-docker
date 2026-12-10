package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestTRONClientAccountName(t *testing.T) {
	owner := testAddrA
	var sawVisible bool
	var sawVisibleValue bool
	var sawAddress string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/wallet/getaccount" {
			http.NotFound(w, r)
			return
		}
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		sawVisible = true
		if v, ok := req["visible"].(bool); ok {
			sawVisibleValue = v
		}
		sawAddress, _ = req["address"].(string)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"address": owner,
			// "4142" is a valid account name made only of hex characters. The
			// node returns its bytes hex-encoded when visible is false.
			"account_name": "34313432",
		})
	}))
	defer srv.Close()

	client := NewTRONClient(srv.URL, 5*time.Second)
	acc, err := client.Account(context.Background(), owner)
	if err != nil {
		t.Fatal(err)
	}
	if !sawVisible || sawVisibleValue {
		t.Fatalf("getaccount must request visible=false (sent=%v value=%v)", sawVisible, sawVisibleValue)
	}
	wantHex, _ := Base58ToHexAddress(testAddrA)
	if sawAddress != wantHex {
		t.Fatalf("getaccount address = %q, want hex %q", sawAddress, wantHex)
	}
	if acc.Name() != "4142" {
		t.Fatalf("account name = %q, want %q", acc.Name(), "4142")
	}
}
