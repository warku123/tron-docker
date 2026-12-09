package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestTRONClientAccountAndUSDTBalance(t *testing.T) {
	owner := testAddrA
	var sawBalanceOf bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/wallet/getaccount":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"address":      owner,
				"balance":      123_456_789,
				"account_name": "5465737420436f696e", // "Test Coin"
			})
		case "/wallet/triggerconstantcontract":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			sawBalanceOf = req["function_selector"] == "balanceOf(address)"
			_ = json.NewEncoder(w).Encode(map[string]any{
				"result":          map[string]any{"result": true},
				"constant_result": []string{"000000000000000000000000000000000000000000000000000000000016e360"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewTRONClient(srv.URL, 5*time.Second)
	acc, err := client.Account(context.Background(), owner)
	if err != nil {
		t.Fatal(err)
	}
	if acc.Balance != 123_456_789 || acc.Name() != "Test Coin" {
		t.Fatalf("unexpected account: %+v name=%q", acc, acc.Name())
	}

	balance, err := client.USDTBalance(context.Background(), owner, DefaultUSDTContract)
	if err != nil {
		t.Fatal(err)
	}
	if !sawBalanceOf {
		t.Fatal("balanceOf selector was not sent")
	}
	if balance != 1_500_000 {
		t.Fatalf("USDT balance = %d, want 1500000", balance)
	}
}
