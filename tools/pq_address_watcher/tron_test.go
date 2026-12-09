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
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/wallet/getaccount" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"address":      owner,
			"account_name": "5465737420436f696e", // "Test Coin"
		})
	}))
	defer srv.Close()

	client := NewTRONClient(srv.URL, 5*time.Second)
	acc, err := client.Account(context.Background(), owner)
	if err != nil {
		t.Fatal(err)
	}
	if acc.Name() != "Test Coin" {
		t.Fatalf("account name = %q", acc.Name())
	}
}
