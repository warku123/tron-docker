package main

import "testing"

func TestHexAddressToBase58(t *testing.T) {
	cases := []struct {
		hex  string
		want string
	}{
		{"41a614f803b6fd780986a42c78ec9c7f77e6ded13c", "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"},
		{"410000000000000000000000000000000000000000", "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"},
	}
	for _, tc := range cases {
		got, err := HexAddressToBase58(tc.hex)
		if err != nil {
			t.Fatalf("HexAddressToBase58(%s): %v", tc.hex, err)
		}
		if got != tc.want {
			t.Fatalf("HexAddressToBase58(%s) = %s, want %s", tc.hex, got, tc.want)
		}
	}
}

func TestValidateAddress(t *testing.T) {
	if err := ValidateAddress("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"); err != nil {
		t.Fatalf("valid address rejected: %v", err)
	}
	invalid := []string{
		"",
		"TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6u", // checksum broken
		"0xa614f803b6fd780986a42c78ec9c7f77e6ded13c",
		"TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6",
	}
	for _, addr := range invalid {
		if err := ValidateAddress(addr); err == nil {
			t.Fatalf("expected %q to be rejected", addr)
		}
	}
}

func TestHexAddressToBase58RejectsNonTRON(t *testing.T) {
	if _, err := HexAddressToBase58("42a614f803b6fd780986a42c78ec9c7f77e6ded13c"); err == nil {
		t.Fatal("expected a non-TRON prefix to be rejected")
	}
	if _, err := HexAddressToBase58("41a614"); err == nil {
		t.Fatal("expected a short address to be rejected")
	}
}

func TestLogAndTopicAddressToBase58(t *testing.T) {
	if got, err := LogAddressToBase58("a614f803b6fd780986a42c78ec9c7f77e6ded13c"); err != nil || got != testAddrA {
		t.Fatalf("LogAddressToBase58 = %q, %v", got, err)
	}
	topic := "000000000000000000000000a614f803b6fd780986a42c78ec9c7f77e6ded13c"
	if got, err := TopicAddressToBase58(topic); err != nil || got != testAddrA {
		t.Fatalf("TopicAddressToBase58 = %q, %v", got, err)
	}
	if _, err := TopicAddressToBase58("1234"); err == nil {
		t.Fatal("expected a short topic to be rejected")
	}
}
