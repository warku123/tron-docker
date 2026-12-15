package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
)

const base58Alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"

var (
	bigRadix = big.NewInt(58)
	bigZero  = big.NewInt(0)
)

// base58Encode encodes bytes using the Bitcoin base58 alphabet with leading
// zero bytes preserved as '1' characters.
func base58Encode(input []byte) string {
	x := new(big.Int).SetBytes(input)
	var out []byte
	mod := new(big.Int)
	for x.Cmp(bigZero) > 0 {
		x.DivMod(x, bigRadix, mod)
		out = append(out, base58Alphabet[mod.Int64()])
	}
	for _, b := range input {
		if b != 0 {
			break
		}
		out = append(out, base58Alphabet[0])
	}
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return string(out)
}

func base58Decode(input string) ([]byte, error) {
	x := big.NewInt(0)
	for _, r := range input {
		idx := strings.IndexRune(base58Alphabet, r)
		if idx < 0 {
			return nil, fmt.Errorf("invalid base58 character %q", r)
		}
		x.Mul(x, bigRadix)
		x.Add(x, big.NewInt(int64(idx)))
	}
	decoded := x.Bytes()
	var leading int
	for leading < len(input) && input[leading] == base58Alphabet[0] {
		leading++
	}
	return append(make([]byte, leading), decoded...), nil
}

func checksum(payload []byte) []byte {
	first := sha256.Sum256(payload)
	second := sha256.Sum256(first[:])
	return second[:4]
}

// HexAddressToBase58 converts the 21-byte hex address returned by the HTTP API
// (for example 41a614...) into its base58check form.
func HexAddressToBase58(addr string) (string, error) {
	raw, err := hex.DecodeString(strings.TrimPrefix(strings.TrimPrefix(addr, "0x"), "0X"))
	if err != nil {
		return "", fmt.Errorf("invalid hex address: %w", err)
	}
	if len(raw) != 21 || raw[0] != 0x41 {
		return "", fmt.Errorf("not a TRON address: %s", addr)
	}
	return base58Encode(append(raw, checksum(raw)...)), nil
}

// LogAddressToBase58 handles the 20-byte address used in contract logs
// (a614f8...) and the 21-byte form (41a614f8...).
func LogAddressToBase58(addr string) (string, error) {
	s := strings.TrimPrefix(strings.TrimPrefix(addr, "0x"), "0X")
	if len(s) == 40 {
		s = "41" + s
	}
	return HexAddressToBase58(s)
}

// TopicAddressToBase58 extracts the address from a 32-byte EVM log topic.
// The topic holds the 20-byte address right-aligned; TRON adds the 0x41 prefix.
func TopicAddressToBase58(topic string) (string, error) {
	s := strings.TrimPrefix(strings.TrimPrefix(topic, "0x"), "0X")
	if len(s) != 64 {
		return "", fmt.Errorf("topic is %d hex characters, want 64", len(s))
	}
	if s[:24] != strings.Repeat("0", 24) {
		return "", errors.New("nonzero address padding")
	}
	return HexAddressToBase58("41" + s[24:])
}

// Base58ToHexAddress decodes a base58check TRON address into the 21-byte hex
// form used by the HTTP API (41...).
func Base58ToHexAddress(addr string) (string, error) {
	if len(addr) != 34 || !strings.HasPrefix(addr, "T") {
		return "", errors.New("address must be a 34-character base58 string starting with T")
	}
	raw, err := base58Decode(addr)
	if err != nil {
		return "", err
	}
	if len(raw) != 25 {
		return "", fmt.Errorf("decoded address has %d bytes, want 25", len(raw))
	}
	if raw[0] != 0x41 {
		return "", errors.New("address does not have the TRON 0x41 prefix")
	}
	if !bytes.Equal(raw[21:], checksum(raw[:21])) {
		return "", errors.New("address checksum mismatch")
	}
	return hex.EncodeToString(raw[:21]), nil
}

// ValidateAddress checks the base58check encoding and the TRON 0x41 prefix.
func ValidateAddress(addr string) error {
	_, err := Base58ToHexAddress(addr)
	return err
}
