package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const templateFile = "alert_templates.json"

// An omitted phone_events inherits the global phone setting. An empty list
// explicitly disables calls for the template, including fork corrections.
type alertTemplate struct {
	Name        string   `json:"name"`
	Slack       string   `json:"slack"`
	Phone       string   `json:"phone"`
	PhoneEvents []string `json:"phone_events"`
}

var defaultTemplate = alertTemplate{Name: "default", Slack: "{{message}}", Phone: "{{message}}"}
var templateName = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

func parseTemplates(data []byte) (map[string]alertTemplate, error) {
	out := map[string]alertTemplate{"default": defaultTemplate}
	if data == nil { // legacy deployments without a template file
		return out, nil
	}
	var entries []alertTemplate
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&entries); err != nil {
		return nil, err
	}
	if len(entries) == 0 || !errors.Is(dec.Decode(new(any)), io.EOF) {
		return nil, errors.New("expected one non-empty array of templates")
	}
	seen := make(map[string]bool)
	for _, t := range entries {
		if !templateName.MatchString(t.Name) || seen[t.Name] {
			return nil, fmt.Errorf("invalid or duplicate template name %q", t.Name)
		}
		seen[t.Name] = true
		if t.Phone == "" {
			t.Phone = defaultTemplate.Phone
		}
		for channel, text := range map[string]string{"slack": t.Slack, "phone": t.Phone} {
			// Keep the original details (including failed attempts and permission
			// diffs) exactly once. Never interpret chain data as template code.
			if strings.Count(text, "{{message}}") != 1 || strings.ContainsAny(renderTemplate(text, "", NotifiedRecord{}), "{}") {
				return nil, fmt.Errorf("template %q %s: require one {{message}} and only supported placeholders", t.Name, channel)
			}
		}
		for _, kind := range t.PhoneEvents {
			switch kind {
			case KindTRXTransfer, KindUSDTTransfer, KindPermissionUpdate, KindApproval, KindActive:
			default:
				return nil, fmt.Errorf("template %q: unknown phone event %q", t.Name, kind)
			}
		}
		out[t.Name] = t
	}
	return out, nil
}

func (t alertTemplate) isDefault() bool {
	return t.Name == defaultTemplate.Name && t.Slack == defaultTemplate.Slack &&
		t.Phone == defaultTemplate.Phone && t.PhoneEvents == nil
}

func (t alertTemplate) callFor(kind string) bool {
	// The implicit default preserves legacy deployments: every account alert
	// was eligible for the configured phone hook before templates existed.
	if t.isDefault() {
		return true
	}
	return t.PhoneEvents == nil || slices.Contains(t.PhoneEvents, kind)
}

// Persist the original wrappers with the dedupe record so a fork correction
// follows the original channels even after a restart or watchlist change.
type alertFormat struct {
	Slack      string `json:"slack"`
	Phone      string `json:"phone,omitempty"`
	Correction string `json:"correction,omitempty"`
}

// For a correction the placeholders refer to the original alert.
func renderTemplate(pattern, message string, rec NotifiedRecord) string {
	if pattern == "" || pattern == "{{message}}" {
		return message
	}
	return strings.NewReplacer(
		"{{message}}", message, "{{address}}", rec.Owner, "{{txid}}", rec.TxID,
		"{{kind}}", rec.Kind, "{{block}}", strconv.FormatInt(rec.BlockNum, 10),
	).Replace(pattern)
}
