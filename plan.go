package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

const maxPlanBytes = 256 << 10

var labelPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,47}$`)
var migrationSQL = regexp.MustCompile(`(?i)^(?:(?:CREATE|ALTER|DROP)\s+(?:TABLE|VIEW|INDEX)\b|CREATE\s+UNIQUE\s+INDEX\b|CREATE\s+OR\s+REPLACE\s+VIEW\b|(?:INSERT|UPDATE|DELETE|SELECT|WITH)\b)`)
var workloadSQL = regexp.MustCompile(`(?i)^(?:SELECT|INSERT|UPDATE|DELETE|WITH)\b`)
var assertionSQL = regexp.MustCompile(`(?i)^(?:SELECT|WITH)\b`)

type Plan struct {
	Version int                             `json:"version"`
	Title   string                          `json:"title"`
	Setup   []SQLStep                       `json:"setup"`
	Apps    map[string]map[string][]SQLStep `json:"applications"`
	Phases  []Phase                         `json:"phases"`
}

type Phase struct {
	ID         string    `json:"id"`
	Migration  []SQLStep `json:"migration"`
	Clients    []Client  `json:"clients"`
	Assertions []SQLStep `json:"assertions"`
}

type Client struct {
	ID        string                     `json:"id"`
	Version   string                     `json:"version"`
	Probe     string                     `json:"probe"`
	Arguments map[string]json.RawMessage `json:"arguments"`
}

type SQLStep struct {
	ID     string          `json:"id"`
	SQL    string          `json:"sql"`
	Params []string        `json:"params"`
	Expect json.RawMessage `json:"expect"`
}

func loadPlan(path string) (Plan, error) {
	var plan Plan
	info, err := os.Stat(path)
	if err != nil {
		return plan, err
	}
	if !info.Mode().IsRegular() {
		return plan, errors.New("plan must be a regular UTF-8 JSON file")
	}
	file, err := os.Open(path)
	if err != nil {
		return plan, err
	}
	defer file.Close()
	payload, err := io.ReadAll(io.LimitReader(file, maxPlanBytes+1))
	if err != nil {
		return plan, err
	}
	if len(payload) > maxPlanBytes {
		return plan, errors.New("plan exceeds 256 KiB")
	}
	if !utf8.Valid(payload) {
		return plan, errors.New("plan must contain valid UTF-8")
	}

	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&plan); err != nil {
		return plan, fmt.Errorf("invalid plan JSON: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return plan, errors.New("plan must contain one JSON object")
	}
	return plan, plan.validate()
}

func (p Plan) validate() error {
	if p.Version != 1 || strings.TrimSpace(p.Title) == "" || len(p.Title) > 80 ||
		strings.ContainsFunc(p.Title, unicode.IsControl) {
		return errors.New("expected version 1 and a title of up to 80 bytes")
	}
	if len(p.Setup) == 0 || len(p.Apps) == 0 || len(p.Apps) > 8 || len(p.Phases) == 0 || len(p.Phases) > 32 {
		return errors.New("expected setup, up to eight application versions, and 1–32 phases")
	}
	if err := validateSteps(p.Setup, 32, migrationSQL, false, false); err != nil {
		return fmt.Errorf("setup: %w", err)
	}
	for version, probes := range p.Apps {
		if !labelPattern.MatchString(version) || len(probes) == 0 || len(probes) > 16 {
			return errors.New("an application version requires an identifier and 1–16 probes")
		}
		for label, steps := range probes {
			if !labelPattern.MatchString(label) || len(steps) == 0 {
				return fmt.Errorf("application %s contains an invalid probe", version)
			}
			if err := validateSteps(steps, 16, workloadSQL, true, false); err != nil {
				return fmt.Errorf("application %s probe %s: %w", version, label, err)
			}
		}
	}
	phases := make(map[string]bool)
	for _, phase := range p.Phases {
		if !labelPattern.MatchString(phase.ID) || phases[phase.ID] {
			return errors.New("invalid or repeated phase identifier")
		}
		phases[phase.ID] = true
		if len(phase.Clients) > 8 || len(phase.Clients)+len(phase.Migration)+len(phase.Assertions) == 0 {
			return fmt.Errorf("phase %s is empty or exceeds eight clients", phase.ID)
		}
		if err := validateSteps(phase.Migration, 32, migrationSQL, false, false); err != nil {
			return fmt.Errorf("phase %s migration: %w", phase.ID, err)
		}
		if err := validateSteps(phase.Assertions, 16, assertionSQL, false, true); err != nil {
			return fmt.Errorf("phase %s assertions: %w", phase.ID, err)
		}
		clients := make(map[string]bool)
		for _, client := range phase.Clients {
			steps := p.Apps[client.Version][client.Probe]
			if !labelPattern.MatchString(client.ID) || clients[client.ID] || len(steps) == 0 {
				return fmt.Errorf("phase %s contains an invalid client or unknown probe", phase.ID)
			}
			clients[client.ID] = true
			if err := validateArguments(client, steps); err != nil {
				return fmt.Errorf("phase %s client %s: %w", phase.ID, client.ID, err)
			}
		}
	}
	return nil
}

func validateSteps(steps []SQLStep, limit int, allowed *regexp.Regexp, params, assertions bool) error {
	if len(steps) > limit {
		return fmt.Errorf("expected up to %d steps", limit)
	}
	ids := make(map[string]bool)
	for _, step := range steps {
		if !labelPattern.MatchString(step.ID) || ids[step.ID] {
			return errors.New("invalid or repeated step identifier")
		}
		ids[step.ID] = true
		sql := strings.TrimSpace(step.SQL)
		if len(sql) == 0 || len(sql) > 4096 || strings.ContainsRune(sql, 0) || !allowed.MatchString(sql) {
			return fmt.Errorf("step %s requires a supported SQL statement of up to 4 KiB", step.ID)
		}
		if len(step.Params) > 16 || !params && len(step.Params) > 0 {
			return fmt.Errorf("step %s cannot use these parameters", step.ID)
		}
		if assertions && len(step.Expect) == 0 {
			return fmt.Errorf("assertion %s requires an expected scalar", step.ID)
		}
		if !params && !assertions && len(step.Expect) > 0 {
			return fmt.Errorf("migration step %s cannot contain an assertion", step.ID)
		}
		if len(step.Expect) > 0 {
			if _, err := readScalar(step.Expect); err != nil {
				return fmt.Errorf("step %s expectation: %w", step.ID, err)
			}
		}
	}
	return nil
}

func validateArguments(client Client, steps []SQLStep) error {
	keys := make(map[string]bool)
	for _, step := range steps {
		for _, key := range step.Params {
			if !labelPattern.MatchString(key) {
				return errors.New("invalid parameter identifier")
			}
			keys[key] = true
		}
	}
	if len(keys) != len(client.Arguments) || len(keys) > 16 {
		return errors.New("arguments must match the probe's named parameters")
	}
	for key := range keys {
		if _, err := readScalar(client.Arguments[key]); err != nil {
			return fmt.Errorf("argument %s: %w", key, err)
		}
	}
	return nil
}

func readScalar(raw json.RawMessage) (any, error) {
	if len(raw) == 0 {
		return nil, errors.New("required scalar is missing")
	}
	if bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	var value any
	switch raw[0] {
	case '"':
		var text string
		if err := json.Unmarshal(raw, &text); err == nil && len(text) <= 1024 && !strings.ContainsRune(text, 0) {
			return text, nil
		}
	case 't', 'f':
		var truth bool
		if err := json.Unmarshal(raw, &truth); err == nil {
			return truth, nil
		}
	default:
		var number int64
		if err := json.Unmarshal(raw, &number); err == nil {
			return number, nil
		}
	}
	return value, errors.New("use null, boolean, signed 64-bit integer, or text up to 1 KiB")
}
