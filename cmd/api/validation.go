package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

func validatePayload(kind string, payload json.RawMessage) error {
	if len(payload) > 16*1024 {
		return errors.New("payload exceeds 16 KiB")
	}
	raw := bytes.TrimSpace(payload)
	if len(raw) == 0 || raw[0] != '{' {
		return errors.New("payload must be a JSON object")
	}
	decode := func(dst any) error {
		d := json.NewDecoder(bytes.NewReader(raw))
		d.DisallowUnknownFields()
		if err := d.Decode(dst); err != nil {
			return errors.New("invalid fields for job type")
		}
		if err := d.Decode(new(any)); err != io.EOF {
			return errors.New("invalid payload")
		}
		return nil
	}
	switch kind {
	case "generate_report":
		var p struct { ReportName string `json:"report_name"` }
		if err := decode(&p); err != nil { return err }
		if strings.TrimSpace(p.ReportName) == "" || len(p.ReportName) > 200 {
			return errors.New("report_name must contain 1–200 bytes")
		}
	case "flaky_task":
		var p struct { Failures *int `json:"failures_before_success"` }
		if err := decode(&p); err != nil { return err }
		if p.Failures == nil || *p.Failures < 0 || *p.Failures > 10 {
			return errors.New("failures_before_success must be between 0 and 10")
		}
	case "slow_task":
		var p struct { Duration int `json:"duration_ms"` }
		if err := decode(&p); err != nil { return err }
		if p.Duration < 100 || p.Duration > 120000 {
			return errors.New("duration_ms must be between 100 and 120000")
		}
	default:
		return errors.New("unsupported job type")
	}
	return nil
}
