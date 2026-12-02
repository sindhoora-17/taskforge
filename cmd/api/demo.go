package main

import (
 "encoding/json"
 "errors"
 "github.com/sindhoora-17/taskforge/internal/job"
)

func validateDemoRequest(r *job.CreateRequest) error {
 if r.MaxAttempts<1||r.MaxAttempts>3||r.TimeoutSeconds<1||r.TimeoutSeconds>30{return errors.New("public demo allows at most 3 attempts and 30 seconds")}
 switch r.Type {
 case "generate_report":
  // Do not store visitor-supplied text in the shared public database.
  r.Payload=json.RawMessage(`{"report_name":"demo-report"}`)
 case "flaky_task":
  var p struct{Failures int `json:"failures_before_success"`}
  if json.Unmarshal(r.Payload,&p)!=nil||p.Failures<0||p.Failures>3{return errors.New("public demo allows 0–3 simulated failures")}
 case "slow_task":
  var p struct{Duration int `json:"duration_ms"`}
  if json.Unmarshal(r.Payload,&p)!=nil||p.Duration<100||p.Duration>5000{return errors.New("public demo duration must be 100–5000 ms")}
 default:return errors.New("unsupported demo job")
 }
 return nil
}
