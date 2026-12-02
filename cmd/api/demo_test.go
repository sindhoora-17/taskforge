package main

import (
 "testing"
 "github.com/sindhoora-17/taskforge/internal/job"
)
func TestDemoRequestLimits(t *testing.T){
 for _,tc:=range []struct{kind,payload string; attempts,timeout int; valid bool}{
 {"generate_report",`{"report_name":"private text"}`,3,30,true},
 {"slow_task",`{"duration_ms":5001}`,3,30,false},
 {"slow_task",`{"duration_ms":5000}`,3,30,true},
 {"flaky_task",`{"failures_before_success":4}`,3,30,false},
 {"flaky_task",`{"failures_before_success":3}`,3,30,true},
 {"slow_task",`{"duration_ms":100}`,4,30,false},
 {"slow_task",`{"duration_ms":100}`,3,31,false},
 }{
 r:=job.CreateRequest{Type:tc.kind,Payload:[]byte(tc.payload),MaxAttempts:tc.attempts,TimeoutSeconds:tc.timeout}
 if err:=validateDemoRequest(&r);(err==nil)!=tc.valid{t.Fatalf("%+v: %v",tc,err)}
 if tc.kind=="generate_report"&&string(r.Payload)!=`{"report_name":"demo-report"}`{t.Fatal("visitor text retained")}
 }
}
