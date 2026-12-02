package main

import (
	"context"
	"log"
	"time"

	"github.com/sindhoora-17/taskforge/internal/telemetry"
)

type workerRecorder interface {
	RecordWorker(context.Context,string,int,int,string) error
}

func startRegistry(intake context.Context,repo workerRecorder,id string,capacity int) func(){
	ctx,cancel:=context.WithCancel(context.Background())
	done:=make(chan struct{})
	record:=func(state string){
		callCtx,stop:=context.WithTimeout(context.Background(),2*time.Second)
		defer stop()
		active:=int(telemetry.Default.Gauge("taskforge_worker_active"))
		if state=="stopped"{active=0}
		if err:=repo.RecordWorker(callCtx,id,capacity,active,state);err!=nil{log.Printf("worker registry: %v",err)}
	}
	record("online")
	go func(){
		defer close(done)
		ticker:=time.NewTicker(5*time.Second);defer ticker.Stop()
		for{
			select{
			case <-ctx.Done():return
			case <-ticker.C:
				state:="online";if intake.Err()!=nil{state="draining"}
				record(state)
			}
		}
	}()
	return func(){cancel();<-done;record("stopped")}
}
