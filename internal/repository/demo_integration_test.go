package repository

import (
 "context"
 "errors"
 "os"
 "testing"
 "time"
 "github.com/google/uuid"
 "github.com/jackc/pgx/v5/pgxpool"
 "github.com/sindhoora-17/taskforge/internal/job"
)
func TestDemoBudgetPersistsAndReplayDoesNotConsume(t *testing.T){
 dsn:=os.Getenv("TASKFORGE_TEST_DATABASE_URL");if dsn==""{t.Skip("database not configured")}
 ctx,cancel:=context.WithTimeout(context.Background(),20*time.Second);defer cancel()
 pool,err:=pgxpool.New(ctx,dsn);if err!=nil{t.Fatal(err)};defer pool.Close()
 key:=uuid.NewString();other:=uuid.NewString()
 var previous int
 if err:=pool.QueryRow(ctx,"SELECT accepted FROM demo_budget WHERE singleton").Scan(&previous);err!=nil{t.Fatal(err)}
 defer func(){c,stop:=context.WithTimeout(context.Background(),5*time.Second);defer stop();pool.Exec(c,"DELETE FROM jobs WHERE idempotency_key IN ($1,$2)",key,other);pool.Exec(c,"UPDATE demo_budget SET accepted=$1 WHERE singleton",previous)}()
 if _,err=pool.Exec(ctx,"UPDATE demo_budget SET accepted=499 WHERE singleton");err!=nil{t.Fatal(err)}
 create:=func()job.Job{now:=time.Now().UTC();return job.Job{ID:uuid.NewString(),Type:"slow_task",Payload:[]byte(`{"duration_ms":100}`),Status:job.StatusQueued,MaxAttempts:3,TimeoutSeconds:30,CreatedAt:now,UpdatedAt:now}}
 r:=NewPostgresJobRepository(pool);r.EnableDemoBudget()
 j,_,err:=r.CreateIdempotent(ctx,create(),key);if err!=nil{t.Fatal(err)}
 r=NewPostgresJobRepository(pool);r.EnableDemoBudget()
 replay,yes,err:=r.CreateIdempotent(ctx,create(),key);if err!=nil||!yes||replay.ID!=j.ID{t.Fatalf("replay: %v %v",yes,err)}
 if _,_,err=r.CreateIdempotent(ctx,create(),other);!errors.Is(err,ErrDemoBudget){t.Fatalf("expected budget rejection: %v",err)}
 var n int
 if err=pool.QueryRow(ctx,"SELECT count(*) FROM jobs WHERE idempotency_key=$1",other).Scan(&n);err!=nil||n!=0{t.Fatalf("rejected job persisted: %d %v",n,err)}
}
