package repository

import (
 "context"
 "errors"
 "github.com/jackc/pgx/v5"
)

var ErrDemoBudget = errors.New("public demo submission budget exhausted")

// The lifetime budget is intentionally not automatically reset: it bounds
// storage and execution usage even after instance restarts.
func reserveDemoJob(ctx context.Context,tx pgx.Tx) error {
 result,err:=tx.Exec(ctx,`UPDATE demo_budget SET accepted=accepted+1 WHERE singleton AND accepted<500`)
 if err!=nil{return err}
 if result.RowsAffected()!=1{return ErrDemoBudget}
 return nil
}
