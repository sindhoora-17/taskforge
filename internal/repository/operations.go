package repository

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/sindhoora-17/taskforge/internal/job"
)

var ErrRedriveNotAllowed = errors.New("only failed jobs can be redriven")

func (r *PostgresJobRepository) RecordWorker(ctx context.Context,id string,capacity,active int,state string) error {
	_,err:=r.pool.Exec(ctx,`INSERT INTO worker_registry(id,capacity,active,state)
		VALUES($1,$2,$3,$4) ON CONFLICT(id) DO UPDATE SET capacity=EXCLUDED.capacity,
		active=EXCLUDED.active,state=EXCLUDED.state,last_seen=NOW()`,id,capacity,active,state)
	return err
}

func (r *PostgresJobRepository) ListWorkers(ctx context.Context) ([]job.Worker,error) {
	rows,err:=r.pool.Query(ctx,`SELECT id,capacity,active,
		CASE WHEN state='stopped' THEN 'stopped' WHEN last_seen < NOW()-INTERVAL '15 seconds' THEN 'offline' ELSE state END,
		started_at,last_seen FROM worker_registry WHERE last_seen > NOW()-INTERVAL '24 hours'
		ORDER BY last_seen DESC,id LIMIT 200`)
	if err!=nil{return nil,err};defer rows.Close()
	items:=make([]job.Worker,0)
	for rows.Next(){var w job.Worker;if err:=rows.Scan(&w.ID,&w.Capacity,&w.Active,&w.State,&w.StartedAt,&w.LastSeen);err!=nil{return nil,err};items=append(items,w)}
	return items,rows.Err()
}

func (r *PostgresJobRepository) ListDeadLetters(ctx context.Context,f job.HistoryFilter) ([]job.DeadLetter,error) {
	rows,err:=r.pool.Query(ctx,`SELECT j.id::text,j.type,j.status,j.attempts,j.max_attempts,j.created_at,j.updated_at,j.last_error,
		CASE WHEN o.id IS NULL THEN 'unrecorded' WHEN o.published_at IS NULL THEN 'pending' ELSE 'published' END,
		o.published_at,child.id::text
		FROM jobs j LEFT JOIN job_outbox o ON o.job_id=j.id AND o.event_type='dead_letter' AND o.execution_attempt=j.attempts
		LEFT JOIN jobs child ON child.redriven_from=j.id
		WHERE j.status='failed' AND ($1::timestamptz IS NULL OR (j.created_at,j.id)<($1::timestamptz,NULLIF($2,'')::uuid))
		ORDER BY j.created_at DESC,j.id DESC LIMIT $3`,f.BeforeTime,f.BeforeID,f.Limit)
	if err!=nil{return nil,err};defer rows.Close()
	items:=make([]job.DeadLetter,0)
	for rows.Next(){var d job.DeadLetter;if err:=rows.Scan(&d.ID,&d.Type,&d.Status,&d.Attempts,&d.MaxAttempts,&d.CreatedAt,&d.UpdatedAt,&d.Error,&d.Delivery,&d.PublishedAt,&d.RedriveID);err!=nil{return nil,err};items=append(items,d)}
	return items,rows.Err()
}

// Redrive locks the failed source and creates at most one direct child.
// Job, lineage, initial event (trigger), and outbox commit atomically.
func (r *PostgresJobRepository) Redrive(ctx context.Context,source string)(string,bool,error){
	tx,err:=r.pool.Begin(ctx);if err!=nil{return "",false,err};defer tx.Rollback(ctx)
	var status string
	err=tx.QueryRow(ctx,"SELECT status FROM jobs WHERE id=$1 FOR UPDATE",source).Scan(&status)
	if errors.Is(err,pgx.ErrNoRows){return "",false,ErrJobNotFound};if err!=nil{return "",false,err}
	if status!="failed"{return "",false,ErrRedriveNotAllowed}
	var existing string
	err=tx.QueryRow(ctx,"SELECT id::text FROM jobs WHERE redriven_from=$1",source).Scan(&existing)
	if err==nil{return existing,true,tx.Commit(ctx)}
	if !errors.Is(err,pgx.ErrNoRows){return "",false,err}
	id:=uuid.NewString()
	_,err=tx.Exec(ctx,`INSERT INTO jobs(id,type,payload,status,attempts,max_attempts,timeout_seconds,created_at,updated_at,redriven_from)
		SELECT $2,type,payload,'queued',0,max_attempts,timeout_seconds,NOW(),NOW(),id FROM jobs WHERE id=$1`,source,id)
	if err!=nil{return "",false,err}
	if _,err=tx.Exec(ctx,"INSERT INTO job_outbox(job_id) VALUES($1)",id);err!=nil{return "",false,err}
	return id,false,tx.Commit(ctx)
}
