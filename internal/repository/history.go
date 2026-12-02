package repository

import (
	"context"
	"strings"

	"github.com/sindhoora-17/taskforge/internal/job"
)

func (r *PostgresJobRepository) ListJobs(ctx context.Context, f job.HistoryFilter) ([]job.Summary,error) {
	// Escape LIKE metacharacters; the search is literal, not a user-defined pattern.
	search := strings.NewReplacer("\\","\\\\","%","\\%","_","\\_").Replace(f.Search)
	rows,err := r.pool.Query(ctx,`
		SELECT id::text,type,status,attempts,max_attempts,created_at,updated_at
		FROM jobs
		WHERE ($1 = '' OR status = $1)
		  AND ($2 = '' OR id::text ILIKE '%' || $2 || '%' OR type ILIKE '%' || $2 || '%')
		  AND ($3::timestamptz IS NULL OR (created_at,id) < ($3::timestamptz,NULLIF($4,'')::uuid))
		ORDER BY created_at DESC,id DESC LIMIT $5
	`,f.Status,search,f.BeforeTime,f.BeforeID,f.Limit)
	if err != nil { return nil,err }
	defer rows.Close()
	items := make([]job.Summary,0)
	for rows.Next() {
		var j job.Summary
		if err := rows.Scan(&j.ID,&j.Type,&j.Status,&j.Attempts,&j.MaxAttempts,&j.CreatedAt,&j.UpdatedAt); err != nil { return nil,err }
		items = append(items,j)
	}
	return items,rows.Err()
}

func (r *PostgresJobRepository) ListEvents(ctx context.Context,id string) ([]job.Event,error) {
	if _,err := r.GetByID(ctx,id); err != nil { return nil,err }
	rows,err := r.pool.Query(ctx,`SELECT id,status,attempt,occurred_at,error,next_attempt_at
		FROM job_events WHERE job_id=$1 ORDER BY id LIMIT 100`,id)
	if err != nil { return nil,err }
	defer rows.Close()
	events := make([]job.Event,0)
	for rows.Next() {
		var e job.Event
		if err := rows.Scan(&e.ID,&e.Status,&e.Attempt,&e.OccurredAt,&e.Error,&e.NextAttemptAt); err != nil { return nil,err }
		events=append(events,e)
	}
	return events,rows.Err()
}
