package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/sindhoora-17/taskforge/internal/telemetry"
)

func (a *api) prometheusHandler(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	m, err := a.jobs.GetMetrics(ctx)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	telemetry.Default.Write(w)
	if err != nil {
		fmt.Fprint(w, "# TYPE taskforge_db_collection_success gauge\ntaskforge_db_collection_success 0\n")
		return
	}
	fmt.Fprint(w, "# TYPE taskforge_db_collection_success gauge\ntaskforge_db_collection_success 1\n")
	fmt.Fprint(w, "# TYPE taskforge_jobs gauge\n")
	for _, s := range []struct{ state string; count int64 }{
		{"queued",m.Queued},{"running",m.Running},{"retrying",m.Retrying},
		{"completed",m.Completed},{"failed",m.Failed},
	} {
		fmt.Fprintf(w, "taskforge_jobs{state=%q} %d\n",s.state,s.count)
	}
	fmt.Fprintf(w, "# TYPE taskforge_outbox_pending gauge\ntaskforge_outbox_pending %d\n",m.PendingOutbox)
}
