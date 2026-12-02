package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/sindhoora-17/taskforge/internal/job"
	"github.com/sindhoora-17/taskforge/internal/repository"
)

type historyRepository interface {
	ListJobs(context.Context, job.HistoryFilter) ([]job.Summary,error)
	ListEvents(context.Context,string) ([]job.Event,error)
}

type historyAPI struct { repo historyRepository }

type historyCursor struct {
	Time time.Time `json:"t"`
	ID string `json:"id"`
}

func (a historyAPI) jobs(w http.ResponseWriter,r *http.Request) {
	q := r.URL.Query()
	f := job.HistoryFilter{Status:q.Get("status"),Search:strings.TrimSpace(q.Get("q")),Limit:25}
	switch f.Status {
	case "","queued","running","retrying","completed","failed":
	default: writeJSON(w,400,map[string]string{"error":"invalid status"}); return
	}
	if len(f.Search)>100 { writeJSON(w,400,map[string]string{"error":"search too long"}); return }
	if raw:=q.Get("limit"); raw!="" {
		n,err:=strconv.Atoi(raw)
		if err!=nil || n<1 || n>100 { writeJSON(w,400,map[string]string{"error":"limit must be 1–100"}); return }
		f.Limit=n
	}
	if raw:=q.Get("cursor"); raw!="" {
		var c historyCursor
		b,err:=base64.RawURLEncoding.DecodeString(raw)
		if len(raw)>512 || err!=nil || json.Unmarshal(b,&c)!=nil || c.Time.IsZero() {
			writeJSON(w,400,map[string]string{"error":"invalid cursor"});return
		}
		if _,err:=uuid.Parse(c.ID);err!=nil {writeJSON(w,400,map[string]string{"error":"invalid cursor"});return}
		f.BeforeTime=&c.Time;f.BeforeID=c.ID
	}
	limit:=f.Limit
	f.Limit++
	items,err:=a.repo.ListJobs(r.Context(),f)
	if err!=nil {writeJSON(w,500,map[string]string{"error":"could not list jobs"});return}
	if items==nil {items=[]job.Summary{}}
	page:=job.HistoryPage{Items:items}
	if len(items)>limit {
		last:=items[limit-1]
		b,_:=json.Marshal(historyCursor{Time:last.CreatedAt,ID:last.ID})
		page.NextCursor=base64.RawURLEncoding.EncodeToString(b)
		page.Items=items[:limit]
	}
	writeJSON(w,200,page)
}

func (a historyAPI) events(w http.ResponseWriter,r *http.Request) {
	id:=r.PathValue("id")
	if _,err:=uuid.Parse(id);err!=nil {writeJSON(w,400,map[string]string{"error":"invalid job id"});return}
	events,err:=a.repo.ListEvents(r.Context(),id)
	if errors.Is(err,repository.ErrJobNotFound) {writeJSON(w,404,map[string]string{"error":"job not found"});return}
	if err!=nil {writeJSON(w,500,map[string]string{"error":"could not list events"});return}
	if events==nil {events=[]job.Event{}}
	writeJSON(w,200,events)
}
