package main

import (
 "context"
 "encoding/base64"
 "encoding/json"
 "errors"
 "net/http"
 "strconv"

 "github.com/google/uuid"
 "github.com/sindhoora-17/taskforge/internal/job"
 "github.com/sindhoora-17/taskforge/internal/repository"
)

type operationsRepository interface {
 ListWorkers(context.Context)([]job.Worker,error)
 ListDeadLetters(context.Context,job.HistoryFilter)([]job.DeadLetter,error)
 Redrive(context.Context,string)(string,bool,error)
}
type operationsAPI struct{repo operationsRepository}

func (a operationsAPI) workers(w http.ResponseWriter,r *http.Request){
 items,err:=a.repo.ListWorkers(r.Context())
 if err!=nil{writeJSON(w,500,map[string]string{"error":"could not list workers"});return}
 if items==nil{items=[]job.Worker{}}
 writeJSON(w,200,items)
}
func (a operationsAPI) deadLetters(w http.ResponseWriter,r *http.Request){
 f:=job.HistoryFilter{Limit:25}
 q:=r.URL.Query()
 if raw:=q.Get("limit");raw!=""{
  n,err:=strconv.Atoi(raw);if err!=nil||n<1||n>100{writeJSON(w,400,map[string]string{"error":"invalid limit"});return};f.Limit=n
 }
 if raw:=q.Get("cursor");raw!=""{
  var c historyCursor
  b,err:=base64.RawURLEncoding.DecodeString(raw)
  if len(raw)>512||err!=nil||json.Unmarshal(b,&c)!=nil||c.Time.IsZero(){writeJSON(w,400,map[string]string{"error":"invalid cursor"});return}
  if _,err:=uuid.Parse(c.ID);err!=nil{writeJSON(w,400,map[string]string{"error":"invalid cursor"});return}
  f.BeforeTime=&c.Time;f.BeforeID=c.ID
 }
 limit:=f.Limit;f.Limit++
 items,err:=a.repo.ListDeadLetters(r.Context(),f)
 if err!=nil{writeJSON(w,500,map[string]string{"error":"could not list dead letters"});return}
 if items==nil{items=[]job.DeadLetter{}}
 page:=job.DeadLetterPage{Items:items}
 if len(items)>limit{last:=items[limit-1];b,_:=json.Marshal(historyCursor{Time:last.CreatedAt,ID:last.ID});page.NextCursor=base64.RawURLEncoding.EncodeToString(b);page.Items=items[:limit]}
 writeJSON(w,200,page)
}
func (a operationsAPI) redrive(w http.ResponseWriter,r *http.Request){
 source:=r.PathValue("id")
 if _,err:=uuid.Parse(source);err!=nil{writeJSON(w,400,map[string]string{"error":"invalid job id"});return}
 id,replayed,err:=a.repo.Redrive(r.Context(),source)
 switch{
 case errors.Is(err,repository.ErrJobNotFound):writeJSON(w,404,map[string]string{"error":"job not found"});return
 case errors.Is(err,repository.ErrRedriveNotAllowed):writeJSON(w,409,map[string]string{"error":"only failed jobs can be redriven"});return
 case err!=nil:writeJSON(w,500,map[string]string{"error":"could not redrive job"});return
 }
 w.Header().Set("Location","/jobs/"+id)
 code:=202;if replayed{code=200;w.Header().Set("Idempotency-Replayed","true")}
 writeJSON(w,code,map[string]string{"id":id,"redriven_from":source})
}
