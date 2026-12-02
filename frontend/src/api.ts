export type Status = 'queued'|'running'|'retrying'|'completed'|'failed';
export interface JobSummary {id:string;type:string;status:Status;attempts:number;max_attempts:number;created_at:string;updated_at:string}
export interface Job extends JobSummary {payload:unknown;timeout_seconds:number;last_error?:string;next_attempt_at?:string}
export interface JobEvent {id:number;status:Status;attempt:number;occurred_at:string;error?:string;next_attempt_at?:string}
export interface Page {items:JobSummary[];next_cursor?:string}
export interface Metrics {total:number;queued:number;running:number;retrying:number;completed:number;failed:number;pending_outbox:number}
export interface Health {status:string;postgres:string;redis:string}
export interface Submission {type:string;payload:unknown;max_attempts:number;timeout_seconds:number}
async function request<T>(path:string,init?:RequestInit):Promise<T>{
  const res=await fetch('/api'+path,{...init,headers:{'Content-Type':'application/json',...init?.headers}});
  const data=await res.json().catch(()=>null);
  if(!res.ok && !(path==='/health'&&res.status===503&&data?.status)) throw new Error(data?.error||'Request failed ('+res.status+')');
  return data as T;
}
export interface Worker {id:string;capacity:number;active:number;state:string;started_at:string;last_seen:string}
export interface DeadLetter extends JobSummary {error?:string;delivery:string;published_at?:string;redrive_id?:string}
export interface DeadLetterPage {items:DeadLetter[];next_cursor?:string}
export const api={
 workers:()=>request<Worker[]>('/workers'),
 deadLetters:(cursor:string)=>request<DeadLetterPage>('/dead-letter?'+new URLSearchParams({cursor,limit:'25'})),
 redrive:(id:string)=>request<{id:string;redriven_from:string}>('/jobs/'+encodeURIComponent(id)+'/redrive',{method:'POST'}),
 metrics:()=>request<Metrics>('/metrics'),
 health:()=>request<Health>('/health'),
 jobs:(status:string,q:string,cursor:string)=>request<Page>('/jobs?'+new URLSearchParams({status,q,cursor,limit:'25'})),
 job:(id:string)=>request<Job>('/jobs/'+encodeURIComponent(id)),
 events:(id:string)=>request<JobEvent[]>('/jobs/'+encodeURIComponent(id)+'/events'),
 submit:(body:Submission,key:string)=>request<Job>('/jobs',{method:'POST',body:JSON.stringify(body),headers:{'Idempotency-Key':key}})
};
