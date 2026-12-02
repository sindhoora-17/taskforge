// The backend origin is deployment configuration, never a visitor-provided URL.
const uuid='[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}';
const detail=new RegExp('^/jobs/'+uuid+'(?:/events)?$');
export function allowed(method,path){
 return method==='GET'&&(['/jobs','/metrics','/health','/workers','/dead-letter'].includes(path)||detail.test(path))||method==='POST'&&path==='/jobs';
}
export default async function handler(req,res){
 res.setHeader('Cache-Control','no-store');
 res.setHeader('X-Content-Type-Options','nosniff');
 const fail=(code,error)=>res.status(code).json({error});
 const incoming=new URL(req.url,'http://localhost');
 const path=incoming.pathname==='/api/proxy' ? incoming.searchParams.get('__route') : incoming.pathname.slice(4);
 if(typeof path!=='string')return fail(400,'missing API route');
 if(!allowed(req.method,path))return fail(405,'operation unavailable in public demo');
 const origin=process.env.TASKFORGE_BACKEND_URL;
 const key=process.env.TASKFORGE_API_KEY;
 const publicOrigin=process.env.TASKFORGE_PUBLIC_ORIGIN;
 if(!origin||!key||!publicOrigin)return fail(503,'demo is not configured');
 let base;
 try{base=new URL(origin);if(base.protocol!=='https:'||base.username||base.password||base.pathname!=='/'||base.search||base.hash)throw Error();}catch{return fail(503,'demo is not configured');}
 const target=new URL(path,base);
 for(const field of ['status','q','cursor','limit']){
  const v=incoming.searchParams.get(field);
  if(v!==null){if(v.length>512)return fail(400,'invalid query');target.searchParams.set(field,v);}
 }
 const headers={Authorization:'Bearer '+key,Accept:'application/json'};
 let body;
 if(req.method==='POST'){
  if(req.headers.origin!==publicOrigin)return fail(403,'origin not allowed');
  if(!String(req.headers['content-type']||'').startsWith('application/json'))return fail(415,'JSON required');
  const id=req.headers['idempotency-key'];
  if(typeof id!=='string'||!new RegExp('^'+uuid+'$').test(id))return fail(400,'UUID idempotency key required');
  try{body=typeof req.body==='string'?req.body:JSON.stringify(req.body);if(!body||Buffer.byteLength(body)>1024)return fail(413,'request too large');JSON.parse(body);}catch{return fail(400,'invalid JSON');}
  headers['Content-Type']='application/json';headers['Idempotency-Key']=id;
 }
 try{
  const upstream=await fetch(target,{method:req.method,headers,body,redirect:'error',signal:AbortSignal.timeout(55000)});
  const data=await upstream.json();
  if(upstream.headers.has('retry-after'))res.setHeader('Retry-After',upstream.headers.get('retry-after'));
  return res.status(upstream.status).json(data);
 }catch{return fail(503,'Backend unavailable or waking up. Try again shortly.');}
}
