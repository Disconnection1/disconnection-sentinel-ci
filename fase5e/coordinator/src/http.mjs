import {PROTOCOL,PREFIX,configOf,authenticate,hash,uuid,int,fields,hex} from './protocol.mjs';
const hdr={'cache-control':'no-store','x-content-type-options':'nosniff','x-sentinel-protocol':PROTOCOL};
const json=(b,status=200)=>new Response(JSON.stringify(b),{status,headers:{...hdr,'content-type':'application/json'}});
const fail=(error,status=409)=>json({ok:false,error,botStartAuthorized:false},status);
const response=r=>json(r,r.ok?200:409);
const control=new Set(['status','enroll','probe-denied','mark-running','acquire','renew','stopped','db-status','db-manifest','reserve','commit','handoff','descriptor','ready']);
// Binary plan/ack/read actions cannot be invoked as JSON from the internet.
const allowedOrigin=u=>u.protocol==='https:'&&/^disconnection-sentinel-5e-pilot\.[a-z0-9-]+\.workers\.dev$/.test(u.hostname)&&!u.port;
async function readJson(req){
 const r=req.body?.getReader();if(!r)throw Error('BODY_REQUIRED');let n=0;const data=new Uint8Array(16384);
 try{for(;;){const {done,value}=await r.read();if(done)break;n+=value.byteLength;if(n>data.length){await r.cancel();throw Error('BODY_LIMIT');}data.set(value,n-value.byteLength);}}
 finally{r.releaseLock();}
 const x=JSON.parse(new TextDecoder().decode(data.subarray(0,n)));if(!x||typeof x!=='object'||Array.isArray(x))throw Error('FIELDS');return x;
}
function metadata(req){
 const raw=req.headers.get('x-sentinel-meta');if(!raw||raw.length>8192)throw Error('META_LIMIT');const x=JSON.parse(raw);
 if(!x||!uuid(x.instance)||!int(x.epoch)||x.epoch<1)throw Error('META_INVALID');return x;
}
const valid=(o,p)=>o?.size===p.bytes&&o.checksums?.sha256&&hex(o.checksums.sha256)===p.id;
export function makeHandler({local=false}={}){
 return async(req,env)=>{
  try{
   const u=new URL(req.url);
   // Local runtime has its own explicit entrypoint; never deployed.
   if(!(allowedOrigin(u)||local&&u.protocol==='http:'&&u.hostname==='127.0.0.1')||u.search||u.hash)return fail('NOT_FOUND',404);
   if(u.pathname==='/health'&&req.method==='GET')return json({ok:true,protocol:PROTOCOL,scope:'synthetic-only',botStartAuthorized:false});
   if(env.PILOT_MODE!=='synthetic'||!env.PILOT_KEYS||!env.SENTINEL||!env.REPLICA_R2)return fail('PILOT_DISABLED',503);
   const c=configOf(env.PILOT_KEYS),n=req.headers.get('x-sentinel-node');
   if(!await authenticate(req.headers.get('authorization'),n,c))return fail('UNAUTHORIZED',401);
   const stub=env.SENTINEL.getByName('sentinel-5e-single-campaign-v1');
   const a=u.pathname.startsWith('/v1/')?u.pathname.slice(4):'';
   if(control.has(a)&&req.method==='POST'){
    if(!/^application\/json(?:;|$)/i.test(req.headers.get('content-type')??''))return fail('JSON_REQUIRED',415);
    return response(await stub.invoke(n,a,await readJson(req)));
   }
   if((a==='db-upload'||a==='pair-upload')&&req.method==='PUT'){
    if(req.headers.get('content-type')!=='application/octet-stream'||!req.body)return fail('BINARY_REQUIRED',415);
    const x=metadata(req),db=a==='db-upload';
    if(db?!fields(x,['instance','epoch','frame']):!fields(x,['instance','epoch','head','index'])||!hash(x.head)||!int(x.index))return fail('META_INVALID',400);
    const p=await stub.invoke(n,db?'db-plan':'pair-plan',x);if(!p.ok)return response(p);
    if(!hash(p.id)||!int(p.bytes)||p.bytes<=0||String(p.bytes)!==req.headers.get('content-length'))return fail('BODY_LENGTH',400);
    const key=PREFIX+p.id;
    let obj=await env.REPLICA_R2.head(key),already=!!obj;
    if(!obj){
     // R2 validates the supplied SHA-256, conditional creation forbids overwrites.
     // A request body with fixed Content-Length can stream directly to R2.
     await env.REPLICA_R2.put(key,req.body,{onlyIf:new Headers({'if-none-match':'*'}),sha256:p.id,storageClass:'Standard'});
     obj=await env.REPLICA_R2.head(key);
    }else{
     const reader=req.body.getReader();let size=0;
     try{for(;;){const {done,value}=await reader.read();if(done)break;size+=value.length;if(size>p.bytes){await reader.cancel();return fail('BODY_LENGTH',400);}}}finally{reader.releaseLock();}
     if(size!==p.bytes)return fail('BODY_LENGTH',400);
    }
    if(!valid(obj,p))return fail('OBJECT_INTEGRITY',503);
    const ack=await stub.invoke(n,db?'db-ack':'pair-ack',x);if(!ack.ok)return response(ack);
    return response({...ack,alreadyStored:already});
   }
   if((a==='db-object'||a==='pair-object')&&req.method==='GET'){
    const x=metadata(req),db=a==='db-object';
    if(db?!fields(x,['instance','epoch','id'])||!hash(x.id):!fields(x,['instance','epoch','head','index'])||!hash(x.head)||!int(x.index))return fail('META_INVALID',400);
    const p=await stub.invoke(n,db?'db-read':'pair-read',x);if(!p.ok)return response(p);
    const o=await env.REPLICA_R2.get(PREFIX+p.id);
    if(!valid(o,p)||!o.body){await o?.body?.cancel();return fail('OBJECT_INTEGRITY',503);}
    return new Response(o.body,{headers:{...hdr,'content-type':'application/octet-stream','content-length':String(p.bytes)}});
   }
   return fail('NOT_FOUND',404);
  }catch(e){const code=/^[A-Z0-9_]{1,70}$/.test(e?.message??'')?e.message:'PILOT_UNAVAILABLE';return fail(code,503);}
 };
}
