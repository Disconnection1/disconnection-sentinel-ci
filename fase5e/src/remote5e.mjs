import {check} from '../supervision/src/common.mjs';
import {PROTOCOL} from '../coordinator/src/protocol.mjs';
export function origin5e(url,{local=false}={}){
 const u=new URL(url);
 check((u.protocol==='https:'&&/^disconnection-sentinel-5e-pilot\.[a-z0-9-]+\.workers\.dev$/.test(u.hostname)&&!u.port||local&&u.protocol==='http:'&&u.hostname==='127.0.0.1'&&u.port)&&!u.username&&!u.password&&!u.search&&!u.hash&&u.pathname==='/','PILOT_URL');
 return u.origin;
}
export function api({url,keys,local=false,transport=fetch,charge=()=>{}}){
 const origin=origin5e(url,{local});
 async function request(n,a,x={},opts={}){
  check(/^[a-f0-9]{64}$/.test(keys[n]??''),'ROLE_TOKEN_MISSING');charge();const headers={authorization:'Bearer '+keys[n],'x-sentinel-node':n};
  const {binary=null,download=false,signal=null}=opts;let method='POST',body=null;
  if(binary){method='PUT';headers['x-sentinel-meta']=JSON.stringify(x);headers['content-type']='application/octet-stream';headers['content-length']=String(binary.length);body=binary;}
  else if(download){method='GET';headers['x-sentinel-meta']=JSON.stringify(x);}
  else{headers['content-type']='application/json';body=JSON.stringify(x);}
  let r;try{r=await transport(origin+'/v1/'+a,{method,body:body??undefined,headers,redirect:'error',signal:signal?AbortSignal.any([signal,AbortSignal.timeout(20000)]):AbortSignal.timeout(20000)});}catch{throw Error('PILOT_NETWORK');}
  check(r.headers.get('x-sentinel-protocol')===PROTOCOL,'PILOT_PROTOCOL');
  if(download&&r.ok){
   const len=Number(r.headers.get('content-length'));check(Number.isSafeInteger(len)&&len>0&&len<=10*1024**2,'RESPONSE_LENGTH');
   const reader=r.body.getReader(),out=Buffer.alloc(len);let at=0;try{for(;;){const {done,value}=await reader.read();if(done)break;if(at+value.length>len){await reader.cancel();throw Error('RESPONSE_LENGTH');}out.set(value,at);at+=value.length;}}finally{reader.releaseLock();}
   check(at===len,'RESPONSE_LENGTH');return {ok:true,bytes:out};
  }
  const reader=r.body?.getReader();check(reader,'PILOT_RESPONSE');const parts=[];let size=0;
  try{for(;;){const {done,value}=await reader.read();if(done)break;size+=value.length;if(size>32768){await reader.cancel();throw Error('RESPONSE_LIMIT');}parts.push(value);}}finally{reader.releaseLock();}
  const text=Buffer.concat(parts).toString('utf8');let v;try{v=JSON.parse(text);}catch{throw Error('PILOT_HTTP_'+r.status);}
  check(typeof v?.ok==='boolean'&&v.botStartAuthorized===false,'PILOT_RESPONSE');return v;
 }
 function remote(n,g){
  const auth={instance:g.instance,epoch:g.epoch};
  async function ok(a,x={},opts){const r=await request(n,a,x,opts);check(r.ok,r.error??'RPC_DENIED');return r;}
  return {status:()=>ok('db-status'),manifest:headId=>ok('db-manifest',{headId}),get:async(id,bytes)=>{const r=await ok('db-object',{...auth,id},{download:true});check(r.bytes.length===bytes,'RESPONSE_LENGTH');return r.bytes;},upload:(frame,b)=>ok('db-upload',{...auth,frame},{binary:b})};
 }
 return {request,remote,control:(n,a,x,signal)=>request(n,a,x,{signal}),pair:(n,a,x={})=>a==='chunk'?request(n,'pair-object',x,{download:true}):request(n,a,x),put:(n,x,b)=>request(n,'pair-upload',x,{binary:b})};
}
