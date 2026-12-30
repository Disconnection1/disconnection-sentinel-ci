import {REVISION,validAttestation,proofStatement,validOwner,isGc} from './maintenance-policy.mjs';
import {PROTOCOL,OBJECT_NAME,PREFIX,LIMITS,configured,originOk,hash,validFrame,statement} from './policy.mjs';
const hdr={'cache-control':'no-store','x-content-type-options':'nosniff','x-sentinel-protocol':PROTOCOL,'x-sentinel-revision':REVISION};
const res=(s,b)=>new Response(JSON.stringify(b),{status:s,headers:{...hdr,'content-type':'application/json'}});
const fail=(s,error)=>res(s,{ok:false,error});
const respond=r=>res(r.status,r.body);
export async function verifyToken(a,b){
  const enc=new TextEncoder(),x=await crypto.subtle.digest('SHA-256',enc.encode(a)),y=await crypto.subtle.digest('SHA-256',enc.encode(b));
  return crypto.subtle.timingSafeEqual(x,y);
}
export async function verifyProof(x,publicHex,makeStatement=statement){
  if(!hash(publicHex))return false;
  try{
    const decode=h=>Uint8Array.from(h.match(/../g),v=>parseInt(v,16));
    const k=await crypto.subtle.importKey('raw',decode(publicHex),'Ed25519',false,['verify']);
    return await crypto.subtle.verify('Ed25519',k,decode(x.proof),new TextEncoder().encode(makeStatement(x)));
  }catch{return false;}
}
async function body(request,max,exact=null,collect=true){
  if(!request.body)throw Error('BODY_LENGTH');
  const r=request.body.getReader(),out=collect?(exact===null?[]:new Uint8Array(exact)):null;let n=0;
  try{for(;;){const {done,value}=await r.read();if(done)break;if(n+value.byteLength>max){await r.cancel();throw Error('BODY_LENGTH');}if(collect){if(exact===null)out.push(value);else out.set(value,n);}n+=value.byteLength;}}finally{r.releaseLock();}
  if(exact!==null&&n!==exact)throw Error('BODY_LENGTH');
  if(!collect||exact!==null)return out;
  const b=new Uint8Array(n);let at=0;for(const v of out){b.set(v,at);at+=v.byteLength;}return b;
}
const hex=x=>x instanceof ArrayBuffer?Array.from(new Uint8Array(x),v=>v.toString(16).padStart(2,'0')).join(''):'';
const valid=(r,x)=>r?.size===x.bytes&&hex(r.checksums?.sha256)===x.id;
function key(id){return PREFIX+id+'.dci';}
export function makeRoute({enabled=false,maintenance=false,verify=verifyToken,allowOrigin=originOk,policy=LIMITS}={}){
  // enabled is fixed in entrypoint, not switched by a remote request.
  return async(request,env)=>{
    try{
      const u=new URL(request.url);
      if(!allowOrigin(u.origin)||u.search||u.hash)return fail(404,'NOT_FOUND');
      const m=/^\/v1\/(status|acquire|renew|release|replica-status|replica-manifest|replica-budget|retention-preview|replica-upload|replica-object|gc-status|gc-open|gc-attest|gc-arm|gc-step|gc-close|gc-abort)(?:\/([a-f0-9]{64}))?$/.exec(u.pathname);
      if(!m||Boolean(m[2])!==(m[1]==='replica-object'))return fail(404,'NOT_FOUND');
      const action=m[1],method=action==='replica-upload'?'PUT':action==='replica-object'?'GET':'POST';
      if(request.method!==method)return fail(405,'METHOD_NOT_ALLOWED');
      if(!configured(env))return fail(503,'COORDINATOR_NOT_CONFIGURED');
      const node=request.headers.get('x-sentinel-node'),expected=node==='oracle'?env.ORACLE_TOKEN:node==='termux'?env.TERMUX_TOKEN:null,token=/^Bearer ([0-9a-f]{64})$/.exec(request.headers.get('authorization')??'')?.[1];
      if(!expected||!token||!await verify(token,expected))return fail(401,'UNAUTHORIZED');
      const active=enabled&&env.REPLICA_UPLOADS==='enabled';
      if(!active&&action!=='status')return fail(503,'PRODUCTION_LOCKED');
      if(isGc(action)&&(!maintenance||env.MAINTENANCE_MODE!=='enabled'))return fail(503,'MAINTENANCE_LOCKED');
      const stub=env.SENTINEL.getByName(OBJECT_NAME),bucket=env.REPLICA_R2;
      if(action==='replica-object'){
        const r=await stub.internal(node,'read',{id:m[2]});if(r.status!==200)return respond(r);
        const obj=await bucket.get(key(m[2]));
        if(!valid(obj,r.body)||!obj?.body){await obj?.body?.cancel();return fail(503,'OBJECT_INTEGRITY');}
        return new Response(obj.body,{headers:{...hdr,'content-type':'application/octet-stream','content-length':String(obj.size)}});
      }
      if(action==='replica-upload'){
        if(request.headers.get('content-type')!=='application/octet-stream')return fail(415,'BINARY_REQUIRED');
        const h=request.headers.get('x-sentinel-frame');let x;
        if(!h||h.length>2048)return fail(400,'FRAME_INVALID');
        try{x=JSON.parse(h);}catch{return fail(400,'FRAME_INVALID');}
        if(!x||!hash(x.id)||!Number.isSafeInteger(x.bytes)||x.bytes<=0||x.bytes>policy.frame||String(x.bytes)!==request.headers.get('content-length'))return fail(413,'FRAME_LIMIT');
        if(!validFrame(x,policy)||x.keyId!==env.REPLICA_KEY_ID)return fail(400,'FRAME_INVALID');
        if(!await verifyProof(x,env.REPLICA_VERIFY_KEY))return fail(403,'CHECKPOINT_AUTH');
        const ticket=crypto.randomUUID(),pre=await stub.internal(node,'reserve',{frame:x,ticket});if(pre.status!==200)return respond(pre);
        const close=async()=>{try{await stub.internal(node,'finish',{ticket,id:x.id});}catch{}};
        // Never clear uncertain tickets after a failed R2 call. A delayed PUT
        // must not resurrect an object after GC verified its absence.

        let obj=await bucket.head(key(x.id));
        if(!obj){
          if(pre.body.duplicate){await close();return fail(503,'OBJECT_INTEGRITY');}
          let b;try{b=await body(request,x.bytes,x.bytes);}catch{await close();return fail(400,'BODY_LENGTH');}
          await bucket.put(key(x.id),b,{onlyIf:new Headers({'if-none-match':'*'}),sha256:Uint8Array.from(x.id.match(/../g),s=>parseInt(s,16)).buffer,storageClass:'Standard'});
          obj=await bucket.head(key(x.id));
        }else{try{await body(request,x.bytes,x.bytes,false);}catch{await close();return fail(400,'BODY_LENGTH');}}
        if(!valid(obj,x)){await close();return fail(503,'OBJECT_INTEGRITY');}
        return respond(await stub.internal(node,'confirm',{frame:x,ticket}));
      }
      if(!/^application\/json(?:;.*)?$/i.test(request.headers.get('content-type')??''))return fail(415,'JSON_REQUIRED');
      let input;try{input=JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(await body(request,2048)));}catch{return fail(400,'INVALID_JSON');}
      if(action==='gc-attest'){
        if(!validAttestation(input)||input.node!==node||input.keyId!==env.REPLICA_KEY_ID)return fail(400,'ATTESTATION_INVALID');
        if(!await verifyProof(input,env.REPLICA_VERIFY_KEY,proofStatement))return fail(403,'ATTESTATION_AUTH');
      }
      if(action==='gc-step'){
        if(!validOwner(input))return fail(400,'INVALID_FIELDS');
        const claim=await stub.internal(node,'gc-claim',input);if(claim.status!==200||claim.body.complete)return respond(claim);
        const item=claim.body;
        // The caller never supplies a deletion key. Only the durable plan
        // can select one confirmed retired ID. No prefix/list/bulk delete.
        if(!hash(item.id)||!Number.isSafeInteger(item.bytes)||item.bytes<=0)return fail(503,'GC_CANDIDATE_INVALID');
        const before=await bucket.head(key(item.id));
        if(before&&!valid(before,item))return fail(503,'GC_OBJECT_INTEGRITY');
        if(before)await bucket.delete(key(item.id));
        const after=await bucket.head(key(item.id));
        if(after!==null)return fail(503,'GC_DELETE_UNCONFIRMED');
        return respond(await stub.internal(node,'gc-ack',{...input,id:item.id}));
      }
      return respond(await stub.command(node,action,input));
    }catch{return fail(503,'COORDINATOR_UNAVAILABLE');}
  };
}
