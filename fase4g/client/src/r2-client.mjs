import {isPilotOrigin,PILOT_LIMITS,PILOT_REVISION} from '../../coordinator/src/pilot-policy.mjs';
import {frameId,MAX_CHAIN} from './frames.mjs';
import {authorityOk,requireOk} from './journal.mjs';
import {reconstruct} from './snapshot.mjs';
const hash=x=>typeof x==='string'&&/^[a-f0-9]{64}$/.test(x);
const MAX=34*1024*1024;
async function readBounded(res,limit){
  const n=res.headers.get('content-length');
  requireOk(n===null||/^\d+$/.test(n)&&Number(n)<=limit,'RESPONSE_LIMIT');
  requireOk(res.body,'RESPONSE_EMPTY');
  const reader=res.body.getReader(),chunks=[];let size=0;
  try{for(;;){const {done,value}=await reader.read();if(done)break;size+=value.byteLength;
    if(size>limit){await reader.cancel();throw Error('RESPONSE_LIMIT');}chunks.push(Buffer.from(value));
  }}finally{reader.releaseLock();}
  return Buffer.concat(chunks,size);
}
// No default network transport. Pilot mode permits only the separate pilot Worker.
// Existing local-only tests keep the original restriction.
export function createRemote({origin,node,token,transport,pilot=false,requireFix=false}){
  const u=new URL(origin);
  requireOk(pilot?isPilotOrigin(origin):u.protocol==='http:'&&u.hostname==='127.0.0.1'&&u.port&&u.pathname==='/'&&!u.search&&!u.hash&&!u.username&&!u.password,pilot?'PILOT_HOST_REQUIRED':'LOCAL_ONLY');
  const maxFrame=pilot?PILOT_LIMITS.maxFrameBytes:MAX;
  requireOk(['oracle','termux'].includes(node)&&hash(token)&&typeof transport==='function','CLIENT_CONFIG');
  async function request(path,method,headers={},body){
    let res;
    try{res=await transport(u.origin+'/v1/'+path,{method,headers:{...headers,authorization:'Bearer '+token,'x-sentinel-node':node},body,redirect:'error',signal:AbortSignal.timeout(pilot&&(method==='PUT'||path.startsWith('replica-object/'))?60000:30000)});}
    catch(e){if(pilot&&!(e instanceof Error&&/^[A-Z0-9_]{1,60}$/.test(e.message)))throw Error('PILOT_NETWORK');throw e;}
    if(!res.ok){
      let code=pilot?'HTTP_'+res.status:'REMOTE_FAILURE';
      try{const e=JSON.parse((await readBounded(res,4096)).toString());if(/^[A-Z0-9_]{1,60}$/.test(e.error))code=e.error;}catch{}
      throw Error(code);
    }
    if(requireFix&&res.headers.get('x-sentinel-pilot-revision')!==PILOT_REVISION){await res.body?.cancel();throw Error('PILOT_EDGE_VERSION_MISMATCH');}
    return res;
  }
  async function json(path,method='POST',input={}){
    const res=await request(path,method,method==='POST'?{'content-type':'application/json'}:{},method==='POST'?JSON.stringify(input):undefined);
    const body=JSON.parse((await readBounded(res,65536)).toString());
    requireOk(body.ok===true,'REMOTE_FAILURE');return body;
  }
  return {
    lease:(action,input={})=>{requireOk(['status','acquire','renew','release'].includes(action),'LEASE_ACTION');return json(action,'POST',input);},
    status:()=>json('replica-status'),
    budget:()=>json('replica-budget','GET'),
    manifest:headId=>{requireOk(hash(headId),'HEAD_INVALID');return json('replica-manifest','POST',{headId});},
    async upload(x,bytes){
      requireOk(Buffer.isBuffer(bytes)&&bytes.length===x.bytes&&bytes.length<=maxFrame&&frameId(bytes)===x.id,'FRAME_INVALID');
      const res=await request('replica-upload','PUT',{'content-type':'application/octet-stream','content-length':String(bytes.length),'x-sentinel-frame':JSON.stringify(x)},bytes);
      const r=JSON.parse((await readBounded(res,4096)).toString());
      requireOk(r.ok===true&&r.storageVerified===true&&r.head&&['generation','stream','epoch','seq','id','parent','expectedHead','bytes'].every(k=>r.head[k]===x[k]),'RECEIPT_MISMATCH');
      return r;
    },
    async get(id,expectedBytes){
      requireOk(hash(id)&&Number.isSafeInteger(expectedBytes)&&expectedBytes>0&&expectedBytes<=maxFrame,'FRAME_INVALID');
      const res=await request('replica-object/'+id,'GET');
      requireOk(res.headers.get('content-type')==='application/octet-stream','RESPONSE_TYPE');
      const b=await readBounded(res,expectedBytes);
      requireOk(b.length===expectedBytes&&frameId(b)===id,'READBACK_FAILED');return b;
    }
  };
}
export async function drainRemote(q,remote,a,{now=Date.now(),hook=()=>{}}={}){
  authorityOk(a);
  requireOk(Number.isSafeInteger(a.generation)&&a.generation>0&&typeof a.instance==='string'&&(a.expectedHead===null||hash(a.expectedHead)),'AUTHORITY_INVALID');
  const c=q.claim(now);if(c.status!=='ready')return c;
  const x={instance:a.instance,epoch:a.epoch,generation:a.generation,stream:a.stream,seq:c.seq,id:c.id,parent:c.parent,expectedHead:c.seq===0?a.expectedHead:c.parent,bytes:c.body.length};
  await remote.upload(x,c.body);await hook('published',c);
  const b=await remote.get(c.id,c.body.length);
  requireOk(b.equals(c.body),'READBACK_FAILED');
  await hook('verified',c);
  // Recheck current head before accepting; failed readback leaves durable pending ciphertext.
  const state=await remote.status();requireOk(state.head?.id===c.id,'HEAD_CHANGED');
  q.acknowledge({stream:a.stream,epoch:a.epoch,baseId:a.baseId,id:c.id,seq:c.seq});
  return {status:'confirmed',id:c.id,seq:c.seq};
}
export async function restoreRemote(remote,key,headId){
  const m=await remote.manifest(headId),h=m.head;
  requireOk(h?.id===headId&&Number.isSafeInteger(h.seq)&&h.seq>=0&&h.seq<=MAX_CHAIN&&Array.isArray(m.frames)&&m.frames.length===h.seq+1,'MANIFEST_INVALID');
  const a={stream:h.stream,epoch:h.epoch,baseId:m.frames[0]?.id};authorityOk(a);
  let total=0;const frames=[];
  for(let i=0;i<m.frames.length;i++){
    const f=m.frames[i];
    requireOk(f.seq===i&&f.stream===h.stream&&f.epoch===h.epoch&&f.generation===h.generation&&f.parent===(i?m.frames[i-1].id:null)&&hash(f.id)&&Number.isSafeInteger(f.bytes)&&f.bytes>0&&f.bytes<=MAX&&(total+=f.bytes)<=64*1024*1024,'MANIFEST_INVALID');
    frames.push(await remote.get(f.id,f.bytes));
  }
  return reconstruct(frames,key,a,{headId,sequence:h.seq});
}
