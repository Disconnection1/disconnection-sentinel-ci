import {DatabaseSync} from 'node:sqlite';
import {randomBytes,createHash,randomUUID} from 'node:crypto';
import {mkdtempSync,rmSync,readFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {init,execute} from '../coordinator/src/store.mjs';
import {makeRoute} from '../coordinator/src/http.mjs';
import {PROTOCOL,LIMITS} from '../coordinator/src/policy.mjs';
import {keyId,signFrame,publicKeyHex} from '../client/checkpoint.mjs';
import {full,delta,apply,newStream} from '../client/frames.mjs';
export const digest=b=>createHash('sha256').update(b).digest('hex');
export const instance=()=>randomUUID();
export function fixture({policy=LIMITS,enabled=true,maintenance=true}={}){
  const root=mkdtempSync(join(tmpdir(),'sentinel4i-')),path=join(root,'coordinator.db');
  const aes=randomBytes(32),tokens={oracle:randomBytes(32).toString('hex'),termux:randomBytes(32).toString('hex')};
  let db,storage,t=Date.UTC(2026,11,29),hook=null,deleteHook=null;
  function reopen(){
    db?.close();db=new DatabaseSync(path);
    const sql={exec(q,...args){const s=db.prepare(q);return q.startsWith('SELECT')?{toArray:()=>s.all(...args)}:(s.run(...args),{toArray:()=>[]});}};
    storage={sql,transactionSync(fn){db.exec('BEGIN IMMEDIATE');try{const r=fn();db.exec('COMMIT');return r;}catch(e){db.exec('ROLLBACK');throw e;}}};init(sql);
  }
  reopen();
  const objects=new Map(),calls={head:0,put:0,get:0,delete:0};
  const bucket={async head(k){calls.head++;return objects.get(k)?.meta??null;},
    async put(k,b,opts){calls.put++;if(objects.has(k)&&opts.onlyIf?.get('if-none-match')==='*')return null;const body=Buffer.from(b);if(digest(body)!==Buffer.from(opts.sha256).toString('hex'))throw Error('CHECKSUM');const meta={size:body.length,checksums:{sha256:Uint8Array.from(Buffer.from(digest(body),'hex')).buffer}};objects.set(k,{body,meta});await hook?.();return meta;},
    async delete(k){calls.delete++;objects.delete(k);await deleteHook?.();},
    async get(k){calls.get++;const x=objects.get(k);return x?{...x.meta,body:new Response(x.body).body}:null;}
  };
  const env={ORACLE_TOKEN:tokens.oracle,TERMUX_TOKEN:tokens.termux,REPLICA_KEY_ID:keyId(aes),REPLICA_VERIFY_KEY:publicKeyHex(aes),REPLICA_PROTOCOL:PROTOCOL,REPLICA_UPLOADS:'enabled',MAINTENANCE_MODE:'enabled',REPLICA_R2:bucket,SENTINEL:{getByName(){return {command:(n,a,x)=>execute(storage,n,a,x,t,{enabled:enabled&&env.REPLICA_UPLOADS==='enabled',keyId:env.REPLICA_KEY_ID,policy}),internal:(n,a,x)=>execute(storage,n,a,x,t,{enabled:enabled&&env.REPLICA_UPLOADS==='enabled',keyId:env.REPLICA_KEY_ID,policy,internal:true})};}}};
  const route=makeRoute({enabled,maintenance,verify:async(a,b)=>a===b,policy}),origin='https://disconnection-sentinel-replica.test.workers.dev';
  async function req(node,path,input={},binary=null,token=tokens[node],overrides={}){
    const meta=binary?input:null,headers={authorization:'Bearer '+token,'x-sentinel-node':node,'content-type':binary?'application/octet-stream':'application/json',...(binary?{'content-length':String(binary.length),'x-sentinel-frame':JSON.stringify(meta)}:{}),...overrides};
    const method=binary?'PUT':path.startsWith('replica-object/')?'GET':'POST';
    return route(new Request(origin+'/v1/'+path,{method,headers,body:method==='GET'?undefined:binary??JSON.stringify(input)}),env);
  }
  async function json(node,path,input={},binary=null){const r=await req(node,path,input,binary),b=await r.json();if(!r.ok)throw Error(b.error);return b;}
  const remote=node=>({status:()=>json(node,'replica-status'),manifest:headId=>json(node,'replica-manifest',{headId}),get:async(id,bytes)=>{const r=await req(node,'replica-object/'+id);if(!r.ok)throw Error((await r.json()).error);const b=Buffer.from(await r.arrayBuffer());if(b.length!==bytes)throw Error('BYTES');return b;},upload:(x,b)=>json(node,'replica-upload',x,b),lease:(a,x={})=>json(node,a,x),budget:()=>json(node,'replica-budget'),gc:(a,x={})=>json(node,'gc-'+a,x),preview:headId=>json(node,'retention-preview',{headId})});
  const source=join(root,'synthetic.db'),s=new DatabaseSync(source);
  s.exec('CREATE TABLE a(id INTEGER PRIMARY KEY,v TEXT); CREATE TABLE b(id INTEGER PRIMARY KEY,a INTEGER NOT NULL REFERENCES a(id)); INSERT INTO a VALUES(1,\'synthetic\'); INSERT INTO b VALUES(1,1);');
  let generation=0,last=null,state=null;
  function building({owner,epoch,base=false,capture=t,expectedHead=last,generationOverride=null}){
    s.prepare('UPDATE a SET v=? WHERE id=1').run(randomUUID());const raw=readFileSync(source);
    let b,meta;
    if(base){generation=generationOverride??generation+1;const stream=newStream();b=full(raw,aes,{stream,epoch});meta={instance:owner,epoch,generation,stream,seq:0,parent:null,expectedHead,capturedAt:capture};}
    else{b=delta(state,raw,aes);meta={instance:owner,epoch,generation,stream:state.meta.stream,seq:state.meta.seq+1,parent:last,expectedHead:last,capturedAt:capture};}
    const x=signFrame(aes,b,meta);
    const next=apply(base?null:state,b,aes,{stream:x.stream,epoch,baseId:base?x.id:state.baseId});state?.db.fill(0);state=next.state;last=x.id;
    return {x,b,raw};
  }
  return {aes,env,tokens,route,req,json,remote,objects,calls,building,now:()=>t,tick:n=>{t+=n;},hook:h=>{hook=h;},deleteHook:h=>{deleteHook=h;},reopen,
    rows:()=>db.prepare('SELECT * FROM frames ORDER BY generation,seq').all(),close(){state?.db.fill(0);aes.fill(0);s.close();db.close();rmSync(root,{recursive:true,force:true});}};
}
