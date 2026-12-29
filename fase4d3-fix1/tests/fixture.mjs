import {DatabaseSync} from 'node:sqlite';
import {createHash} from 'node:crypto';
import {initStore,execute} from '../coordinator/src/store.mjs';
import {route} from '../coordinator/src/http.mjs';
import {pilotRoute} from '../coordinator/src/pilot-http.mjs';
import {initPilot,executePilot} from '../coordinator/src/pilot-store.mjs';
import {PILOT_PROTOCOL,pilotProblem} from '../coordinator/src/pilot-policy.mjs';
export const NODE_A='a'.repeat(64),NODE_B='b'.repeat(64),INSTANCE='aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',INSTANCE_B='bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb';
export const hash=b=>createHash('sha256').update(b).digest('hex');
export function fixture({pilot=false}={}){
  const db=new DatabaseSync(':memory:');let time=1000,hook=null;
  const sql={exec(q,...a){const s=db.prepare(q);if(q.startsWith('SELECT'))return {toArray:()=>s.all(...a)};s.run(...a);return {toArray:()=>[]};}};
  const storage={sql,transactionSync(fn){db.exec('BEGIN IMMEDIATE');try{const v=fn();db.exec('COMMIT');return v;}catch(e){db.exec('ROLLBACK');throw e;}}};
  if(pilot)initPilot(sql);else initStore(sql);
  const calls={head:0,put:0,get:0},objects=new Map();
  const bucket={
    async head(k){calls.head++;return objects.get(k)?.meta??null;},
    async put(k,b,opts){calls.put++;if(objects.has(k)&&opts.onlyIf?.get('if-none-match')==='*')return null;
      const body=Buffer.from(b);if(hash(body)!==Buffer.from(opts.sha256).toString('hex'))throw Error('CHECKSUM');
      const meta={size:body.length,checksums:{sha256:Uint8Array.from(Buffer.from(hash(body),'hex')).buffer}};
      objects.set(k,{meta,body});await hook?.();return meta;},
    async get(k){calls.get++;const x=objects.get(k);return x?{...x.meta,body:new Response(x.body).body}:null;}
  };
  const doEnv={PILOT_PROTOCOL,REPLICA_UPLOADS:'enabled',REPLICA_R2:bucket};
  const doCall=(node,action,input,internal=false)=>{
    const error=pilotProblem(doEnv,'DO');
    return error?{status:503,body:{ok:false,error}}:executePilot(storage,node,action,input,()=>time,{internal});
  };
  const env={PILOT_PROTOCOL,ORACLE_TOKEN:NODE_A,TERMUX_TOKEN:NODE_B,REPLICA_UPLOADS:'enabled',REPLICA_R2:bucket,SENTINEL:{getByName(){return {
    command:(node,action,input)=>pilot?doCall(node,action,input):execute(storage,node,action,input,()=>time,{enabled:false}),
    upload:(node,action,input)=>pilot?doCall(node,action,input,true):execute(storage,node,action,input,()=>time,{internal:true,enabled:env.REPLICA_UPLOADS==='enabled'&&!!env.REPLICA_R2})
  };}}};
  const transport=async(url,opts)=>(pilot?pilotRoute:route)(new Request(url,opts),env,async(a,b)=>a===b);
  return {db,objects,calls,env,doEnv,transport,close:()=>db.close(),tick:n=>{time+=n;},hook:x=>{hook=x;},
    command:(node,action,input={})=>execute(storage,node,action,input,()=>time,{enabled:false}),
    reserve:(node,input)=>execute(storage,node,'reserve',input,()=>time,{internal:true,enabled:true})};
}
