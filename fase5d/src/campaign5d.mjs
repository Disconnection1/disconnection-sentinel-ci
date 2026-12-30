import {join} from 'node:path';
import {labRoot,launchWatchdog,makeSupervisor} from '../supervision/src/lab.mjs';
import {lab} from '../pair/tests/fixture.mjs';
import {preparePair,restorePair,accept} from './recovery.mjs';
import {CHUNK} from './descriptor.mjs';
import {check} from '../supervision/src/common.mjs';
import {DatabaseSync} from 'node:sqlite';
import {rmSync} from 'node:fs';
export async function campaign({api,master,root=labRoot(),report=()=>{},large=true,preserveOnError=false}){
 let primary,standby,replacement,first,restored,complete=false,rows=0;
 try{
  const start=accept(await api.control('oracle','status',{}));
  check(start.epoch===0&&start.head===null&&start.dbHead===null&&start.counts.objects===0,'CAMPAIGN_ALREADY_USED');
  primary=await launchWatchdog(root,'oracle');standby=await launchWatchdog(root,'termux');replacement=await launchWatchdog(root,'oracle');
  for(const [slot,w] of [['primary',primary],['standby',standby],['replacement',replacement]])accept(await api.control(w.role,'enroll',{slot,instance:w.instance,publicKey:w.publicKey}));
  function sup(w,onRestore){
   let grant,verified;
   const s=makeSupervisor({watchdog:w,request:(a,x,signal)=>api.control(w.role,a,x,signal),prepare:async g=>{
    grant=g;
    if(g.recovery)verified=await restorePair({master,grant:g,remote:api.remote(w.role,g),call:(a,x)=>api.pair(w.role,a,x),dir:join(root,'restore-'+w.instance),onRestore});
   }});
   return {s,get grant(){return grant;},get verified(){return verified;}};
  }
  async function publish(w,fixture){
   const g=w.grant,n=g.owner,auth={instance:g.instance,epoch:g.epoch},call=(a,x)=>api.pair(n,a,{...auth,...x});
   // Pair status uses the same authority and catalog.
   const p=await preparePair({fixture,master,grant:g,remote:api.remote(n,g),call:(a,x)=>a==='status'?api.control(n,'status',{}):call(a,x)});
   accept(await call('reserve',{descriptor:p.d}));
   check((await call('commit',{head:p.id})).error==='CHUNK_MISSING','PARTIAL_PUBLISHED');
   for(const [i,c] of p.d.chunks.entries()){
    const b=p.bytes.subarray(i*CHUNK,i*CHUNK+c.bytes),x={...auth,head:p.id,index:i};accept(await api.put(n,x,b));
    if(g.epoch===1&&i===0){const retry=accept(await api.put(n,x,b));check(retry.alreadyStored===true,'RETRY_NOT_RECONCILED');}
   }
   accept(await call('commit',{head:p.id}));check(accept(await call('commit',{head:p.id})).duplicate===true,'COMMIT_REPLAY');
   return p;
  }
  async function transfer(w,p,dest){
   const g=w.grant;accept(await api.pair(g.owner,'handoff',{instance:g.instance,epoch:g.epoch,head:p.id,to:dest.role,target:dest.instance}));
   const r=await api.control(dest.role,'acquire',{instance:dest.instance});check(!r.ok&&r.error==='PREVIOUS_STOP_UNPROVEN','DUAL_AUTHORITY');
   await w.s.stop();await w.s.confirm();
   report('FENCING · prueba de salida firmada · destino fijado');
  }
  first=await lab({large,realMailbox:true,sessionCount:32,auxCount:3});
  const o=sup(primary);await o.s.start();o.s.monitor();
  check((await api.control('termux','acquire',{instance:standby.instance})).ok===false,'DUAL_AUTHORITY');
  const p=await publish(o,first);report('ORACLE · '+p.d.bytes+' B · '+p.d.chunks.length+' fragmentos · duplicado reconciliado');
  await transfer(o,p,standby);await first.close();first=null;
  check((await api.control('oracle','acquire',{instance:primary.instance})).error==='INSTANCE_RETIRED','OLD_AUTHORITY');
  const t=sup(standby,async dir=>{restored=await lab({realMailbox:true,recoveredDir:dir});});
  await t.s.start();t.s.monitor();check(t.verified.dbHash===p.d.dbHash&&restored.s.db.prepare('SELECT count(*) n FROM example').get().n===1,'RESTORE_MISMATCH');
  report('TERMUX · SQLite y sesión verificadas · dummy iniciado después de validar');
  check((await api.control('oracle','acquire',{instance:replacement.instance})).ok===false,'DUAL_AUTHORITY');
  restored.s.change();
  const q=await publish(t,restored);await transfer(t,q,replacement);await restored.close();restored=null;
  const r=sup(replacement,async dir=>{const db=new DatabaseSync(join(dir,'db/disconnection.db'),{readOnly:true});try{rows=db.prepare('SELECT count(*) n FROM example').get().n;}finally{db.close();}});
  await r.s.start();check(rows===2&&r.verified.dbHash===q.d.dbHash&&r.verified.sessionFiles===p.d.sessionFiles,'FAILBACK_MISMATCH');
  await r.s.stop();await r.s.confirm();
  const status=accept(await api.control('oracle','status',{}));
  check(status.owner===null&&status.epoch===3&&!status.stopRequired&&status.head===q.id,'FINAL_STATE');
  report('RETORNO · ambas filas y sesión intactas · dueño ninguno · época 3');
  report('PRESUPUESTO · '+status.counts.objects+' objetos · '+status.counts.bytes+' B · '+status.counts.puts+' intentos · '+status.counts.gets+' lecturas · '+status.counts.rpc+' RPC');
  complete=true;return {status,rows,botStartAuthorized:false};
 }finally{
  await first?.close();await restored?.close();await Promise.allSettled([primary?.close(),standby?.close(),replacement?.close()]);
  if(complete||!preserveOnError)rmSync(root,{recursive:true,force:true});
 }
}
