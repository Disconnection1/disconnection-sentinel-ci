import {join} from 'node:path';
import {setTimeout as sleep} from 'node:timers/promises';
import {DatabaseSync} from 'node:sqlite';
import {rmSync} from 'node:fs';
import {labRoot,launchWatchdog,makeSupervisor} from '../supervision/src/lab.mjs';
import {lab} from '../pair/tests/fixture.mjs';
import {preparePair,restorePair,accept} from './recovery.mjs';
import {CHUNK} from './descriptor.mjs';
import {check,bootMs,roleOk} from '../supervision/src/common.mjs';

const targetSlot=epoch=>epoch===1?'standby':'replacement';
export async function splitTrial({role,api,master,root=labRoot(),report=()=>{},large=false,signal,pollMs=2000,waitMs=120000,preserveOnError=false}){
 check(roleOk(role)&&pollMs>=100&&waitMs<=180000,'TRIAL_CONFIG');
 let primary,standby,replacement,fixture,complete=false,rows=0,activeSup;
 const abort=()=>check(!signal?.aborted,'TRIAL_CANCELLED');
 const status=async()=>{abort();return accept(await api.control(role,'status',{},signal));};
 const clock=async()=>{const a=Date.now(),mono=bootMs(),s=await status(),b=Date.now(),elapsed=bootMs()-mono;check(elapsed<=5000&&Math.abs(b-a-elapsed)<250&&Math.abs(s.serverNow-(a+b)/2)<=1500,'HOST_CLOCK_OR_NETWORK');return s;};
 async function wait(label,fn,max=waitMs){
  const end=bootMs()+max;
  for(;;){
   abort();check(bootMs()<end,'WAIT_'+label);
   const s=await status();
   if(s.stopRequired&&s.owner===null)throw Error('PREVIOUS_STOP_UNPROVEN');
   if(fn(s))return s;
   await sleep(pollMs,undefined,{signal}).catch(()=>{throw Error('TRIAL_CANCELLED');});
  }
 }
 function sup(w,onRestore){
  let grant,verified;
  const s=makeSupervisor({watchdog:w,request:(a,x,sig)=>api.control(role,a,x,sig),prepare:async g=>{
   abort();grant=g;
   if(g.recovery)verified=await restorePair({master,grant:g,remote:api.remote(role,g),call:(a,x)=>api.pair(role,a,x),dir:join(root,'restore-'+w.instance),onRestore});
   abort();
  }});
  return {s,get grant(){return grant;},get verified(){return verified;}};
 }
 async function enroll(slot,w){accept(await api.control(role,'enroll',{slot,instance:w.instance,publicKey:w.publicKey}));}
 async function observeDenied(w,epoch){
  const r=await api.control(role,'acquire',{instance:w.instance},signal);
  check(!r.ok&&r.error==='PREVIOUS_STOP_UNPROVEN','DUAL_AUTHORITY');
  const p=accept(await api.control(role,'probe-denied',{instance:w.instance,epoch},signal));check(p.denied===true&&p.epoch===epoch,'PROBE_NOT_CONFIRMED');
  report('ÉPOCA '+epoch+' · arranque simultáneo DENEGADO');
 }
 async function awaitTransfer(w,epoch){
  await wait('TRANSFER',s=>s.epoch===epoch&&s.owner===null&&!s.stopRequired&&s.transfer?.target===w.instance&&s.transfer?.to===role&&s.transfer?.stopped===true);
  abort();
 }
 async function start(w,onRestore){
  const h=sup(w,onRestore);activeSup=h;await h.s.start();h.s.monitor();abort();
  check(accept(await api.control(role,'mark-running',{instance:h.grant.instance,epoch:h.grant.epoch},signal)).running===true,'RUNNING_NOT_CONFIRMED');
  report(role.toUpperCase()+' · dummy autorizado en época '+h.grant.epoch);
  return h;
 }
 async function publish(w,epoch){
  abort();check(!w.s.reason&&w.grant.epoch===epoch,'SUPERVISOR_STOPPED');
  const ready=await wait('PROBE',s=>s.owner===role&&s.epoch===epoch&&s.ready&&s.running===w.grant.instance&&s.probe===s.roster[targetSlot(epoch)]);
  const dest=ready.probe,auth={instance:w.grant.instance,epoch},call=(a,x)=>api.pair(role,a,{...auth,...x});
  abort();check(!w.s.reason,'SUPERVISOR_STOPPED');
  const p=await preparePair({fixture,master,grant:w.grant,remote:api.remote(role,w.grant),call:(a,x)=>a==='status'?status():call(a,x)});
  accept(await call('reserve',{descriptor:p.d}));
  check((await call('commit',{head:p.id})).error==='CHUNK_MISSING','PARTIAL_PUBLISHED');
  for(const [index,c] of p.d.chunks.entries()){
   abort();check(!w.s.reason,'SUPERVISOR_STOPPED');
   const x={...auth,head:p.id,index},b=p.bytes.subarray(index*CHUNK,index*CHUNK+c.bytes);
   accept(await api.put(role,x,b));
   if(epoch===1&&index===0)check(accept(await api.put(role,x,b)).alreadyStored===true,'RETRY_NOT_RECONCILED');
  }
  accept(await call('commit',{head:p.id}));check(accept(await call('commit',{head:p.id})).duplicate===true,'COMMIT_REPLAY');
  report(role.toUpperCase()+' · par confirmado · '+p.d.bytes+' B · '+p.d.chunks.length+' fragmento(s)');
  abort();check(!w.s.reason,'SUPERVISOR_STOPPED');
  accept(await call('handoff',{head:p.id,to:role==='oracle'?'termux':'oracle',target:dest}));
  // The other device may acquire only after this process is observed exited
  // and the watchdog signs that fact. No release on timeout or ping.
  await w.s.stop();await w.s.confirm();activeSup=null;
  report(role.toUpperCase()+' · salida observada y prueba firmada · transferencia habilitada');
  if(fixture){await fixture.close();fixture=null;}
  return p;
 }
 async function restoreIntoFixture(dir){fixture=await lab({realMailbox:true,recoveredDir:dir});}
 try{
  const initial=await clock();check(initial.epoch===0&&initial.head===null&&initial.dbHead===null,'CAMPAIGN_ALREADY_USED');
  if(role==='oracle'){
   primary=await launchWatchdog(root,role);replacement=await launchWatchdog(root,role);
   await enroll('primary',primary);await enroll('replacement',replacement);
   report('ORACLE · dos identidades de ensayo inscritas · esperando Termux');
   await wait('ENROLLMENT',s=>s.epoch===0&&Object.keys(s.roster).length===3,Math.min(180000,waitMs+60000));
   await clock();fixture=await lab({large,realMailbox:true,sessionCount:32,auxCount:3});
   const p=await start(primary);await publish(p,1);
   const old=await api.control(role,'acquire',{instance:primary.instance});check(old.error==='INSTANCE_RETIRED','OLD_AUTHORITY');
   // Wait for the actual second host to restore and start, then attempt
   // a second authorized-role acquire which must fail.
   await wait('TERMUX_READY',s=>s.epoch===2&&s.owner==='termux'&&s.ready&&s.running===s.roster.standby);
   await observeDenied(replacement,2);
   await awaitTransfer(replacement,2);
   const r=await start(replacement,async dir=>{
    const db=new DatabaseSync(join(dir,'db/disconnection.db'),{readOnly:true});
    try{rows=db.prepare('SELECT count(*) n FROM example').get().n;check(rows===2,'RETURN_ROWS');}finally{db.close();}
   });
   check(r.verified?.sessionFiles===35&&r.verified.tables===2,'RETURN_SESSION');
   await r.s.stop();await r.s.confirm();activeSup=null;
   report('ORACLE · retorno verificado · 2 filas · 35 archivos de sesión sintética');
  }else{
   standby=await launchWatchdog(root,role);await enroll('standby',standby);
   report('TERMUX · identidad inscrita · esperando Oracle');
   await wait('ORACLE_READY',s=>s.epoch===1&&s.owner==='oracle'&&s.ready&&s.running===s.roster.primary,Math.min(180000,waitMs+60000));
   await observeDenied(standby,1);await awaitTransfer(standby,1);
   const t=await start(standby,restoreIntoFixture);
   check(t.verified?.sessionFiles===35&&fixture.s.db.prepare('SELECT count(*) n FROM example').get().n===1,'RESTORE_CONTENT');
   fixture.s.change();rows=fixture.s.db.prepare('SELECT count(*) n FROM example').get().n;check(rows===2,'CHANGE_ROWS');
   report('TERMUX · SQLite y sesión restauradas · cambio sintético persistido');
   await publish(t,2);
  }
  const s=await wait('FINAL_STATE',q=>q.epoch===3&&q.owner===null&&!q.stopRequired&&q.head!==null);
  check(s.counts.objects>0&&s.counts.bytes>0,'FINAL_STATE');
  complete=true;return {role,rows,status:s,botStartAuthorized:false};
 }finally{
  // On uncertain state close only our own children; keep signed local receipts.
  // No automatic remote release, no recover-on-restart.
  try{await activeSup?.s.stop('TRIAL_EXIT');}catch{}
  await Promise.allSettled([primary?.close(),standby?.close(),replacement?.close()]);
  try{await fixture?.close();}catch{}
  if(complete||!preserveOnError)rmSync(root,{recursive:true,force:true});
 }
}
