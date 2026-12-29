// A separate, explicitly requested synthetic campaign. It never reads a production
// database, deletes R2 objects or resets the persistent server quotas.
import {randomBytes,randomUUID} from 'node:crypto';
import {join} from 'node:path';
import {setTimeout as sleep} from 'node:timers/promises';
import {fixture,transaction} from './fixture.mjs';
import {scaleFixture,scaleChange,SCALE_RANGE} from './scale-fixture.mjs';
import {capture,temp,reconstruct} from './snapshot.mjs';
import {newStream,frameId,full,delta,apply} from './frames.mjs';
import {restoreRemote} from './r2-client.mjs';
import {PILOT_LIMITS,isPilotOrigin,PILOT_REVISION} from '../../coordinator/src/pilot-policy.mjs';
const check=(ok,code)=>{if(!ok)throw Error(code);};
const hex=(s,n)=>typeof s==='string'&&s.length===n&&/^[a-f0-9]+$/.test(s);
const hash=s=>hex(s,64);
const uuid=s=>typeof s==='string'&&/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(s);
const int=n=>Number.isSafeInteger(n)&&n>=0;
const headView=h=>h?{id:h.id,generation:h.generation}:null;
const sameHead=(a,b)=>(a?.id??null)===(b?.id??null)&&(a?.generation??null)===(b?.generation??null);
const headOk=h=>h===null||hash(h?.id)&&int(h.generation)&&h.generation>0;
const frameFields=['generation','stream','epoch','seq','id','parent','expectedHead','bytes'];
const sameFrame=(a,b)=>!!a&&!!b&&frameFields.every(k=>a[k]===b[k]);
const transient=new Set(['PILOT_NETWORK','COORDINATOR_UNAVAILABLE','HTTP_502','HTTP_504']);
export async function retryPilot(fn,wait=sleep){
  try{return await fn();}catch(e){if(!transient.has(e.message))throw e;await wait(750);return fn();}
}
function budgetOk(b){
  check(b.fixRevision===PILOT_REVISION,'PILOT_DO_VERSION_MISMATCH');
  for(const k of Object.keys(PILOT_LIMITS))check(b[k]===PILOT_LIMITS[k],'PILOT_POLICY_MISMATCH');
  for(const [k,max] of [['objects',b.maxObjects],['bytes',b.maxBytes],['attempts',b.maxAttempts],['reads',b.maxReads],['rpcRemaining',b.maxRpc]])
    check(int(b[k])&&b[k]<=max,'PILOT_BUDGET_INVALID');
}
async function expect(fn,code){try{await fn();}catch(e){if(e.message!==code)throw e;return;}throw Error('EXPECTED_REJECTION_MISSING');}
function unpack(s){
  check(hex(s?.key,64)&&hex(s.source?.stream,32)&&Array.isArray(s.source?.frames)&&s.source.frames.length===2,'PILOT_CHECKPOINT_INVALID');
  const key=Buffer.from(s.key,'hex'),frames=s.source.frames.map(decode);
  const a={stream:s.source.stream,epoch:1,baseId:frameId(frames[0])};
  const first=apply(null,frames[0],key,a).state;
  const last=apply(first,frames[1],key,a).state;
  return {key,first:first.db,last:last.db};
}
function decode(s){
  check(typeof s==='string'&&s.length<=Math.ceil(PILOT_LIMITS.maxFrameBytes/3)*4,'PILOT_FRAME_LIMIT');
  const b=Buffer.from(s,'base64');
  check(b.length>0&&b.length<=PILOT_LIMITS.maxFrameBytes&&b.toString('base64')===s,'PILOT_FRAME_INVALID');
  return b;
}
async function source(small,report){
  return temp(async dir=>{
    const path=join(dir,'synthetic.db'),db=(small?fixture:scaleFixture)(path),key=randomBytes(32),stream=newStream();
    try{
      const before=await capture(path);
      if(!small)check(before.length>=SCALE_RANGE.min&&before.length<=SCALE_RANGE.max,'SCALE_SIZE_INVALID');
      const a={stream,epoch:1},first=full(before,key,a);
      a.baseId=frameId(first);(small?transaction:scaleChange)(db);
      const after=await capture(path);
      const second=delta(apply(null,first,key,a).state,after,key);
      check(first.length<=PILOT_LIMITS.maxFrameBytes&&second?.length<=SCALE_RANGE.maxDelta,'SCALE_FRAME_LIMIT');
      report('4E: SQLite '+before.length+' B · base cifrada '+first.length+' B · delta '+second.length+' B');
      check(second,'PILOT_NO_CHANGE');
      return {key:key.toString('hex'),source:{stream,frames:[first,second].map(x=>x.toString('base64'))}};
    }finally{db.close();}
  });
}
function plan(node,s,raw,epoch){
  const stream=newStream(),generation=(s.startHead?.generation??0)+1,a={stream,epoch};
  const base=full(node==='oracle'?raw.first:raw.last,raw.key,a);a.baseId=frameId(base);
  const frames=[base];
  if(node==='oracle')frames.push(delta(apply(null,base,raw.key,a).state,raw.last,raw.key));
  let parent=null;
  return {epoch,frames:frames.map((b,seq)=>{
    check(b&&b.length<=PILOT_LIMITS.maxFrameBytes&&(!seq||b.length<=SCALE_RANGE.maxDelta),'PILOT_FRAME_LIMIT');
    const x={instance:s.instance,epoch,generation,stream,seq,id:frameId(b),parent,expectedHead:seq?parent:s.startHead?.id??null,bytes:b.length};
    parent=x.id;return {x,body:b.toString('base64')};
  }),replayed:false,oldDenied:false};
}
function validPlan(s,raw){
  const p=s.plan;
  check(p&&p.epoch===s.baseEpoch+1&&Array.isArray(p.frames)&&p.frames.length===(s.phase==='oracle'?2:1),'PILOT_BAD_PLAN');
  const a={stream:p.frames[0].x.stream,epoch:p.epoch,baseId:p.frames[0].x.id};
  let prior=null;
  const frames=p.frames.map(({x,body},seq)=>{
    const b=decode(body);
    check(x.id===frameId(b)&&x.instance===s.instance&&x.epoch===p.epoch&&x.stream===a.stream&&x.generation===(s.startHead?.generation??0)+1&&x.seq===seq&&x.bytes===b.length&&x.parent===prior&&x.expectedHead===(seq?prior:s.startHead?.id??null),'PILOT_BAD_PLAN');
    prior=x.id;return b;
  });
  return reconstruct(frames,raw.key,a,{headId:prior,sequence:frames.length-1}).then(v=>check(v.db.equals(raw.last),'PILOT_BAD_PLAN'));
}
function allowedHead(h,s){
  return sameHead(headView(h),s.startHead)||s.plan?.frames.some(f=>sameFrame(h,f.x));
}
function checkState(s,origin){
  check(s?.schema===1&&s.origin===origin&&['oracle','termux','final','done'].includes(s.phase)&&int(s.baseEpoch)&&int(s.rebases)&&s.rebases<=2&&headOk(s.startHead)&&uuid(s.instance)&&uuid(s.termuxInstance),'PILOT_CHECKPOINT_INVALID');
  budgetOk(s.baseline);
}
export async function runResume({oracle,termux,origin,record,save,startNew=false,smallForTest=false,report=()=>{},wait=sleep}){
  check(isPilotOrigin(origin),'PILOT_HOST_REQUIRED');
  const retry=fn=>retryPilot(fn,wait);
  // Stable, read-only handshake across both credentials before any authority change.
  const budget=await retry(()=>oracle.budget());budgetOk(budget);
  const l0=await retry(()=>oracle.lease('status')),h0=await retry(()=>termux.status());
  await wait(1500);
  const l1=await retry(()=>termux.lease('status')),h1=await retry(()=>oracle.status());
  check(l0.owner===l1.owner&&l0.epoch===l1.epoch&&sameHead(headView(h0.head),headView(h1.head)),'PILOT_UNSTABLE');
  report('4E: Worker y Durable Object revisados; preflight estable.');
  check(budget.rpcRemaining>=18,'PILOT_HEADROOM_LOW');
  let s=record;
  if(!s){
    check(startNew,'PILOT_CHECKPOINT_REQUIRED');
    check(l1.owner===null,'PILOT_BUSY_WAIT');
    // Scale starts on a brand-new dedicated pilot only; cannot replace an older campaign.
    check(l1.epoch===0&&budget.objects===0&&budget.bytes===0&&budget.attempts===0&&budget.reads===0&&h1.head===null,'SCALE_PILOT_ALREADY_USED');
    check(budget.maxObjects-budget.objects>=3&&budget.maxAttempts-budget.attempts>=4&&budget.maxBytes-budget.bytes>=3*PILOT_LIMITS.maxFrameBytes&&budget.rpcRemaining>=60,'PILOT_HEADROOM_LOW');
    s={schema:1,origin,profile:smallForTest?'small-test':'scale',phase:'oracle',baseEpoch:l1.epoch,startHead:headView(h1.head),instance:randomUUID(),termuxInstance:randomUUID(),rebases:0,baseline:budget,baselineEpoch:l1.epoch,plan:null,verified:false,oracleProof:null,...await source(smallForTest,report)};
    save(s);
    report('4E: checkpoint sintético privado creado; cuotas anteriores conservadas.');
  }
  checkState(s,origin);
  check(s.profile===(smallForTest?'small-test':'scale'),'SCALE_PROFILE_MISMATCH');
  if(s.phase==='done')throw Error('PILOT_ALREADY_DONE');
  const raw=unpack(s);
  if(!smallForTest)check(raw.first.length>=SCALE_RANGE.min&&raw.first.length<=SCALE_RANGE.max&&raw.last.length>=SCALE_RANGE.min&&raw.last.length<=SCALE_RANGE.max,'SCALE_SIZE_INVALID');
  const renew=async(r,p)=>{const g=await retry(()=>r.lease('renew',{instance:s.instance,epoch:p.epoch}));check(g.granted&&g.epoch===p.epoch&&g.instance===s.instance,'PILOT_LEASE_INVALID');};
  const release=async(r,p)=>{
    const l=await retry(()=>r.lease('status'));
    check(l.epoch===p.epoch,'PILOT_FOREIGN_EPOCH');
    if(l.owner===null)return;
    check(l.owner===s.phase,'PILOT_FOREIGN_OWNER');
    try{const x=await r.lease('release',{instance:s.instance,epoch:p.epoch});check(x.released===true&&x.owner===null,'PILOT_RELEASE_FAILED');}
    catch(e){
      if(!transient.has(e.message))throw e;
      const x=await retry(()=>r.lease('status'));
      if(x.epoch===p.epoch&&x.owner===null)return;
      throw e;
    }
  };
  async function phase(node){
    const r=node==='oracle'?oracle:termux,other=node==='oracle'?termux:oracle;
    report('4E: fase '+node.toUpperCase()+' · comprobando autoridad y cabeza.');
    let l=await retry(()=>r.lease('status')),h=(await retry(()=>r.status())).head;
    check(allowedHead(h,s),'PILOT_FOREIGN_HEAD');
    check(l.epoch===s.baseEpoch||l.epoch===s.baseEpoch+1,'PILOT_FOREIGN_EPOCH');
    check(l.owner===null||l.owner===node&&l.epoch===s.baseEpoch+1,'PILOT_FOREIGN_OWNER');
    if(s.plan)await validPlan(s,raw);
    const last=()=>s.plan?.frames.at(-1)?.x;
    if(s.verified)check(sameFrame(h,last())&&l.epoch===s.plan.epoch,'PILOT_FOREIGN_HEAD');
    if(!s.verified&&s.plan&&sameFrame(h,last())&&(node==='oracle'?s.plan.replayed:s.plan.oldDenied)){
      // A lost receipt or expired lease after final commit: verify without reupload.
      if(node==='termux'){const x=await retry(()=>r.status());check(x.previousHead?.id===s.oracleProof.lastId,'PILOT_PREVIOUS_HEAD');}
      check((await retry(()=>restoreRemote(other,raw.key,last().id))).db.equals(raw.last),'PILOT_RESTORE_MISMATCH');
      s.verified=true;save(s);
    }
    if(!s.verified){
      if(l.owner===null&&l.epoch===s.baseEpoch+1){
        check(s.rebases<2,'PILOT_REBASE_LIMIT');
        s.rebases++;s.baseEpoch=l.epoch;s.startHead=headView(h);s.plan=null;save(s);
        report('4E: permiso expirado; nueva generación limitada, sin borrar objetos.');
      }
      if(node==='oracle'&&l.epoch===0)await expect(()=>termux.lease('acquire',{instance:s.termuxInstance}),'PRIMARY_NOT_INITIALIZED');
      const g=await retry(()=>r.lease('acquire',{instance:s.instance}));
      check(g.granted===true&&g.instance===s.instance&&g.epoch===s.baseEpoch+1,'PILOT_LEASE_INVALID');
      if(!s.plan){s.plan=plan(node,s,raw,g.epoch);save(s);}
      await validPlan(s,raw);
      const p=s.plan;
      if(node==='oracle')await expect(()=>termux.lease('acquire',{instance:s.termuxInstance}),'LEASE_HELD');
      else if(!p.oldDenied){
        const f=s.oracleProof.frame;
        await expect(()=>oracle.upload(f.x,decode(f.body)),'LEASE_NOT_OWNED');
        p.oldDenied=true;save(s);
      }
      h=(await retry(()=>r.status())).head;
      check(allowedHead(h,s),'PILOT_FOREIGN_HEAD');
      for(const [i,f] of p.frames.entries()){
        if(sameFrame(h,p.frames.at(-1).x))break;
        if(!sameFrame(h,f.x)){
          check((h?.id??null)===f.x.expectedHead,'PILOT_FOREIGN_HEAD');
          await renew(r,p);await retry(()=>r.upload(f.x,decode(f.body)));h=f.x;
        }
        if(node==='oracle'&&i===0&&!p.replayed){
          await renew(r,p);await retry(()=>r.upload(f.x,decode(f.body)));
          p.replayed=true;save(s);
        }
      }
      // A one-frame Termux plan must actually have the prior Oracle head.
      if(node==='termux'){const x=await retry(()=>r.status());check(x.previousHead?.id===s.oracleProof.lastId,'PILOT_PREVIOUS_HEAD');}
      check((await retry(()=>restoreRemote(other,raw.key,last().id))).db.equals(raw.last),'PILOT_RESTORE_MISMATCH');
      s.verified=true;save(s);
    }
    report('4E: fase '+node.toUpperCase()+' · liberando permiso.');
    await release(r,s.plan);
    report(node==='oracle'?'4E ORACLE: base, delta, reintento exacto y restauración OK.':'4E TERMUX: autoridad anterior bloqueada, nueva base y restauración OK.');
    if(node==='oracle'){
      s.oracleProof={frame:s.plan.frames.at(-1),lastId:last().id,epoch:s.plan.epoch};
      s.phase='termux';s.baseEpoch=s.plan.epoch;s.startHead=headView(last());s.instance=s.termuxInstance;s.plan=null;s.verified=false;
    }else{
      s.phase='final';s.finalHead=headView(last());s.finalEpoch=s.plan.epoch;
    }
    save(s);
  }
  if(s.phase==='oracle')await phase('oracle');
  if(s.phase==='termux')await phase('termux');
  check(s.phase==='final','PILOT_CHECKPOINT_INVALID');
  const final=await retry(()=>oracle.lease('status')),h=(await retry(()=>termux.status())).head,b=await retry(()=>oracle.budget());budgetOk(b);
  check(final.owner===null&&final.epoch===s.finalEpoch&&sameHead(headView(h),s.finalHead),'PILOT_FINAL_STATE');
  check(b.objects>=s.baseline.objects+3&&b.attempts>=s.baseline.attempts+4&&b.bytes>=s.baseline.bytes&&int(s.baselineEpoch)&&s.finalEpoch>=s.baselineEpoch+2,'PILOT_BUDGET_MISMATCH');
  // Explicit bound checks above and server-side caps remain cumulative.
  s.phase='done';save(s);
  report('R2 acumulado: '+b.objects+' objetos · '+b.bytes+' B · '+b.attempts+' intentos · '+b.reads+' lecturas');
  return b;
}
