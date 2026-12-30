import test from 'node:test';
import assert from 'node:assert/strict';
import {fixture,instance,digest} from './fixture.mjs';
import {attestMaintenance,restoreVerified} from '../client/checkpoint.mjs';
import {LIMITS} from '../coordinator/src/policy.mjs';
const DAY=86400000;
async function start(f,{withDelta=true}={}){
  const a=f.remote('oracle'),b=f.remote('termux'),owner=instance(),g=await a.lease('acquire',{instance:owner});
  const v={owner,epoch:g.epoch},first=f.building({...v,base:true});await a.upload(first.x,first.b);
  const olds=[first];if(withDelta){f.tick(1000);const d=f.building(v);await a.upload(d.x,d.b);olds.push(d);}
  f.tick(1000);const previous=f.building({...v,base:true});await a.upload(previous.x,previous.b);
  f.tick(1000);const current=f.building({...v,base:true});await a.upload(current.x,current.b);
  return {a,b,...v,olds,previous,current};
}
async function advance(f,v,ms=DAY){
  f.tick(ms);const owner=instance(),g=await v.a.lease('acquire',{instance:owner});return {...v,owner,epoch:g.epoch};
}
function ownerInput(v,job){return {job:job.job,instance:v.owner,epoch:v.epoch};}
async function open(v){
  const r=await v.a.gc('open',{job:instance(),instance:v.owner,epoch:v.epoch,head:v.current.x.id,previous:v.previous.x.id});return r.maintenance;
}
async function attest(f,v,j){
  const one=(remote,node)=>attestMaintenance({remote,key:f.aes,node,job:j,assertQuiescent:async()=>true});
  const a=await one(v.a,'oracle'),b=await one(v.b,'termux');await v.a.gc('attest',a);await v.b.gc('attest',b);return {a,b};
}
async function ready(f,v){const j=await open(v);await attest(f,v,j);await v.a.gc('arm',ownerInput(v,j));return j;}
async function drain(v,j){let released=0;for(let i=0;i<50;i++){const r=await v.a.gc('step',ownerInput(v,j));if(r.complete){await v.a.gc('close',ownerInput(v,j));return released;}released+=r.releasedBytes;}throw Error('TOO_MANY_STEPS');}
test('complete retired generation deleted only after both restores; capacity released exactly once; current and previous intact',async()=>{const f=fixture();try{
  let v=await start(f);v=await advance(f,v);const before=(await v.a.budget()).storage,job=await ready(f,v);
  assert.equal(job.items.length,2);assert.equal(job.generation,1);assert.equal(f.calls.delete,0);
  const released=await drain(v,job);assert.equal(released,v.olds.reduce((n,r)=>n+r.b.length,0));
  const after=(await v.a.budget()).storage;assert.equal(before.bytes-after.bytes,released);assert.equal(after.objects,2);assert.equal(f.calls.delete,2);
  const s=await v.a.gc('status');assert.equal(s.maintenance.phase,'complete');assert.equal(s.tombstones,2);
  for(const [target,row] of [['current',v.current],['previous',v.previous]])assert.equal((await restoreVerified({remote:v.b,key:f.aes,expectedHead:row.x.id,target})).dbHash,digest(row.raw));
  await assert.rejects(v.a.upload(v.olds[0].x,v.olds[0].b),/FRAME_RETIRED/);
}finally{f.close();}});
test('grace starts at retirement, not capture or commit; no safe generation before exactly 24h',async()=>{const f=fixture();try{
  let v=await start(f);v=await advance(f,v,DAY-1);await assert.rejects(open(v),/NO_SAFE_GENERATION/);assert.equal(f.calls.delete,0);
  f.tick(1);const j=await open(v);assert.equal(j.generation,1);await v.a.gc('abort',ownerInput(v,j));
}finally{f.close();}});
test('both signed evidence required, false signature or wrong node rejected, pending client cannot attest',async()=>{const f=fixture();try{
  let v=await start(f);v=await advance(f,v);const j=await open(v),input=ownerInput(v,j);
  await assert.rejects(v.a.gc('arm',input),/RESTORE_PROOFS_REQUIRED/);
  await assert.rejects(attestMaintenance({remote:v.a,key:f.aes,node:'oracle',job:j,assertQuiescent:async()=>false}),/QUEUE_NOT_QUIESCENT/);
  const a=await attestMaintenance({remote:v.a,key:f.aes,node:'oracle',job:j,assertQuiescent:async()=>true});
  await assert.rejects(v.a.gc('attest',{...a,proof:'0'.repeat(128)}),/ATTESTATION_AUTH/);
  await assert.rejects(v.b.gc('attest',a),/ATTESTATION_INVALID/);
  await v.a.gc('attest',a);await assert.rejects(v.a.gc('arm',input),/RESTORE_PROOFS_REQUIRED/);
  await assert.rejects(v.a.gc('step',input),/GC_REARM_REQUIRED/);assert.equal(f.calls.delete,0);
  await v.a.gc('abort',input);
}finally{f.close();}});
test('publication frozen through collecting and armed; abort allowed only preclaim; resume publication after abort',async()=>{const f=fixture();try{
  let v=await start(f,{withDelta:false});v=await advance(f,v);const j=await open(v);
  const n=f.building({owner:v.owner,epoch:v.epoch,base:true});await assert.rejects(v.a.upload(n.x,n.b),/MAINTENANCE_ACTIVE/);
  await v.a.gc('abort',ownerInput(v,j));await v.a.upload(n.x,n.b);assert.equal((await v.a.status()).head.id,n.x.id);
}finally{f.close();}});
test('lost delete receipt: physical deletion without logical release, restart then HEAD absence reconciles without repeat delete',async()=>{const f=fixture();try{
  let v=await start(f,{withDelta:false});v=await advance(f,v);const j=await ready(f,v),input=ownerInput(v,j),before=(await v.a.budget()).storage.bytes;
  f.deleteHook(()=>{f.deleteHook(null);throw Error('SIMULATED_LOST_DELETE_RECEIPT');});
  await assert.rejects(v.a.gc('step',input),/COORDINATOR_UNAVAILABLE/);assert.equal(f.calls.delete,1);assert.equal((await v.a.budget()).storage.bytes,before);
  await assert.rejects(v.a.gc('abort',input),/GC_ALREADY_CLAIMED/);
  f.reopen();assert.equal((await v.a.gc('status')).maintenance.items[0].claimed,1);
  assert.equal(await drain(v,j),v.olds[0].b.length);assert.equal(f.calls.delete,1);assert.equal((await v.a.budget()).storage.bytes,before-v.olds[0].b.length);
}finally{f.close();}});
test('authority lost after delete: old ack denied, new owner rearms pinned maintenance and reconciles',async()=>{const f=fixture();try{
  let v=await start(f,{withDelta:false});v=await advance(f,v);const j=await ready(f,v),before=(await v.a.budget()).storage.bytes;
  const other=instance();let epoch;
  f.deleteHook(async()=>{f.deleteHook(null);f.tick(120001);epoch=(await v.b.lease('acquire',{instance:other})).epoch;});
  await assert.rejects(v.a.gc('step',ownerInput(v,j)),/LEASE_NOT_OWNED/);
  assert.equal(f.calls.delete,1);assert.equal((await v.b.budget()).storage.bytes,before);
  const next={job:j.job,instance:other,epoch};await assert.rejects(v.b.gc('step',next),/GC_REARM_REQUIRED/);
  await attest(f,v,j);await v.b.gc('arm',next);
  const r=await v.b.gc('step',next);assert.equal(r.releasedBytes,v.olds[0].b.length);await v.b.gc('close',next);
  assert.equal(f.calls.delete,1);assert.equal((await v.b.budget()).storage.bytes,before-v.olds[0].b.length);
}finally{f.close();}});
test('object checksum mismatch blocks deletion and preserves reservation',async()=>{const f=fixture();try{
  let v=await start(f,{withDelta:false});v=await advance(f,v);const j=await ready(f,v),before=(await v.a.budget()).storage.bytes;
  const o=[...f.objects.values()][0];o.meta.checksums.sha256=new ArrayBuffer(32);
  await assert.rejects(v.a.gc('step',ownerInput(v,j)),/GC_OBJECT_INTEGRITY/);assert.equal(f.calls.delete,0);assert.equal((await v.a.budget()).storage.bytes,before);
}finally{f.close();}});
test('missing protected object prevents restoration evidence and deletion',async()=>{const f=fixture();try{
  let v=await start(f);v=await advance(f,v);const j=await open(v);
  for(const [k] of f.objects)if(k.includes(v.previous.x.id))f.objects.delete(k);
  await assert.rejects(attestMaintenance({remote:v.a,key:f.aes,node:'oracle',job:j,assertQuiescent:async()=>true}),/OBJECT_INTEGRITY/);
  await assert.rejects(v.a.gc('arm',ownerInput(v,j)),/RESTORE_PROOFS_REQUIRED/);assert.equal(f.calls.delete,0);
}finally{f.close();}});
test('ambiguous PUT ticket for confirmed generation protects the entire generation',async()=>{const f=fixture();try{
  const a=f.remote('oracle'),owner=instance(),g=await a.lease('acquire',{instance:owner}),v={owner,epoch:g.epoch};
  const first=f.building({...v,base:true});f.hook(()=>{f.hook(null);throw Error('AMBIGUOUS_PUT');});
  await assert.rejects(a.upload(first.x,first.b),/COORDINATOR_UNAVAILABLE/);await a.upload(first.x,first.b);
  f.tick(1000);const prev=f.building({...v,base:true});await a.upload(prev.x,prev.b);
  f.tick(1000);const current=f.building({...v,base:true});await a.upload(current.x,current.b);
  f.tick(DAY);const o=instance(),e=(await a.lease('acquire',{instance:o})).epoch;
  await assert.rejects(a.gc('open',{job:instance(),instance:o,epoch:e,head:current.x.id,previous:prev.x.id}),/NO_SAFE_GENERATION/);
  assert.equal((await a.gc('status')).openTickets,1);assert.equal(f.calls.delete,0);
}finally{f.close();}});
test('unconfirmed orphan with references protects affected older generation',async()=>{const f=fixture();try{
  const a=f.remote('oracle'),owner=instance(),g=await a.lease('acquire',{instance:owner}),v={owner,epoch:g.epoch};
  const old=f.building({...v,base:true});await a.upload(old.x,old.b);
  const pending=f.building({...v,base:true});f.hook(()=>{f.hook(null);throw Error('AMBIGUOUS_PUT');});
  await assert.rejects(a.upload(pending.x,pending.b),/COORDINATOR_UNAVAILABLE/);
  const previous=f.building({...v,base:true,expectedHead:old.x.id,generationOverride:2});await a.upload(previous.x,previous.b);
  const current=f.building({...v,base:true});await a.upload(current.x,current.b);
  f.tick(DAY);const o=instance(),e=(await a.lease('acquire',{instance:o})).epoch;
  await assert.rejects(a.gc('open',{job:instance(),instance:o,epoch:e,head:current.x.id,previous:previous.x.id}),/NO_SAFE_GENERATION/);
  assert.equal(f.calls.delete,0);
}finally{f.close();}});
test('concurrent GC steps may refer to same item but release quota only once',async()=>{const f=fixture();try{
  let v=await start(f,{withDelta:false});v=await advance(f,v);const j=await ready(f,v),input=ownerInput(v,j);
  let enter,release;const entered=new Promise(r=>{enter=r;}),hold=new Promise(r=>{release=r;});
  f.deleteHook(async()=>{f.deleteHook(null);enter();await hold;});
  const p=v.a.gc('step',input);await entered;
  let b;try{b=await v.a.gc('step',input);}finally{release();}
  const a=await p;assert.equal(a.releasedBytes+b.releasedBytes,v.olds[0].b.length);assert.equal(f.calls.delete,1);
  assert.equal((await v.a.gc('status')).tombstones,1);await v.a.gc('close',input);
}finally{f.close();}});
test('evidence expires; refresh and rearm required; arbitrary deletion key cannot be supplied',async()=>{const f=fixture();try{
  let v=await start(f,{withDelta:false});v=await advance(f,v);const j=await ready(f,v);
  await assert.rejects(v.a.gc('step',{...ownerInput(v,j),id:v.current.x.id}),/INVALID_FIELDS/);
  f.tick(300001);const owner=instance(),epoch=(await v.a.lease('acquire',{instance:owner})).epoch;v={...v,owner,epoch};
  await assert.rejects(v.a.gc('arm',ownerInput(v,j)),/RESTORE_PROOFS_REQUIRED/);assert.equal(f.calls.delete,0);
  await attest(f,v,j);await v.a.gc('arm',ownerInput(v,j));await drain(v,j);
}finally{f.close();}});
test('storage exhaustion: old generation released and a new base can be stored without exceeding cap',async()=>{const f=fixture({policy:{...LIMITS,objects:3}});try{
  let v=await start(f,{withDelta:false});v=await advance(f,v);const j=await ready(f,v);await drain(v,j);
  const n=f.building({owner:v.owner,epoch:v.epoch,base:true});await v.a.upload(n.x,n.b);assert.equal((await v.a.budget()).storage.objects,3);
}finally{f.close();}});
test('maintenance lock remains independent from replica uploads',async()=>{const f=fixture({maintenance:false});try{
  await start(f,{withDelta:false});await assert.rejects(f.remote('oracle').gc('status'),/MAINTENANCE_LOCKED/);assert.equal(f.calls.delete,0);
}finally{f.close();}});
test('duplicate confirmed frame with missing object is never recreated by delayed retry',async()=>{const f=fixture();try{
  const a=f.remote('oracle'),owner=instance(),g=await a.lease('acquire',{instance:owner}),r=f.building({owner,epoch:g.epoch,base:true});
  await a.upload(r.x,r.b);for(const [k] of f.objects)if(k.includes(r.x.id))f.objects.delete(k);
  await assert.rejects(a.upload(r.x,r.b),/OBJECT_INTEGRITY/);assert.equal(f.calls.put,1);assert.equal(f.objects.size,0);
  assert.equal((await a.gc('status')).openTickets,0);
}finally{f.close();}});
test('maintenance internal claim and acknowledgment are not public routes',async()=>{const f=fixture();try{
  assert.equal((await f.req('oracle','gc-claim')).status,404);
  assert.equal((await f.req('oracle','gc-ack')).status,404);
}finally{f.close();}});
