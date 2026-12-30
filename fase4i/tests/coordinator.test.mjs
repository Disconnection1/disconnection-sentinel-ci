import test from 'node:test';
import assert from 'node:assert/strict';
import {fixture,instance,digest} from './fixture.mjs';
import {LIMITS} from '../coordinator/src/policy.mjs';
import {restoreVerified,verifyStatement,signFrame} from '../client/checkpoint.mjs';
import {randomBytes} from 'node:crypto';
async function init(f){const a=f.remote('oracle'),b=f.remote('termux'),owner=instance(),g=await a.lease('acquire',{instance:owner});return {a,b,owner,epoch:g.epoch};}
async function base(f,v){const x=f.building({...v,base:true});await v.a.upload(x.x,x.b);return x;}
test('candidate production locked even if dashboard enabled; status requires distinct tokens',async()=>{const f=fixture({enabled:false});try{
  assert.equal((await f.remote('oracle').lease('status')).enabled,false);
  await assert.rejects(f.remote('oracle').lease('acquire',{instance:instance()}),/PRODUCTION_LOCKED/);
  const r=await f.req('oracle','status',{},null,f.tokens.termux);assert.equal(r.status,401);assert.equal(f.calls.put,0);
  f.env.TERMUX_TOKEN=f.env.ORACLE_TOKEN;assert.equal((await f.req('oracle','status')).status,503);
}finally{f.close();}});
test('initial standby refused, credentials cannot impersonate, internal route inaccessible',async()=>{const f=fixture();try{
  await assert.rejects(f.remote('termux').lease('acquire',{instance:instance()}),/PRIMARY_NOT_INITIALIZED/);
  assert.equal((await f.req('termux','status',{},null,f.tokens.oracle)).status,401);
  assert.equal((await f.req('oracle','confirm')).status,404);
  const {b}=await init(f);await assert.rejects(b.lease('acquire',{instance:instance()}),/LEASE_HELD/);
}finally{f.close();}});
test('base and delta, authenticated fresh capture, exact readback, no bot start permission',async()=>{const f=fixture();try{
  const v=await init(f);await base(f,v);f.tick(1000);
  const d=f.building(v);await v.a.upload(d.x,d.b);
  const r=await restoreVerified({remote:v.b,key:f.aes,expectedHead:d.x.id});
  assert.equal(r.dbHash,digest(d.raw));assert.equal(r.freshness,'claimed-fresh');assert.equal(r.sessionIncluded,false);assert.equal(r.botStartAuthorized,false);assert.equal(r.tables,2);
  assert.equal((await v.a.status()).captureProofVerified,false);
}finally{f.close();}});
test('lost receipt retry is idempotent across restart; all attempts accounted, no duplicate PUT',async()=>{const f=fixture();try{
  const v=await init(f),r=f.building({...v,base:true});await v.a.upload(r.x,r.b);f.reopen();
  assert.equal((await v.a.upload(r.x,r.b)).duplicate,true);assert.equal(f.calls.put,1);
  const b=await v.a.budget();assert.equal(b.storage.objects,1);assert.equal(b.quota.a,2);assert.equal(b.quota.b,4);
}finally{f.close();}});
test('direct bogus checksum cannot commit; orphan reservation stays charged',async()=>{const f=fixture();try{
  const v=await init(f),r=f.building({...v,base:true}),bad=Buffer.from(r.b);bad[20]^=1;
  await assert.rejects(v.a.upload(r.x,bad),/COORDINATOR_UNAVAILABLE/);
  assert.equal((await v.a.status()).head,null);assert.equal((await v.a.budget()).storage.objects,1);
  await v.a.upload(r.x,r.b);assert.equal(f.rows()[0].confirmed,1);
}finally{f.close();}});
test('lease expires during PUT; old confirmation and renewal denied, new base works; orphan protected',async()=>{const f=fixture();try{
  const v=await init(f),r=f.building({...v,base:true}),n=instance();
  f.hook(async()=>{f.tick(120001);await v.b.lease('acquire',{instance:n});f.hook(null);});
  await assert.rejects(v.a.upload(r.x,r.b),/LEASE_NOT_OWNED/);assert.equal((await v.b.status()).head,null);
  assert.equal(f.rows()[0].confirmed,0);
  await assert.rejects(v.a.lease('renew',{instance:v.owner,epoch:1}),/LEASE_NOT_OWNED/);
  await assert.rejects(v.b.get(r.x.id,r.x.bytes),/OBJECT_NOT_CONFIRMED/);
}finally{f.close();}});
test('conflicting frame metadata rejected and historical retry cannot move head backwards',async()=>{const f=fixture();try{
  const v=await init(f),r=await base(f,v);
  await assert.rejects(v.a.upload(signFrame(f.aes,r.b,{...r.x,capturedAt:r.x.capturedAt+1}),r.b),/RESERVATION_CONFLICT/);
  const d=f.building(v);await v.a.upload(d.x,d.b);
  await assert.rejects(v.a.upload(r.x,r.b),/HISTORIC_FRAME/);assert.equal((await v.a.status()).head.id,d.x.id);
}finally{f.close();}});
test('capture time rejects excessive future, older than previous head and stale admission',async()=>{const f=fixture();try{
  const v=await init(f),r=f.building({...v,base:true});await assert.rejects(v.a.upload(signFrame(f.aes,r.b,{...r.x,capturedAt:f.now()+5001}),r.b),/CAPTURE_TIME/);
  await assert.rejects(v.a.upload(signFrame(f.aes,r.b,{...r.x,capturedAt:f.now()-LIMITS.maxCaptureAge-1}),r.b),/CAPTURE_TIME/);
  await v.a.upload(r.x,r.b);const d=f.building(v);await assert.rejects(v.a.upload(signFrame(f.aes,d.b,{...d.x,capturedAt:r.x.capturedAt-1}),d.b),/CAPTURE_TIME/);
}finally{f.close();}});
test('authenticated but stale capture is not fresh; wrong key or forged proof rejected',async()=>{const f=fixture();try{
  const v=await init(f),r=await base(f,v);f.tick(120001);
  const out=await restoreVerified({remote:v.b,key:f.aes,expectedHead:r.x.id});assert.equal(out.freshness,'not-fresh');
  assert.throws(()=>verifyStatement(randomBytes(32),r.x),/CHECKPOINT_INVALID/);
  assert.throws(()=>verifyStatement(f.aes,{...r.x,capturedAt:r.x.capturedAt+1}),/CHECKPOINT_AUTH/);
}finally{f.close();}});
test('forged proof rejected before reservation or R2',async()=>{const f=fixture();try{
  const v=await init(f),r=f.building({...v,base:true});
  await assert.rejects(v.a.upload({...r.x,proof:'0'.repeat(128)},r.b),/CHECKPOINT_AUTH/);
  assert.equal((await v.a.budget()).storage.objects,0);assert.equal(f.calls.put,0);assert.equal((await v.a.status()).head,null);
}finally{f.close();}});
test('head changes during restore; missing object and corrupted content fail closed',async()=>{const f=fixture();try{
  const v=await init(f),r=await base(f,v),remote=v.b;
  let once=false;await assert.rejects(restoreVerified({remote:{...remote,get:async(id,n)=>{const b=await remote.get(id,n);if(!once){once=true;const d=f.building(v);await v.a.upload(d.x,d.b);}return b;}},key:f.aes,expectedHead:r.x.id}),/HEAD_CHANGED/);
  const h=(await remote.status()).head;await assert.rejects(restoreVerified({remote:{...remote,get:async()=>Buffer.alloc(1)},key:f.aes,expectedHead:h.id}),/FRAME_HASH/);
  const obj=[...f.objects.values()][0];obj.meta.checksums.sha256=new ArrayBuffer(32);await assert.rejects(remote.get(r.x.id,r.x.bytes),/OBJECT_INTEGRITY/);
}finally{f.close();}});
test('storage budget reserves before R2; separate vital control budget survives data saturation',async()=>{const p={...LIMITS,objects:1,dataDay:3};const f=fixture({policy:p});try{
  const v=await init(f);await base(f,v);const d=f.building(v);await assert.rejects(v.a.upload(d.x,d.b),/STORAGE_BUDGET/);
  assert.equal(f.calls.put,1);await assert.rejects(v.a.status(),/BUDGET_EXHAUSTED/);
  assert.equal((await v.a.lease('renew',{instance:v.owner,epoch:1})).granted,true);
}finally{f.close();}});
test('clock rollback denied; monthly cap persists restart and next UTC day; new month resets traffic not storage',async()=>{const f=fixture({policy:{...LIMITS,monthA:1}});try{
  const v=await init(f),r=await base(f,v);f.reopen();f.tick(-1);await assert.rejects(v.a.lease('status'),/CLOCK_UNCERTAIN/);f.tick(1);
  await assert.rejects(v.a.upload(r.x,r.b),/BUDGET_EXHAUSTED/);
  f.tick(86400000);await assert.rejects(v.a.upload(r.x,r.b),/BUDGET_EXHAUSTED/);
  f.tick(3*86400000);const n=instance(),g=await v.a.lease('acquire',{instance:n});assert.equal(g.epoch,2);assert.equal((await v.a.budget()).storage.objects,1);
}finally{f.close();}});
test('three generations retained in catalog; preview only old confirmed and previous restorable, never deletes',async()=>{const f=fixture();try{
  const v=await init(f),first=await base(f,v);f.tick(1000);const second=await base(f,v);f.tick(1000);const third=await base(f,v);
  assert.equal(f.objects.size,3);f.tick(86400000);
  const plan=await v.b.preview(third.x.id);assert.equal(plan.deleteEnabled,false);assert.deepEqual(plan.candidates.map(x=>x.id),[first.x.id]);assert.equal(f.objects.size,3);
  const r=await restoreVerified({remote:v.b,key:f.aes,expectedHead:second.x.id,target:'previous'});assert.equal(r.freshness,'not-fresh');
  await assert.rejects(v.b.manifest(first.x.id),/HEAD_CHANGED/);await assert.rejects(v.b.get(first.x.id,first.x.bytes),/OBJECT_NOT_CONFIRMED/);
}finally{f.close();}});
test('new lease epoch cannot extend old delta stream; new generation transfers authority',async()=>{const f=fixture();try{
  const v=await init(f),r=await base(f,v);const d=f.building(v);await v.a.lease('release',{instance:v.owner,epoch:1});
  const owner=instance(),g=await v.b.lease('acquire',{instance:owner});assert.equal(g.epoch,2);
  await assert.rejects(v.a.upload(d.x,d.b),/LEASE_NOT_OWNED/);
  await assert.rejects(v.b.upload(signFrame(f.aes,d.b,{...d.x,instance:owner,epoch:2}),d.b),/CHAIN_ORDER/);
  // Independent synthetic candidate built from current source; previous
  // pending delta is not relabelled. Set CAS to last committed head (not pending).
  const x=f.building({owner,epoch:2,base:true});await assert.rejects(v.b.upload(x.x,x.b),/HEAD_CHANGED/);
  assert.equal((await v.b.status()).head.id,r.x.id);
  const rebuilt=f.building({owner,epoch:2,base:true,expectedHead:r.x.id,generationOverride:2});await v.b.upload(rebuilt.x,rebuilt.b);
  const restored=await restoreVerified({remote:v.a,key:f.aes,expectedHead:rebuilt.x.id});assert.equal(restored.epoch,2);assert.equal(restored.dbHash,digest(rebuilt.raw));
}finally{f.close();}});
test('concurrent competing bases: only one CAS succeeds, other reservation retained',async()=>{const f=fixture();try{
  const v=await init(f),a=f.building({...v,base:true}),b=f.building({...v,base:true,expectedHead:null,generationOverride:1});
  let entered,release;const wait=new Promise(r=>{release=r;}),first=new Promise(r=>{entered=r;});let count=0;
  f.hook(async()=>{if(++count===1){entered();await wait;}});
  const p=v.a.upload(a.x,a.b);await first;
  try{await v.a.upload(b.x,b.b);}finally{release();}
  await assert.rejects(p,/HEAD_CHANGED/);
  assert.equal((await v.a.status()).head.id,b.x.id);assert.equal(f.objects.size,2);assert.equal(f.rows().filter(x=>x.confirmed===1).length,1);
}finally{f.close();}});
test('bad key id or oversized declaration rejected before R2; public key mismatch rejects valid signature',async()=>{const f=fixture();try{
  const v=await init(f),r=f.building({...v,base:true});
  await assert.rejects(v.a.upload({...r.x,keyId:'0'.repeat(64)},r.b),/FRAME_INVALID/);
  await assert.rejects(v.a.upload({...r.x,bytes:LIMITS.frame+1},r.b),/FRAME_LIMIT/);
  f.env.REPLICA_VERIFY_KEY='1'.repeat(64);await assert.rejects(v.a.upload(r.x,r.b),/CHECKPOINT_AUTH/);
  assert.equal(f.calls.head+f.calls.put,0);assert.equal((await v.a.budget()).storage.objects,0);
}finally{f.close();}});
test('status polling cap preserves control headroom for lease renewal',async()=>{const f=fixture({policy:{...LIMITS,statusDay:1,statusMonth:1}});try{
  const v=await init(f);await v.b.lease('status');await assert.rejects(v.b.lease('status'),/BUDGET_EXHAUSTED/);
  assert.equal((await v.a.lease('renew',{instance:v.owner,epoch:1})).granted,true);
}finally{f.close();}});
