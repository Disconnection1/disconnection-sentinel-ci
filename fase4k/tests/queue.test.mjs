import test from 'node:test';
import assert from 'node:assert/strict';
import {randomBytes} from 'node:crypto';
import {DatabaseSync} from 'node:sqlite';
import {join} from 'node:path';
import {readFileSync,chmodSync,renameSync,symlinkSync,unlinkSync,writeFileSync} from 'node:fs';
import {spawnSync} from 'node:child_process';
import {lab} from './queue-fixture.mjs';
import {publishOne,maintenanceEvidence} from '../src/publish.mjs';
import {openQueue,LIMITS,stageKey} from '../src/queue.mjs';
import {keyId,verifyStatement,restoreVerified} from '../client/checkpoint.mjs';
import {inspect} from '../client/snapshot.mjs';
import {sourceAt} from '../src/source.mjs';
import {capture} from '../src/capture.mjs';
import {createRun} from '../src/private-run.mjs';
import {digest,instance} from './fixture.mjs';
async function withLab(opts,fn){const x=await lab(opts);try{await fn(x);}finally{x.close();}}
test('real adapter captures committed WAL, excludes uncommitted rows, leaves DB source unchanged',()=>withLab({},async l=>{
  l.s.db.exec("INSERT INTO example(value) VALUES('committed'); BEGIN IMMEDIATE; INSERT INTO example(value) VALUES('uncommitted')");
  const before=readFileSync(l.s.file),wal=readFileSync(l.s.file+'-wal');
  const b=await l.raw();try{
    const r=await inspect(b,db=>db.prepare('SELECT value FROM example ORDER BY id').all().map(x=>x.value));
    assert.deepEqual(r.result,['synthetic-only','committed']);
    l.q.append(b,l.f.now());
    assert.equal(l.q.verify().dbHash,digest(b));
    assert.deepEqual(readFileSync(l.s.file),before);assert.deepEqual(readFileSync(l.s.file+'-wal'),wal);
  }finally{l.s.db.exec('ROLLBACK');b.fill(0);}
}));
test('draft key is domain separated and cannot authenticate to production identity; no publish, receipt or proof',()=>withLab({mode:'stage'},async l=>{
  await l.append();assert.notEqual(keyId(l.key),keyId(l.f.aes));
  assert.throws(()=>verifyStatement(l.f.aes,l.q.pending().x),/CHECKPOINT_INVALID/);
  await assert.rejects(publishOne(l.q,l.remote,l.f.aes),/STAGE_NOT_PUBLISHABLE/);
  assert.throws(()=>l.q.claim(l.q.pending().x,l.f.now()),/STAGE_NOT_PUBLISHABLE/);
  assert.throws(()=>l.q.acknowledge({}),/STAGE_NOT_PUBLISHABLE/);
  l.q.pause();assert.equal(l.q.assertQuiescent(),false);
  await assert.rejects(maintenanceEvidence(l.q,l.remote,l.key,{}),/STAGE_NOT_PUBLISHABLE/);
  assert.equal(l.f.calls.put,0);
}));
test('same DB skipped, signed delta reconstructed and durable after reopening',()=>withLab({},async l=>{
  const a=await l.append(),b=await l.append();assert.equal(a.kind,'base');assert.equal(b.kind,'igual');
  l.s.change();l.f.tick(1000);assert.equal((await l.append()).kind,'delta');
  const raw=await l.raw(),want=digest(raw);raw.fill(0);
  assert.equal(l.reopen().status().pending,2);assert.equal(l.q.verify().dbHash,want);
}));
test('rollback before commit retains original queue',()=>withLab({},async l=>{
  await l.append();const old=l.q.verify();l.s.change();const b=await l.raw();
  try{assert.throws(()=>l.q.append(b,l.f.now(),{beforeCommit(){throw Error('INTERRUPTED');}}),/INTERRUPTED/);}
  finally{b.fill(0);}
  assert.deepEqual(l.reopen().verify(),old);
}));
test('hard process exit during SQLite transaction rolls back; no frame lost',()=>withLab({},async l=>{
  await l.append();const old=l.q.verify();l.s.change();const b=await l.raw(),file=join(l.s.home,'synthetic-input');
  writeFileSync(file,b,{mode:0o600});b.fill(0);
  const path=new URL('../src/queue.mjs',import.meta.url).href;
  const code=`import {openQueue} from ${JSON.stringify(path)};import {readFileSync} from 'node:fs';const [dir,raw,t]=process.argv.slice(1);const k=Buffer.from(readFileSync(0,'utf8'),'hex');const q=openQueue(dir,{mode:'synthetic',key:k});q.append(readFileSync(raw),Number(t),{beforeCommit(){process.exit(77);}});`;
  const child=spawnSync(process.execPath,['--input-type=module','-e',code,l.dir,file,String(l.f.now())],{input:l.key.toString('hex'),encoding:'utf8',timeout:10000});
  assert.equal(child.status,77,child.stderr);assert.deepEqual(l.reopen().verify(),old);
}));
test('wrong key and changed source identity fail closed',()=>withLab({},async l=>{
  await l.append();assert.throws(()=>openQueue(l.dir,{mode:'synthetic',key:randomBytes(32)}),/QUEUE_CONFIG_INVALID/);
  assert.throws(()=>openQueue(l.dir,{mode:'synthetic',key:l.key,source:{...l.source,ino:l.source.ino+1}}),/SOURCE_CHANGED/);
}));
test('source symlink and replacement rejected',()=>withLab({},async l=>{
  renameSync(l.s.file,l.s.file+'.saved');symlinkSync(l.s.file+'.saved',l.s.file);
  assert.throws(()=>sourceAt(l.s.home),/SOURCE_PATH_INVALID/);
  unlinkSync(l.s.file);renameSync(l.s.file+'.saved',l.s.file);
  const run=createRun(l.s.home);
  try{await assert.rejects(capture(l.s.home,run.dir,{...l.source,ino:l.source.ino+1}),/SOURCE_CHANGED/);}finally{run.close();}
}));
test('queue rejects public file permissions',()=>withLab({},async l=>{
  const p=join(l.dir,'queue.sqlite');chmodSync(p,0o644);
  try{assert.throws(()=>openQueue(l.dir,{mode:'synthetic',key:l.key}),/QUEUE_PATH_INVALID/);}finally{chmodSync(p,0o600);}
}));
test('ciphertext corruption detected on reopen, no automatic deletion',()=>withLab({},async l=>{
  await l.append();const d=new DatabaseSync(join(l.dir,'queue.sqlite'));try{
    const b=Buffer.from(d.prepare('SELECT body FROM frames').get().body);b[35]^=1;d.prepare('UPDATE frames SET body=?').run(b);
  }finally{d.close();}
  assert.throws(()=>l.reopen(),/QUEUE_CHAIN/);
}));
test('clock regression rejected and old pending preserved',()=>withLab({},async l=>{
  await l.append();l.s.change();const b=await l.raw();
  try{assert.throws(()=>l.q.append(b,l.f.now()-1),/CLOCK_BACKWARD/);}finally{b.fill(0);}
  assert.equal(l.q.status().pending,1);
}));
test('queue frame limit preserves every prior record',()=>withLab({},async l=>{
  for(let i=0;i<LIMITS.frames;i++){if(i)l.s.change();l.f.tick(1);await l.append();}
  const old=l.q.verify();l.s.change();await assert.rejects(l.append(),/QUEUE_FULL/);
  assert.equal(l.q.status().pending,LIMITS.frames);assert.deepEqual(l.reopen().verify(),old);
}));
test('publish signed base and delta, restore exact SQLite through actual coordinator code',()=>withLab({},async l=>{
  await l.append();l.s.change();l.f.tick(1000);await l.append();
  assert.equal((await publishOne(l.q,l.remote,l.key)).status,'published');
  assert.equal((await publishOne(l.q,l.remote,l.key)).status,'published');
  assert.equal(l.reopen().status().pending,0);assert.equal(l.f.calls.put,2);
  const h=(await l.remote.status()).head;
  const r=await restoreVerified({remote:l.remote,key:l.key,expectedHead:h.id});
  assert.equal(r.dbHash,l.q.verify().dbHash);assert.equal(r.botStartAuthorized,false);
}));
test('lost acknowledgement after server commit reconciles from verified head without another PUT',()=>withLab({},async l=>{
  await l.append();
  await assert.rejects(publishOne(l.q,l.remote,l.key,{beforeAck(){throw Error('RECEIPT_LOST');}}),/RECEIPT_LOST/);
  assert.equal(l.q.status().pending,1);assert.equal(l.f.calls.put,1);
  l.reopen();l.f.reopen();
  assert.equal((await publishOne(l.q,l.remote,l.key)).status,'reconciled');assert.equal(l.f.calls.put,1);assert.equal(l.q.status().pending,0);
}));
test('network failure before PUT: persistent backoff and exact byte retry',()=>withLab({},async l=>{
  await l.append();const p=l.q.pending(),r={...l.remote,upload:async()=>{throw Error('OFFLINE');}};
  await assert.rejects(publishOne(l.q,r,l.key),/OFFLINE/);
  l.reopen();assert.equal(l.q.pending().attempts,1);assert.equal(l.q.pending().id,p.id);
  assert.equal((await publishOne(l.q,l.remote,l.key)).status,'backoff');
  l.f.tick(5000);assert.equal((await publishOne(l.q,l.remote,l.key)).status,'published');assert.equal(l.f.calls.put,1);
}));
test('ambiguous R2 PUT retries same ciphertext; object created once',()=>withLab({},async l=>{
  await l.append();const p=l.q.pending().id;l.f.hook(()=>{l.f.hook(null);throw Error('LOST_PUT_ACK');});
  await assert.rejects(publishOne(l.q,l.remote,l.key),/COORDINATOR_UNAVAILABLE/);
  assert.equal(l.f.calls.put,1);assert.equal(l.q.status().pending,1);
  l.reopen();l.f.tick(5000);assert.equal((await publishOne(l.q,l.remote,l.key)).status,'published');
  assert.equal(l.f.calls.put,1);assert.equal(l.q.confirmed().id,p);
}));
test('attempt cap persists across restart and does not discard pending',()=>withLab({},async l=>{
  await l.append();const r={...l.remote,upload:async()=>{throw Error('OFFLINE');}};
  for(let i=0;i<LIMITS.attempts;i++){await assert.rejects(publishOne(l.q,r,l.key),/OFFLINE/);l.f.tick(60000);l.reopen();}
  await assert.rejects(publishOne(l.q,l.remote,l.key),/ATTEMPTS_EXHAUSTED/);assert.equal(l.q.status().pending,1);assert.equal(l.f.calls.put,0);
}));
test('stale capture rejected without PUT or consumed retry',()=>withLab({},async l=>{
  await l.append();l.f.tick(86400001);
  // No renewal after lease expiration; simulate valid fresh grant with same
  // instance/epoch for adapter age check, without weakening real coordinator.
  const r={...l.remote,lease:async()=>({ok:true,granted:true,owner:'oracle',instance:l.config.instance,epoch:l.config.epoch,protocol:'sentinel-4i-v1',serverNow:l.f.now(),expiresAt:l.f.now()+120000})};
  await assert.rejects(publishOne(l.q,r,l.key),/CAPTURE_TIME/);assert.equal(l.q.pending().attempts,0);
}));
test('expired or transferred authority cannot publish; stale queue preserved',()=>withLab({},async l=>{
  await l.append();l.f.tick(120001);await l.f.remote('termux').lease('acquire',{instance:instance()});
  await assert.rejects(publishOne(l.q,l.remote,l.key),/LEASE_NOT_OWNED/);
  assert.equal(l.q.status().pending,1);assert.equal(l.f.calls.put,0);
}));
test('unexpected confirmed head rejects CAS; no rebase or new PUT',()=>withLab({},async l=>{
  await l.append();const other=l.f.building({owner:l.config.instance,epoch:l.config.epoch,base:true});await l.remote.upload(other.x,other.b);
  await assert.rejects(publishOne(l.q,l.remote,l.key),/HEAD_CHANGED/);assert.equal(l.q.status().pending,1);assert.equal(l.f.calls.put,1);
}));
test('missing remote object prevents lost-receipt reconciliation',()=>withLab({},async l=>{
  await l.append();await assert.rejects(publishOne(l.q,l.remote,l.key,{beforeAck(){throw Error('LOST');}}),/LOST/);
  l.f.objects.clear();l.reopen();await assert.rejects(publishOne(l.q,l.remote,l.key),/OBJECT_INTEGRITY/);assert.equal(l.q.status().pending,1);assert.equal(l.f.calls.put,1);
}));
test('pause survives reopen and blocks capture and publication; pending denies maintenance',()=>withLab({},async l=>{
  await l.append();l.q.pause();l.reopen();assert.equal(l.q.status().paused,true);assert.equal(l.q.assertQuiescent(),false);
  await assert.rejects(l.append(),/QUEUE_PAUSED/);await assert.rejects(publishOne(l.q,l.remote,l.key),/QUEUE_PAUSED/);
  await assert.rejects(maintenanceEvidence(l.q,l.remote,l.key,{}),/QUEUE_NOT_QUIESCENT/);
}));
test('only drained durable queue can attest quiescence; no claim while paused',()=>withLab({},async l=>{
  await l.append();await publishOne(l.q,l.remote,l.key);assert.equal(l.q.assertQuiescent(),false);
  l.q.pause();l.reopen();assert.equal(l.q.assertQuiescent(),true);
  await assert.rejects(l.append(),/QUEUE_PAUSED/);assert.equal(l.q.status().confirmed,1);
}));
test('malformed receipt cannot acknowledge, pending preserved',()=>withLab({},async l=>{
  await l.append();const bad={...l.remote,upload:async()=>({ok:true,storageVerified:false})};
  await assert.rejects(publishOne(l.q,bad,l.key),/RECEIPT_MISMATCH/);assert.equal(l.q.status().pending,1);
}));
test('durable queue pause feeds real 4J maintenance evidence, both roles restore protected heads',()=>withLab({},async l=>{
  const {newConfig}=await import('../src/queue.mjs');
  const {mkdirSync}=await import('node:fs');
  await l.append();await publishOne(l.q,l.remote,l.key);l.q.pause();l.reopen();
  const first=l.q.confirmed(),v={owner:l.config.instance,epoch:l.config.epoch};
  const prev=l.f.building({...v,base:true,generationOverride:2,expectedHead:first.id});await l.remote.upload(prev.x,prev.b);
  const cur=l.f.building({...v,base:true,generationOverride:3,expectedHead:prev.x.id});await l.remote.upload(cur.x,cur.b);
  l.f.tick(86400000);const owner=instance(),g=await l.remote.lease('acquire',{instance:owner});
  const j=(await l.remote.gc('open',{job:instance(),instance:owner,epoch:g.epoch,head:cur.x.id,previous:prev.x.id})).maintenance;
  const dir=join(l.s.home,'standby');mkdirSync(dir,{mode:0o700});
  let b=openQueue(dir,{key:l.key,mode:'synthetic',create:true,config:newConfig(l.source,l.key,{mode:'synthetic',node:'termux'})});
  try{
    await assert.rejects(maintenanceEvidence(b,l.f.remote('termux'),l.key,j),/QUEUE_NOT_QUIESCENT/);
    b.pause();b.close();b=openQueue(dir,{key:l.key,mode:'synthetic'});
    const a=await maintenanceEvidence(l.q,l.remote,l.key,j),t=await maintenanceEvidence(b,l.f.remote('termux'),l.key,j);
    await l.remote.gc('attest',a);await l.f.remote('termux').gc('attest',t);
    await l.remote.gc('arm',{job:j.job,instance:owner,epoch:g.epoch});
    const out=await l.remote.gc('step',{job:j.job,instance:owner,epoch:g.epoch});
    assert.equal(out.releasedBytes,first.bytes);await l.remote.gc('close',{job:j.job,instance:owner,epoch:g.epoch});
    assert.equal(l.q.status().confirmed,1);assert.equal(l.q.assertQuiescent(),true);
  }finally{b.close();}
}));
test('standalone real-capture CLI with synthetic home retains old 4G queue and never sends data',()=>withLab({},async l=>{
  const {initialize,rootFor}=await import('../client/custody.mjs');
  const {mkdirSync}=await import('node:fs');
  initialize(rootFor(l.s.home,true),'termux');
  const old=join(l.s.home,'.sentinel-sync-4g-local');mkdirSync(old,{mode:0o700});
  writeFileSync(join(old,'untouched'),'synthetic old queue');
  const path=new URL('../sincronizar.mjs',import.meta.url);
  const cmd=(...args)=>spawnSync(process.execPath,[decodeURIComponent(path.pathname),...args],{env:{...process.env,HOME:l.s.home},encoding:'utf8',timeout:15000});
  const a=cmd('local','--una');assert.equal(a.status,0,a.stderr);assert.match(a.stdout,/CAPTURA LOCAL OK/);
  const b=cmd('verificar');assert.equal(b.status,0,b.stderr);assert.match(b.stdout,/AES-GCM, firma y SHA-256 OK/);
  const c=cmd('pausar');assert.equal(c.status,0,c.stderr);assert.match(c.stdout,/PAUSADA/);
  const d=cmd('local','--una');assert.notEqual(d.status,0);assert.match(d.stderr,/QUEUE_PAUSED/);
  assert.equal(readFileSync(join(old,'untouched'),'utf8'),'synthetic old queue');
}));
