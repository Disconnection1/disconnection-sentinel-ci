import test from 'node:test';
import assert from 'node:assert/strict';
import {join} from 'node:path';
import {mkdirSync,readFileSync,writeFileSync,unlinkSync,symlinkSync,readlinkSync,readdirSync,lstatSync} from 'node:fs';
import {spawnSync} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {DatabaseSync} from 'node:sqlite';
import {sourceAt} from '../src/source.mjs';
import {createRun} from '../src/private-run.mjs';
import {capture} from '../src/capture.mjs';
import {LIMITS,openQueue,newConfig,localDir} from '../src/queue.mjs';
import {publishOne,limitedTransport} from '../src/publish.mjs';
import {createRemote,restoreRemote} from '../client/src/r2-client.mjs';
import {fixture,NODE_A,NODE_B,INSTANCE,INSTANCE_B} from './remote-fixture.mjs';
import {synthetic} from './source-fixture.mjs';
import {PILOT_LIMITS,PILOT_PROTOCOL,isPilotOrigin} from '../coordinator/src/pilot-policy.mjs';
const origin='https://disconnection-sentinel-sync-pilot.synthetic.workers.dev';
const cli=fileURLToPath(new URL('../sincronizar.mjs',import.meta.url));
async function setup(t,{mode='synthetic',large=false,remote=true}={}){
  const s=synthetic({large}),run=createRun(s.home),f=remote?fixture({pilot:true}):null;
  let q=null,oracle,termux,transport;
  t.after(()=>{try{q?.close();}finally{try{run.close();}finally{s.close();f?.close();}}});
  const source=sourceAt(s.home),dir=join(s.home,'queue');mkdirSync(dir,{mode:0o700});
  if(f){
    transport=limitedTransport(f.transport);
    oracle=createRemote({origin,node:'oracle',token:NODE_A,transport:transport.transport,pilot:true,requireFix:true});
    termux=createRemote({origin,node:'termux',token:NODE_B,transport:transport.transport,pilot:true,requireFix:true});
    assert.equal((await oracle.lease('acquire',{instance:INSTANCE})).epoch,1);
  }
  const config=newConfig(source,{mode,owner:INSTANCE});
  const open=create=>{q?.close();q=openQueue(dir,{create,config,source,mode});return q;};
  open(true);
  const sample=async()=>q.append((await capture(s.home,run.dir,source)).bytes);
  return {s,run,f,source,dir,config,oracle,termux,transport,open,sample,get q(){return q;}};
}
test('realistic base and delta use same codec, unchanged sample does not enlarge queue',async t=>{
  const f=await setup(t,{large:true,remote:false});
  const b=await f.sample();assert.equal(b.kind,'base');assert.ok(b.bytes>8*1024*1024);
  assert.deepEqual(await f.sample(),{kind:'igual',bytes:0});
  f.s.change();const d=await f.sample();assert.equal(d.kind,'delta');assert.ok(d.bytes<b.bytes/10);
  const exact=f.q.latest();f.open(false);assert.deepEqual(f.q.latest(),exact);
  assert.equal(f.q.status().pending,2);assert.deepEqual(readdirSync(f.run.dir),[]);
});
test('capture only committed WAL rows; original database and WAL bytes unchanged',async t=>{
  const f=await setup(t,{remote:false});f.s.db.exec("BEGIN IMMEDIATE; INSERT INTO example(value) VALUES('uncommitted')");
  const db=readFileSync(f.s.file),wal=readFileSync(f.s.file+'-wal');
  try{await f.sample();assert.deepEqual(readFileSync(f.s.file),db);assert.deepEqual(readFileSync(f.s.file+'-wal'),wal);
    const path=join(f.s.home,'check.db');writeFileSync(path,f.q.latest(),{mode:0o600});const copy=new DatabaseSync(path,{readOnly:true});
    try{assert.equal(copy.prepare('SELECT count(*) n FROM example').get().n,1);}finally{copy.close();unlinkSync(path);}
  }finally{f.s.db.exec('ROLLBACK');}
});
test('queue contains ciphertext only; key and data permissions remain private',async t=>{
  const f=await setup(t,{remote:false});await f.sample();
  const file=join(f.dir,'queue.sqlite');assert.equal(lstatSync(file).mode&0o077,0);assert.equal(lstatSync(join(f.dir,'key.bin')).mode&0o077,0);
  assert.equal(readFileSync(file).includes(Buffer.from('synthetic-only')),false);
  assert.equal(readFileSync(file).includes(Buffer.from('SQLite format 3\0', 'utf8'),100),false);
});
test('interrupted before queue commit rolls back; next capture safe',async t=>{
  const f=await setup(t,{remote:false});const s=await capture(f.s.home,f.run.dir,f.source);
  assert.throws(()=>f.q.append(s.bytes,phase=>{if(phase==='beforeCommit')throw Error('CRASH');}),/CRASH/);
  f.open(false);assert.equal(f.q.status().count,0);assert.equal((await f.sample()).kind,'base');
});
test('ambiguous local commit requires reopen and reuses durable frame',async t=>{
  const f=await setup(t,{remote:false});const s=await capture(f.s.home,f.run.dir,f.source);
  assert.throws(()=>f.q.append(s.bytes,phase=>{if(phase==='afterCommit')throw Error('CRASH');}),/CRASH/);
  f.open(false);assert.equal(f.q.status().count,1);assert.equal((await f.sample()).kind,'igual');
});
test('queue capacity stops without overwriting earlier snapshot',async t=>{
  const f=await setup(t,{remote:false});
  await f.sample();for(let i=1;i<LIMITS.frames;i++){f.s.change();await f.sample();}
  const previous=f.q.latest();f.s.change();await assert.rejects(f.sample(),/QUEUE_FULL/);assert.deepEqual(f.q.latest(),previous);
  f.open(false);assert.equal(f.q.status().count,LIMITS.frames);
});
test('wrong key prevents recovery, no overwrite or silent reset',async t=>{
  const f=await setup(t,{remote:false});await f.sample();f.q.close();
  const file=join(f.dir,'key.bin'),key=readFileSync(file);
  writeFileSync(file,Buffer.alloc(32,3));
  assert.throws(()=>openQueue(f.dir,{mode:'synthetic'}),/AUTH_FAILED/);
  writeFileSync(file,key);key.fill(0);
  f.open(false);assert.equal(f.q.status().count,1);
});
test('corrupted ciphertext is rejected on restart',async t=>{
  const f=await setup(t,{remote:false});await f.sample();f.q.close();
  const db=new DatabaseSync(join(f.dir,'queue.sqlite'));
  db.exec("UPDATE frames SET body=zeroblob(bytes)");db.close();
  assert.throws(()=>openQueue(f.dir,{mode:'synthetic'}),/QUEUE_CHAIN/);
});
test('source replacement and mode confusion fail closed',async t=>{
  const f=await setup(t,{mode:'local',remote:false});await f.sample();
  assert.throws(()=>openQueue(f.dir,{mode:'synthetic'}),/QUEUE_MODE/);
  assert.throws(()=>openQueue(f.dir,{mode:'local',source:{...f.source,ino:f.source.ino+1}}),/SOURCE_CHANGED/);
});
test('real local queue is rejected before any remote operation',async t=>{
  const f=await setup(t,{mode:'local',remote:false});await f.sample();let calls=0;
  const remote=new Proxy({}, {get(){calls++;throw Error('NETWORK_ATTEMPT');}});
  await assert.rejects(publishOne(f.q,remote),/REAL_UPLOAD_NOT_ENABLED/);assert.equal(calls,0);assert.equal(f.q.status().pending,1);
});
test('network lost before upload retains exact durable pending bytes',async t=>{
  const f=await setup(t);await f.sample();
  const p=f.q.pending();
  await assert.rejects(publishOne(f.q,f.oracle,{now:1000,hook:phase=>{if(phase==='claimed')throw Error('NETWORK');}}),/NETWORK/);
  assert.equal(f.f.objects.size,0);f.open(false);
  assert.equal(f.q.pending().id,p.id);assert.equal(f.q.pending().attempts,1);
  assert.equal((await publishOne(f.q,f.oracle,{now:1001})).status,'backoff');
  assert.equal((await publishOne(f.q,f.oracle,{now:6000})).status,'confirmed');assert.equal(f.f.objects.size,1);
});
test('lost receipt after remote commit reconciles without another PUT',async t=>{
  const f=await setup(t);await f.sample();
  await assert.rejects(publishOne(f.q,f.oracle,{now:1000,hook:phase=>{if(phase==='uploaded')throw Error('NETWORK');}}),/NETWORK/);
  const before=f.f.calls.put;assert.equal(before,1);assert.equal(f.q.status().pending,1);
  f.open(false);assert.equal((await publishOne(f.q,f.oracle,{now:6000})).status,'confirmed');assert.equal(f.f.calls.put,before);
});
test('orphan after object write but before metadata commit is re-used exactly',async t=>{
  const f=await setup(t);await f.sample();f.f.hook(()=>{throw Error('NETWORK');});
  await assert.rejects(publishOne(f.q,f.oracle,{now:1000}),/COORDINATOR_UNAVAILABLE/);
  assert.equal(f.f.objects.size,1);assert.equal((await f.oracle.status()).head,null);
  f.f.hook(null);f.open(false);
  assert.equal((await publishOne(f.q,f.oracle,{now:6000})).status,'confirmed');assert.equal(f.f.calls.put,1);
});
test('retries and backoff are persistent and bounded across restart',async t=>{
  const f=await setup(t);await f.sample();let now=1000;
  for(let i=0;i<LIMITS.attempts;i++){
    await assert.rejects(publishOne(f.q,f.oracle,{now,hook:p=>{if(p==='claimed')throw Error('NETWORK');}}),/NETWORK/);
    now=f.q.pending().due;f.open(false);
  }
  const calls=f.transport.count();await assert.rejects(publishOne(f.q,f.oracle,{now}),/ATTEMPTS_EXHAUSTED/);assert.equal(f.transport.count(),calls);
  assert.equal(f.q.status().pending,1);
});
test('no publishing or lease renewal on unchanged fully confirmed queue',async t=>{
  const f=await setup(t);await f.sample();await publishOne(f.q,f.oracle,{now:1000});await f.sample();
  const n=f.transport.count();assert.equal((await publishOne(f.q,f.oracle,{now:6000})).status,'idle');assert.equal(f.transport.count(),n);
});
test('readback corruption cannot acknowledge a frame',async t=>{
  const f=await setup(t);await f.sample();
  await assert.rejects(publishOne(f.q,f.oracle,{now:1000,hook:p=>{if(p==='uploaded')f.f.objects.values().next().value.body[0]^=1;}}),/READBACK_FAILED/);
  assert.equal(f.q.status().pending,1);
});
test('lease expiry and takeover fence the old owner and preserve queue',async t=>{
  const f=await setup(t);await f.sample();f.f.tick(120000);
  assert.equal((await f.termux.lease('acquire',{instance:INSTANCE_B})).epoch,2);
  await assert.rejects(publishOne(f.q,f.oracle,{now:121000}),/LEASE_NOT_OWNED/);
  assert.equal(f.f.objects.size,0);assert.equal(f.q.status().pending,1);
});
test('takeover during R2 PUT fences metadata confirmation',async t=>{
  const f=await setup(t);await f.sample();
  f.f.hook(async()=>{f.f.tick(120000);await f.termux.lease('acquire',{instance:INSTANCE_B});});
  await assert.rejects(publishOne(f.q,f.oracle,{now:1000}),/LEASE_NOT_OWNED/);
  assert.equal((await f.termux.status()).head,null);assert.equal(f.q.status().pending,1);
});
test('foreign remote head prevents publishing any local fork',async t=>{
  const f=await setup(t);await f.sample();
  const b=Buffer.from('synthetic-foreign');
  const {frameId}=await import('../client/src/frames.mjs');
  await f.oracle.upload({instance:INSTANCE,epoch:1,generation:1,stream:'1'.repeat(32),seq:0,id:frameId(b),parent:null,expectedHead:null,bytes:b.length},b);
  const puts=f.f.calls.put;await assert.rejects(publishOne(f.q,f.oracle,{now:1000}),/HEAD_CHANGED/);assert.equal(f.f.calls.put,puts);
});
test('remote restores exact latest SQLite state with base and delta',async t=>{
  const f=await setup(t);await f.sample();f.s.change();await f.sample();const expected=f.q.latest();
  await publishOne(f.q,f.oracle,{now:1000});await publishOne(f.q,f.oracle,{now:1000});
  const r=await restoreRemote(f.termux,readFileSync(join(f.dir,'key.bin')),(await f.oracle.status()).head.id);
  assert.deepEqual(r.db,expected);assert.equal(f.q.status().pending,0);
});
test('disabled gate, old host, bad credentials and direct commit are denied',async t=>{
  const f=await setup(t);await f.sample();f.f.env.REPLICA_UPLOADS='disabled';
  await assert.rejects(publishOne(f.q,f.oracle,{now:1000}),/PILOT_EDGE_DISABLED/);
  assert.equal(f.f.objects.size,0);
  assert.equal(isPilotOrigin('https://disconnection-sentinel-scale-pilot.synthetic.workers.dev'),false);
  assert.equal(isPilotOrigin('https://disconnection-sentinel-sync-pilot.synthetic.workers.dev/path'),false);
  f.f.env.REPLICA_UPLOADS='enabled';
  const unauthorized=await f.f.transport(origin+'/v1/status',{method:'POST',body:'{}',headers:{'content-type':'application/json','x-sentinel-node':'oracle',authorization:'Bearer '+NODE_B}});
  assert.equal(unauthorized.status,401);
  const direct=await f.f.transport(origin+'/v1/replica-commit',{method:'POST',body:'{}',headers:{'content-type':'application/json','x-sentinel-node':'oracle',authorization:'Bearer '+NODE_A}});
  assert.equal(direct.status,503);
});
test('server cumulative budget stops reservation before R2 I/O',async t=>{
  const f=await setup(t);await f.sample();
  const b=await f.oracle.budget();assert.equal(b.fixRevision,'4g-sync-v1');assert.equal(b.maxObjects,PILOT_LIMITS.maxObjects);
  f.f.db.prepare('INSERT INTO upload_budget VALUES(1,?,0)').run(PILOT_LIMITS.maxAttempts);
  await assert.rejects(publishOne(f.q,f.oracle,{now:1000}),/UPLOAD_BUDGET/);assert.equal(f.f.calls.put,0);
});
test('transport counts and caps requests before making additional calls',async()=>{
  let n=0;const r=limitedTransport(async()=>++n,2);
  assert.equal(await r.transport(),1);assert.equal(await r.transport(),2);assert.throws(()=>r.transport(),/HTTP_LIMIT/);assert.equal(n,2);
});
test('CLI local capture survives restart, reports metrics only and never uses network',t=>{
  const s=synthetic();t.after(()=>s.close());
  const run=(...args)=>spawnSync(process.execPath,[cli,...args],{env:{...process.env,HOME:s.home},encoding:'utf8',timeout:12000});
  const a=run('local','--una');assert.equal(a.status,0,a.stdout+a.stderr);assert.match(a.stdout,/COLA LOCAL OK/);assert.doesNotMatch(a.stdout,/synthetic-only|key.bin|[a-f0-9]{64}/);
  const b=run('local','--una');assert.equal(b.status,0,b.stdout+b.stderr);assert.match(b.stdout,/igual/);
  s.change();const c=run('local','--una');assert.equal(c.status,0,c.stdout+c.stderr);assert.match(c.stdout,/delta/);
  const status=run('estado');assert.equal(status.status,0,status.stdout+status.stderr);assert.match(status.stdout,/pendientes 2/);
  assert.equal(readdirSync(join(s.home,'.sentinel-capture-4g')).length,0);
});
test('CLI cannot enable remote networking or use an old host',t=>{
  const s=synthetic();t.after(()=>s.close());
  const r=spawnSync(process.execPath,[cli,'publicar',origin],{env:{...process.env,HOME:s.home},encoding:'utf8'});
  assert.equal(r.status,1);assert.match(r.stderr,/USAGE/);assert.throws(()=>localDir(s.home),/ENOENT/);
});
test('acknowledging out of order or wrong authority is refused',async t=>{
  const f=await setup(t,{remote:false});await f.sample();f.s.change();await f.sample();
  assert.throws(()=>f.q.acknowledge({stream:f.config.stream,epoch:2,generation:1,seq:0,id:f.q.pending().id}),/RECEIPT_INVALID/);
  const db=new DatabaseSync(join(f.dir,'queue.sqlite'),{readOnly:true});let last;
  try{last=db.prepare('SELECT id FROM frames WHERE seq=1').get().id;}finally{db.close();}
  assert.throws(()=>f.q.acknowledge({stream:f.config.stream,epoch:1,generation:1,seq:1,id:last}),/ACK_GAP/);
  assert.equal(f.q.status().confirmed,0);
});
test('source database symlink is refused before capture',t=>{
  const s=synthetic();t.after(()=>s.close());
  symlinkSync(s.dir,join(s.home,'linked'));
  // Link an alternate synthetic home to the fixture's data directory.
  const alternate=join(s.home,'other');mkdirSync(join(alternate,'DISCONNECTION'),{recursive:true});symlinkSync(s.dir,join(alternate,'DISCONNECTION','data'));
  assert.throws(()=>sourceAt(alternate),/SOURCE_PATH_INVALID/);
});
test('private queue cannot open symlinked key file',async t=>{
  const f=await setup(t,{remote:false});await f.sample();f.q.close();
  const key=join(f.dir,'key.bin'),other=join(f.s.home,'key-copy');
  writeFileSync(other,readFileSync(key),{mode:0o600});unlinkSync(key);symlinkSync(other,key);
  assert.throws(()=>openQueue(f.dir,{mode:'synthetic'}),/QUEUE_PATH_INVALID/);
});
test('single-instance capture prevents competing local runs',async t=>{
  const f=await setup(t,{remote:false});assert.throws(()=>createRun(f.s.home),/OBSERVER_LOCKED/);
});
test('bounded local queue never creates a frame beyond byte budget',async t=>{
  const f=await setup(t,{large:true,remote:false});await f.sample();
  const {randomBytes}=await import('node:crypto');
  function mutate(){
    const st=f.s.db.prepare('UPDATE blobs SET value=? WHERE id=?');
    f.s.db.exec('BEGIN');for(let i=1;i<=8;i++)st.run(randomBytes(1024*1024),i);f.s.db.exec('COMMIT');
    f.s.db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
  }
  mutate();await f.sample();const before=f.q.status();const exact=f.q.latest();
  mutate();await assert.rejects(f.sample(),/QUEUE_FULL/);
  assert.deepEqual(f.q.status(),before);assert.deepEqual(f.q.latest(),exact);
});
