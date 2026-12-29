import {test} from 'node:test';
import assert from 'node:assert/strict';
import {join} from 'node:path';
import {randomBytes} from 'node:crypto';
import {spawnSync} from 'node:child_process';
import {DatabaseSync} from 'node:sqlite';
import {readFile} from 'node:fs/promises';
import {full,delta,newStream,frameId} from '../src/frames.mjs';
import {capture,temp,reconstruct} from '../src/snapshot.mjs';
import {fixture,transaction} from '../src/fixture.mjs';
import {queue,BASE_RETRY,MAX_RETRY} from '../src/journal.mjs';
import {fakeRemote} from '../src/fake-remote.mjs';
import {drainOnce} from '../src/drain.mjs';
const worker=new URL('./fixtures/crash-worker.mjs',import.meta.url);
async function scope(fn,opts={}){
  return temp(async root=>{
    const file=join(root,'source.db'),db=fixture(file);
    const key=randomBytes(32),authority={stream:newStream(),epoch:1};
    const image=await capture(file),base=full(image,key,authority);authority.baseId=frameId(base);
    const open=options=>queue(join(root,'queue.db'),key,authority,options);
    const openRemote=options=>fakeRemote(join(root,'remote.db'),authority,options);
    let q=await open({create:true,...opts.queue}),r=openRemote({create:true,...opts.remote});
    const ctx={root,file,db,key,authority,base,image,get q(){return q;},get r(){return r;},
      async restart(){q.close();r.close();q=await open();r=openRemote();},
      async change(){transaction(db);return delta(await q.latest(),await capture(file),key);},
      async next(now=100000,hook){return drainOnce(q,r,authority,{now,hook});},
      crash(action,phase,frame,now=100000){
        const child=spawnSync(process.execPath,[worker.pathname],{input:JSON.stringify({root,authority,phase,action,now,key:key.toString('hex'),frame:frame?.toString('base64')}),
          encoding:'utf8',maxBuffer:1024*1024,timeout:20000});
        assert.equal(child.signal,'SIGKILL',child.stderr||child.stdout||String(child.error??child.status));
      }};
    try{await fn(ctx);}finally{q.close();r.close();db.close();}
  });
}
test('encrypted queued frames persist and reconstruct after close/reopen',()=>scope(async c=>{
  await c.q.enqueue(c.base);await c.q.enqueue(await c.change());await c.restart();
  assert.equal(c.q.status().pending,2);
  assert.equal((await c.next()).seq,0);assert.equal((await c.next()).seq,1);
  const h=c.r.confirmed(),s=await reconstruct(h.frames,c.key,c.authority,h);
  assert.deepEqual(s.db,(await c.q.latest()).db);assert.equal(c.q.status().confirmed,2);
  await c.restart();assert.equal((await c.next()).status,'idle');
}));
test('enqueue duplicate does not consume bytes or a second sequence',()=>scope(async c=>{
  await c.q.enqueue(c.base);const before=c.q.status();
  assert.equal((await c.q.enqueue(c.base)).duplicate,true);assert.deepEqual(c.q.status(),before);
}));
test('actual SIGKILL before enqueue commit leaves no partial frame',()=>scope(async c=>{
  c.crash('enqueue','beforeCommit',c.base);
  await c.restart();assert.equal(c.q.status().count,0);
  await c.q.enqueue(c.base);assert.equal(c.q.status().count,1);
}));
test('actual SIGKILL after enqueue commit retains frame and supports exact duplicate',()=>scope(async c=>{
  c.crash('enqueue','afterCommit',c.base);await c.restart();
  assert.equal(c.q.status().pending,1);assert.equal((await c.q.enqueue(c.base)).duplicate,true);
}));
test('actual SIGKILL after object upload retains pending and retry reuses same object',()=>scope(async c=>{
  await c.q.enqueue(c.base);c.crash('drain','uploaded');await c.restart();
  assert.equal(c.q.status().pending,1);assert.equal(c.r.status().objects,1);assert.equal(c.r.status().published,0);
  assert.equal((await c.next(100001)).status,'backoff');
  const x=await c.next(100000+BASE_RETRY);assert.equal(x.attempts,2);
  assert.equal(c.r.status().objects,1);assert.equal(c.r.status().published,1);assert.equal(c.q.status().pending,0);
}));
test('actual SIGKILL after head publication before receipt is idempotent',()=>scope(async c=>{
  await c.q.enqueue(c.base);c.crash('drain','published');await c.restart();
  assert.equal(c.q.status().pending,1);assert.equal(c.r.status().published,1);
  assert.equal((await c.next(100000+BASE_RETRY)).status,'confirmed');
  assert.equal(c.r.status().objects,1);assert.equal(c.q.status().confirmed,1);
}));
test('actual SIGKILL during local receipt commit rolls back acknowledgement',()=>scope(async c=>{
  await c.q.enqueue(c.base);c.crash('drain','beforeAckCommit');await c.restart();
  assert.equal(c.q.status().pending,1);assert.equal(c.r.status().published,1);
  assert.equal((await c.next(100000+BASE_RETRY)).status,'confirmed');
}));
test('transport offline does not lose pending; retries survive restart and obey cap',()=>scope(async c=>{
  await c.q.enqueue(c.base);
  const offline={put(){throw Error('OFFLINE');}};
  let now=100000;
  for(let i=0;i<9;i++){
    await assert.rejects(()=>drainOnce(c.q,offline,c.authority,{now}),/OFFLINE/);
    await c.restart();
    const b=await c.next(now);assert.equal(b.status,'backoff');
    assert.ok(b.due-now<=MAX_RETRY);now=b.due;
  }
  assert.equal(c.r.status().objects,0);assert.equal(c.q.status().pending,1);
  assert.equal((await c.next(now)).attempts,10);
}));
test('readback corruption prevents publication and receipt',()=>scope(async c=>{
  await c.q.enqueue(c.base);
  const remote={...c.r,get(id){const b=c.r.get(id);b[30]^=1;return b;}};
  await assert.rejects(()=>drainOnce(c.q,remote,c.authority,{now:100000}),/READBACK_FAILED/);
  assert.equal(c.r.status().published,0);assert.equal(c.q.status().pending,1);
  assert.equal((await c.next(101000)).status,'confirmed');
}));
test('fence revoked after upload cannot publish; last confirmed head preserved',()=>scope(async c=>{
  await c.q.enqueue(c.base);await c.next();
  await c.q.enqueue(await c.change());
  await assert.rejects(()=>c.next(101000,p=>{if(p==='verified')c.r.revoke(2);}),/FENCE_REJECTED/);
  assert.equal(c.r.status().published,1);assert.equal(c.q.status().pending,1);
  assert.equal(c.r.confirmed().headId,c.authority.baseId);
  await assert.rejects(()=>c.next(102000),/FENCE_REJECTED/);
}));
test('queue capacity refuses new data without deleting confirmed or pending',()=>scope(async c=>{
  await c.q.enqueue(c.base);await c.next();
  const f=await c.change();
  await assert.rejects(()=>c.q.enqueue(f),/QUEUE_FULL/);
  assert.equal(c.q.status().count,1);assert.equal(c.q.status().confirmed,1);
},{queue:{maxFrames:1}}));
test('remote capacity refuses new upload and preserves confirmed chain',()=>scope(async c=>{
  await c.q.enqueue(c.base);await c.next();await c.q.enqueue(await c.change());
  await assert.rejects(()=>c.next(101000),/REMOTE_FULL/);
  assert.equal(c.r.status().published,1);assert.equal(c.q.status().pending,1);
},{remote:{maxFrames:1}}));
test('byte budget enforced before storing a frame',()=>scope(async c=>{
  await assert.rejects(()=>c.q.enqueue(c.base),/FRAME_LIMIT|QUEUE_FULL/);
  assert.equal(c.q.status().count,0);
},{queue:{maxBytes:100}}));
test('out-of-order remote publish, conflicting receipt, and skip denied',()=>scope(async c=>{
  await c.q.enqueue(c.base);const f=await c.change();await c.q.enqueue(f);
  const bad={seq:1,id:frameId(f),parent:frameId(c.base),body:f};
  c.r.put(c.authority,bad);
  assert.throws(()=>c.r.publish(c.authority,bad),/PUBLISH_ORDER/);
  assert.throws(()=>c.q.acknowledge({...c.authority,seq:1,id:bad.id}),/ACK_GAP/);
  assert.throws(()=>c.q.acknowledge({...c.authority,seq:0,id:bad.id}),/RECEIPT_MISMATCH/);
  assert.equal(c.q.status().confirmed,0);assert.equal(c.r.status().published,0);
}));
test('competing drains do not bypass reserved retry time',()=>scope(async c=>{
  await c.q.enqueue(c.base);
  // First attempt pauses after durable claim, second observes backoff.
  let unblock,entered;
  const ready=new Promise(r=>entered=r),gate=new Promise(r=>unblock=r);
  const pending=c.next(100000,async p=>{if(p==='claimed'){entered();await gate;}});
  await ready;
  assert.equal((await c.next(100000)).status,'backoff');unblock();
  assert.equal((await pending).status,'confirmed');assert.equal(c.r.status().objects,1);
}));
test('local stored ciphertext corruption refuses restart',()=>scope(async c=>{
  await c.q.enqueue(c.base);
  const db=new DatabaseSync(join(c.root,'queue.db'));
  try{db.prepare('UPDATE frames SET body=? WHERE seq=0').run(Buffer.alloc(64));}finally{db.close();}
  await assert.rejects(()=>queue(join(c.root,'queue.db'),c.key,c.authority),/JOURNAL_CHAIN/);
}));
test('SQLite journal contains encrypted frames, not synthetic row contents',()=>scope(async c=>{
  await c.q.enqueue(c.base);await c.q.enqueue(await c.change());
  for(const suffix of ['','-wal']){
    const raw=await readFile(join(c.root,'queue.db')+suffix).catch(e=>e.code==='ENOENT'?Buffer.alloc(0):Promise.reject(e));
    assert.equal(raw.includes(Buffer.from('nullable-key')),false);
    assert.equal(raw.includes(Buffer.from('order-c')),false);
  }
}));
test('parallel enqueue of forked frames accepts only one, never corrupts journal',()=>scope(async c=>{
  await c.q.enqueue(c.base);
  const before=await c.q.latest();
  transaction(c.db);
  const a=delta(before,await capture(c.file),c.key);
  c.db.exec("INSERT INTO events(note) VALUES('alternative extension')");
  const b=delta(before,await capture(c.file),c.key);
  const other=await queue(join(c.root,'queue.db'),c.key,c.authority);
  try{
    const results=await Promise.allSettled([c.q.enqueue(a),other.enqueue(b)]);
    assert.equal(results.filter(r=>r.status==='fulfilled').length,1);
    assert.match(String(results.find(r=>r.status==='rejected').reason),/QUEUE_RACE|CHAIN_MISMATCH/);
    assert.equal(c.q.status().count,2);
    await c.q.latest();
  }finally{other.close();}
}));
test('lost committed object fails confirmed-chain read instead of silently choosing older head',()=>scope(async c=>{
  await c.q.enqueue(c.base);await c.next();await c.q.enqueue(await c.change());await c.next(101000);
  const h=c.r.confirmed(),db=new DatabaseSync(join(c.root,'remote.db'));
  try{db.exec('PRAGMA foreign_keys=OFF');db.prepare('DELETE FROM objects WHERE id=?').run(h.headId);}finally{db.close();}
  assert.throws(()=>c.r.confirmed(),/OBJECT_MISSING/);
}));
test('frame buffer mutation while asynchronous validation runs cannot change durable ciphertext',()=>scope(async c=>{
  const frame=Buffer.from(c.base),promise=c.q.enqueue(frame);
  frame.fill(0);
  await promise;assert.equal((await c.q.latest()).id,c.authority.baseId);
}));
