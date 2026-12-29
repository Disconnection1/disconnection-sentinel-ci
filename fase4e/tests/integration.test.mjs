import test from 'node:test';
import assert from 'node:assert/strict';
import {randomBytes} from 'node:crypto';
import {join} from 'node:path';
import {fixture,NODE_A,NODE_B,INSTANCE,INSTANCE_B,hash} from './fixture.mjs';
import {createRemote,drainRemote,restoreRemote} from '../client/src/r2-client.mjs';
import {fixture as source,transaction} from '../client/src/fixture.mjs';
import {capture,temp} from '../client/src/snapshot.mjs';
import {newStream,full,delta,frameId} from '../client/src/frames.mjs';
import {queue} from '../client/src/journal.mjs';
import {MAX_OBJECTS,MAX_RESERVED_BYTES,MAX_UPLOAD_ATTEMPTS,MAX_READS} from '../coordinator/src/uploads.mjs';
const origin='http://127.0.0.1:12345';
const helpers=f=>{
  const oracle=createRemote({origin,node:'oracle',token:NODE_A,transport:f.transport}),termux=createRemote({origin,node:'termux',token:NODE_B,transport:f.transport});
  assert.equal(f.command('oracle','acquire',{instance:INSTANCE}).status,200);
  return {oracle,termux};
};
const withF=fn=>async()=>{const f=fixture();try{await fn(f,helpers(f));}finally{f.close();}};
const b=Buffer.from('synthetic ciphertext');
const base=(body=b,over={})=>({instance:INSTANCE,epoch:1,generation:1,stream:'1'.repeat(32),seq:0,id:hash(body),parent:null,expectedHead:null,bytes:body.length,...over});
const upload=(f,x,body=b,token=NODE_A,node='oracle')=>f.transport(origin+'/v1/replica-upload',{method:'PUT',headers:{authorization:'Bearer '+token,'x-sentinel-node':node,'content-type':'application/octet-stream','content-length':String(body.length),'x-sentinel-frame':JSON.stringify(x)},body});
test('default gate and direct commit bypass blocked before R2',withF(async(f,{oracle})=>{
  f.env.REPLICA_UPLOADS='disabled';await assert.rejects(oracle.upload(base(),b),/REPLICA_DISABLED/);
  assert.equal(f.command('oracle','replica-commit',base()).body.error,'REPLICA_DISABLED');
  assert.deepEqual(f.calls,{head:0,put:0,get:0});
}));
test('auth and non-owner rejected before any R2 access',withF(async(f,{termux})=>{
  assert.equal((await upload(f,base(),b,NODE_B)).status,401);
  await assert.rejects(termux.upload(base(),b),/LEASE_NOT_OWNED/);assert.deepEqual(f.calls,{head:0,put:0,get:0});
}));
test('bad checksum, truncated body, oversized claims never advance head',withF(async(f,{oracle})=>{
  const wrong=Buffer.alloc(b.length,1);assert.equal((await upload(f,base(),wrong)).status,503);
  assert.equal((await upload(f,{...base(),bytes:b.length+1})).status,400);
  assert.equal((await oracle.status()).head,null);
  assert.equal(f.objects.size,0);
}));
test('idempotent replay with native checksum and readback, no overwrite',withF(async(f,{oracle,termux})=>{
  assert.equal((await oracle.upload(base(),b)).duplicate,false);
  assert.equal((await oracle.upload(base(),b)).duplicate,true);
  assert.equal(f.calls.put,1);assert.deepEqual(await termux.get(hash(b),b.length),b);
  assert.equal((await oracle.budget()).objects,1);assert.equal((await oracle.budget()).attempts,2);
}));
test('missing or damaged committed object fails closed, not silently restored',withF(async(f,{oracle,termux})=>{
  await oracle.upload(base(),b);const id=hash(b),storageKey='dc-scale4e-v1/'+id+'.dci';
  f.objects.get(storageKey).meta.checksums={};await assert.rejects(termux.get(id,b.length),/OBJECT_INTEGRITY/);
  await assert.rejects(oracle.upload(base(),b),/OBJECT_INTEGRITY/);
  f.objects.delete(storageKey);await assert.rejects(termux.get(id,b.length),/OBJECT_INTEGRITY/);
}));
test('unconfirmed orphan inaccessible; epoch expires during upload',withF(async(f,{oracle,termux})=>{
  f.hook(()=>{f.tick(120000);assert.equal(f.command('termux','acquire',{instance:INSTANCE_B}).status,200);});
  await assert.rejects(oracle.upload(base(),b),/LEASE_NOT_OWNED/);
  assert.equal(f.objects.size,1);assert.equal((await oracle.status()).head,null);
  await assert.rejects(termux.get(hash(b),b.length),/OBJECT_NOT_CONFIRMED/);
}));
test('concurrent extensions select only one head even if both objects upload',withF(async(f,{oracle})=>{
  await oracle.upload(base(),b);
  const a=Buffer.from('delta one'),c=Buffer.from('delta two');
  const meta=x=>base(x,{seq:1,parent:hash(b),expectedHead:hash(b)});
  const r=await Promise.allSettled([oracle.upload(meta(a),a),oracle.upload(meta(c),c)]);
  assert.equal(r.filter(x=>x.status==='fulfilled').length,1);
  assert.match(r.find(x=>x.status==='rejected').reason.message,/HEAD_CHANGED/);
  assert.equal((await oracle.status()).head.seq,1);
}));
test('reserved but never written bytes count against hard quota',withF(async(f,{oracle})=>{
  f.db.prepare('INSERT INTO upload_reservations(id,node,metadata,bytes) VALUES(?,?,?,?)').run('unused','oracle','[]',MAX_RESERVED_BYTES);
  await assert.rejects(oracle.upload(base(),b),/STORAGE_BUDGET/);assert.equal(f.calls.put,0);
}));
test('object, attempts and read quotas block before R2',withF(async(f,{oracle})=>{
  for(let i=0;i<MAX_OBJECTS;i++)f.db.prepare('INSERT INTO upload_reservations(id,node,metadata,bytes) VALUES(?,?,?,?)').run(String(i),'oracle','[]',1);
  await assert.rejects(oracle.upload(base(),b),/STORAGE_BUDGET/);
  f.db.exec('DELETE FROM upload_reservations');await oracle.upload(base(),b);
  f.db.prepare('UPDATE upload_budget SET attempts=?,reads=?').run(MAX_UPLOAD_ATTEMPTS,MAX_READS);
  const calls={...f.calls};
  await assert.rejects(oracle.upload(base(),b),/UPLOAD_BUDGET/);
  await assert.rejects(oracle.get(hash(b),b.length),/READ_BUDGET/);assert.deepEqual(f.calls,calls);
}));
test('cannot contact live URLs with this stage',()=>assert.throws(()=>createRemote({origin:'https://disconnection-sentinel.axyro.workers.dev',node:'oracle',token:NODE_A,transport:fetch}),/LOCAL_ONLY/));
test('durable queue survives lost receipt, downloads and reconstructs real synthetic SQLite',withF(async(f,{oracle,termux})=>{
  await temp(async dir=>{
    const path=join(dir,'source.db'),db=source(path),key=randomBytes(32),a={stream:newStream(),epoch:1,instance:INSTANCE,generation:1,expectedHead:null};
    let q;try{
      const frame=full(await capture(path),key,a);a.baseId=frameId(frame);
      const open=opts=>queue(join(dir,'queue.db'),key,a,opts);
      q=await open({create:true});await q.enqueue(frame);transaction(db);
      const last=await capture(path);await q.enqueue(delta(await q.latest(),last,key));
      await assert.rejects(drainRemote(q,oracle,a,{now:1000,hook:()=>{throw Error('LOST_RECEIPT');}}),/LOST_RECEIPT/);
      q.close();q=await open();assert.equal(q.status().pending,2);
      assert.equal((await drainRemote(q,oracle,a,{now:1001})).status,'backoff');
      assert.equal((await drainRemote(q,oracle,a,{now:2000})).status,'confirmed');
      assert.equal((await drainRemote(q,oracle,a,{now:2000})).status,'confirmed');
      assert.equal(q.status().pending,0);assert.equal(f.objects.size,2);
      const r=await restoreRemote(termux,key,(await termux.status()).head.id);
      assert.deepEqual(r.db,last);
      await assert.rejects(restoreRemote(termux,randomBytes(32),r.id),/AUTH|FRAME/);
    }finally{q?.close();db.close();}
  });
}));
test('same ciphertext races safely; conditional put never replaces an existing hash',withF(async(f,{oracle})=>{
  const r=await Promise.all([oracle.upload(base(),b),oracle.upload(base(),b)]);
  assert.deepEqual(r.map(x=>x.duplicate).sort(),[false,true]);
  assert.equal(f.objects.size,1);assert.equal((await oracle.budget()).objects,1);
}));
test('release after upload fencing and safe rebase with new owner',withF(async(f,{oracle,termux})=>{
  await oracle.upload(base(),b);
  f.command('oracle','release',{instance:INSTANCE,epoch:1});
  assert.equal(f.command('termux','acquire',{instance:INSTANCE_B}).body.epoch,2);
  await assert.rejects(oracle.upload(base(),b),/LEASE_NOT_OWNED/);
  const c=Buffer.from('next base'),x=base(c,{instance:INSTANCE_B,epoch:2,stream:'2'.repeat(32),generation:2,expectedHead:hash(b)});
  assert.equal((await termux.upload(x,c)).storageVerified,true);
  assert.equal((await termux.status()).previousHead.id,hash(b));
  assert.deepEqual(await oracle.get(hash(b),b.length),b);
}));
test('readback independently detects bytes differing from trusted stored metadata',withF(async(f,{oracle,termux})=>{
  await oracle.upload(base(),b);
  f.objects.get('dc-scale4e-v1/'+hash(b)+'.dci').body[0]^=1;
  await assert.rejects(termux.get(hash(b),b.length),/READBACK_FAILED/);
}));
test('unverified legacy metadata cannot seed a verified chain',withF(async(f,{oracle})=>{
  const x=base();
  f.db.prepare('INSERT INTO replica_frames VALUES(?,?,?,?,?,?,?,?,?)').run(1,0,x.stream,1,x.id,null,null,x.bytes,1000);
  const c=Buffer.from('delta'),y=base(c,{seq:1,parent:x.id,expectedHead:x.id});
  await assert.rejects(oracle.upload(y,c),/UNVERIFIED_LEGACY_HEAD/);
  assert.equal(f.calls.head,0);
}));

// A streaming PUT may still be in flight when HEAD finds the object.
// A mock Request backed by a buffered string does not exercise cancellation.
function streamedRetry(f,x,chunks,{onChunk=()=>{},fault=false}={}){
  let i=0,ended=false,cancelled=false,received=0;
  const body=new ReadableStream({
    pull(c){
      if(i===chunks.length){
        if(fault){c.error(Error('INTERRUPTED_UPLOAD'));return;}
        ended=true;c.close();return;
      }
      const part=chunks[i++];received+=part.byteLength;onChunk(i);c.enqueue(part);
    },
    cancel(){cancelled=true;}
  },{highWaterMark:0});
  const ready=f.transport(origin+'/v1/replica-upload',{method:'PUT',headers:{
    authorization:'Bearer '+NODE_A,'x-sentinel-node':'oracle',
    'content-type':'application/octet-stream','content-length':String(x.bytes),
    'x-sentinel-frame':JSON.stringify(x)},body,duplex:'half'});
  return {ready,status:()=>({ended,cancelled,received})};
}
test('existing 8 MiB object: duplicate PUT drains every chunk without cancellation or extra write',withF(async(f,{oracle,termux})=>{
  const bytes=randomBytes(8*1024*1024),x=base(bytes);
  await oracle.upload(x,bytes);
  const chunks=Array.from({length:128},(_,i)=>bytes.subarray(i*65536,(i+1)*65536));
  const retry=streamedRetry(f,x,chunks);
  const res=await retry.ready;assert.equal(res.status,200);assert.equal((await res.json()).duplicate,true);
  assert.deepEqual(retry.status(),{ended:true,cancelled:false,received:bytes.length});
  assert.equal(f.calls.put,1);
  assert.deepEqual(await termux.get(x.id,x.bytes),bytes);
}));
test('a truncated duplicate cannot confirm an orphan after an ambiguous upload',withF(async(f,{oracle})=>{
  const x=base();
  f.hook(()=>{throw Error('CONNECTION_LOST_AFTER_PUT');});
  await assert.rejects(oracle.upload(x,b),/COORDINATOR_UNAVAILABLE/);
  assert.equal(f.objects.size,1);assert.equal((await oracle.status()).head,null);
  f.hook(null);
  const retry=streamedRetry(f,x,[b.subarray(0,5)]);
  const r=await retry.ready;assert.equal(r.status,400);
  assert.equal((await r.json()).error,'BODY_LENGTH');
  assert.equal((await oracle.status()).head,null);
  assert.equal((await oracle.upload(x,b)).storageVerified,true);assert.equal(f.calls.put,1);
}));
test('an interrupted stream with existing object receives no successful receipt',withF(async(f,{oracle})=>{
  const x=base();await oracle.upload(x,b);
  const retry=streamedRetry(f,x,[b.subarray(0,5)],{fault:true});
  const res=await retry.ready;assert.equal(res.status,400);
  assert.equal((await res.json()).error,'BODY_LENGTH');
  assert.equal(f.calls.put,1);assert.equal((await oracle.status()).head.id,x.id);
}));
test('authority is rechecked after a streamed reattempt, including orphan recovery',withF(async(f,{oracle})=>{
  const x=base();
  f.hook(()=>{throw Error('LOST_RECEIPT');});
  await assert.rejects(oracle.upload(x,b),/COORDINATOR_UNAVAILABLE/);
  f.hook(null);
  const retry=streamedRetry(f,x,[b.subarray(0,5),b.subarray(5)],{onChunk(i){
    if(i===2){f.tick(120000);assert.equal(f.command('termux','acquire',{instance:INSTANCE_B}).status,200);}
  }});
  const r=await retry.ready;assert.equal(r.status,409);assert.equal((await r.json()).error,'LEASE_NOT_OWNED');
  assert.equal((await oracle.status()).head,null);assert.equal(f.calls.put,1);
}));
