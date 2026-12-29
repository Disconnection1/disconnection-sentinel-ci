import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync,symlinkSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fixture,NODE_A,NODE_B,INSTANCE,hash} from './fixture.mjs';
import {PILOT_LIMITS,isPilotOrigin,PILOT_PROTOCOL} from '../coordinator/src/pilot-policy.mjs';
import {createRemote} from '../client/src/r2-client.mjs';
import {configure,loadConfig} from '../client/src/pilot-config.mjs';
import {runPilot} from '../client/src/pilot-scenario.mjs';
const origin='https://disconnection-sentinel-scale-pilot.test.workers.dev';
const ftest=fn=>async()=>{const f=fixture({pilot:true});try{
  const remote=node=>createRemote({origin,node,token:node==='oracle'?NODE_A:NODE_B,transport:f.transport,pilot:true});
  await fn(f,remote('oracle'),remote('termux'));
}finally{f.close();}};
const headers={authorization:'Bearer '+NODE_A,'x-sentinel-node':'oracle','content-type':'application/json'};
test('pilot only permits its dedicated HTTPS hostname and no credentials, path or redirects',()=>{
  assert.ok(isPilotOrigin(origin));
  for(const u of ['https://disconnection-sentinel-pilot.axyro.workers.dev','https://disconnection-sentinel.axyro.workers.dev','http://disconnection-sentinel-scale-pilot.test.workers.dev','https://disconnection-sentinel-scale-pilot.test.workers.dev.evil.test','https://test@disconnection-sentinel-scale-pilot.test.workers.dev',origin+'/other',origin+'?x=1',origin+':444']){
    assert.equal(isPilotOrigin(u),false);
    assert.throws(()=>createRemote({origin:u,token:NODE_A,node:'oracle',transport:fetch,pilot:true}),/PILOT_HOST_REQUIRED/);
  }
});
test('pilot gate rejects production hostname and stays disabled without explicit enable',ftest(async(f,oracle)=>{
  const r=await f.transport('https://disconnection-sentinel.axyro.workers.dev/v1/status',{method:'POST',headers,body:'{}'});
  assert.equal(r.status,404);
  f.env.REPLICA_UPLOADS='disabled';await assert.rejects(oracle.lease('status'),/PILOT_EDGE_DISABLED/);
  f.env.REPLICA_UPLOADS='enabled';f.env.PILOT_PROTOCOL='wrong';await assert.rejects(oracle.lease('status'),/PILOT_EDGE_PROTOCOL/);
  assert.equal(f.db.prepare('SELECT count(*) AS n FROM pilot_rpc').get().n,0);
}));
test('oversized body and bad token never reserve pilot RPC or R2 objects',ftest(async(f)=>{
  const r=await f.transport(origin+'/v1/replica-upload',{method:'PUT',headers:{...headers,'content-length':String(PILOT_LIMITS.maxFrameBytes+1)},body:'x'});
  assert.equal(r.status,413);
  const denial=await f.transport(origin+'/v1/status',{method:'POST',headers:{...headers,authorization:'Bearer '+NODE_B},body:'{}'});
  assert.equal(denial.status,401);assert.equal(f.db.prepare('SELECT count(*) AS n FROM pilot_rpc').get().n,0);
  assert.deepEqual(f.calls,{head:0,put:0,get:0});
}));
test('pilot has a persistent authenticated RPC cap with no reset endpoint',ftest(async(f,oracle)=>{
  f.db.prepare('INSERT INTO pilot_rpc VALUES(1,?)').run(PILOT_LIMITS.maxRpc-1);
  const b=await oracle.budget();assert.equal(b.rpcRemaining,0);assert.equal(b.maxBytes,PILOT_LIMITS.maxBytes);
  await assert.rejects(oracle.lease('status'),/PILOT_RPC_LIMIT/);
  assert.equal(f.db.prepare('SELECT count FROM pilot_rpc').get().count,PILOT_LIMITS.maxRpc);
}));
test('pilot R2 reservations honor the reduced budget before touching R2',ftest(async(f,oracle)=>{
  const g=await oracle.lease('acquire',{instance:INSTANCE});
  f.db.prepare('INSERT INTO upload_reservations(id,node,metadata,bytes) VALUES(?,?,?,?)').run('unused','oracle','[]',PILOT_LIMITS.maxBytes);
  const b=Buffer.from('test'),x={instance:INSTANCE,epoch:g.epoch,generation:1,stream:'1'.repeat(32),seq:0,id:hash(b),parent:null,expectedHead:null,bytes:b.length};
  await assert.rejects(oracle.upload(x,b),/STORAGE_BUDGET/);assert.equal(f.calls.head,0);
}));
test('pilot secrets are new, private, non-overwriting and reject production URL',()=>{
  const dir=mkdtempSync(join(tmpdir(),'pilot-config-')),path=join(dir,'private','keys.json');
  try{assert.throws(()=>configure(path,'https://disconnection-sentinel.axyro.workers.dev'),/PILOT_HOST_REQUIRED/);
    assert.equal(configure(path,origin),true);
    const c=loadConfig(path);assert.equal(c.protocol,PILOT_PROTOCOL);assert.notEqual(c.oracle,c.termux);
    assert.throws(()=>configure(path,origin),/EEXIST/);
    const link=join(dir,'link');symlinkSync(path,link);assert.throws(()=>loadConfig(link),/PILOT_PERMISSIONS/);
  }finally{rmSync(dir,{recursive:true,force:true});}
});
test('whole pilot uses synthetic SQLite, transfers ownership, recovers readback and refuses repeat',ftest(async(f,oracle,termux)=>{
  const report=[];
  const r=await runPilot({oracle,termux,report:s=>report.push(s)});
  assert.equal(r.objects,3);assert.equal(r.attempts,4);
  assert.equal((await oracle.lease('status')).owner,null);
  assert.equal(f.objects.size,3);
  assert.ok(report.some(s=>s.includes('SQLite')));
  await assert.rejects(runPilot({oracle,termux}),/PILOT_ALREADY_USED/);
  assert.equal(f.objects.size,3);
}));
test('pilot enforces reduced object, upload-attempt and object-read quotas',ftest(async(f,oracle)=>{
  const g=await oracle.lease('acquire',{instance:INSTANCE});
  const b=Buffer.from('quota test'),x={instance:INSTANCE,epoch:g.epoch,generation:1,stream:'1'.repeat(32),seq:0,id:hash(b),parent:null,expectedHead:null,bytes:b.length};
  for(let i=0;i<PILOT_LIMITS.maxObjects;i++)f.db.prepare('INSERT INTO upload_reservations(id,node,metadata,bytes) VALUES(?,?,?,?)').run('unused-'+i,'oracle','[]',1);
  await assert.rejects(oracle.upload(x,b),/STORAGE_BUDGET/);assert.equal(f.calls.head,0);
  f.db.exec('DELETE FROM upload_reservations');
  await oracle.upload(x,b);
  f.db.prepare('UPDATE upload_budget SET attempts=?,reads=?').run(PILOT_LIMITS.maxAttempts,PILOT_LIMITS.maxReads);
  const calls={...f.calls};
  await assert.rejects(oracle.upload(x,b),/UPLOAD_BUDGET/);
  await assert.rejects(oracle.get(x.id,x.bytes),/READ_BUDGET/);
  assert.deepEqual(f.calls,calls);
}));
