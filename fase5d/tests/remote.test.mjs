import {test} from 'node:test';
import assert from 'node:assert/strict';
import {randomUUID,generateKeyPairSync,sign} from 'node:crypto';
import {fixture} from './fixture.mjs';
import {campaign} from '../src/campaign5d.mjs';
import {origin5d,api} from '../src/remote5d.mjs';
import {BUDGET,PROTOCOL} from '../coordinator/src/protocol.mjs';

function use(t,opts){const f=fixture(opts);t.after(()=>f.close());return f;}
function identity(role,slot){const k=generateKeyPairSync('ed25519');return {role,slot,instance:randomUUID(),publicKey:k.publicKey.export({type:'spki',format:'der'}).toString('hex'),key:k.privateKey};}
async function setup(f){const list=[identity('oracle','primary'),identity('termux','standby'),identity('oracle','replacement')];for(const {role,slot,instance,publicKey} of list){assert.equal((await f.client.control(role,'enroll',{slot,instance,publicKey})).ok,true);}return list;}
const acq=(f,w)=>f.client.control(w.role,'acquire',{instance:w.instance});
function stopped(w,g){const p={version:1,role:w.role,instance:w.instance,epoch:g.epoch,challenge:g.challenge,result:'exited',pid:123};const statement=JSON.stringify(['sentinel-5a-dummy-stop-v1',...Object.values(p)]);return {...p,signature:sign(null,Buffer.from(statement),w.key).toString('hex')};}
test('full remote protocol: exact restoration in both directions, real synthetic watchdogs, durable authority, one actual PUT per object',async t=>{
 const f=use(t);const r=await campaign({api:f.client,master:f.master});
 assert.equal(r.rows,2);assert.equal(r.botStartAuthorized,false);
 assert.equal(r.status.epoch,3);assert.equal(r.status.owner,null);assert.equal(r.status.stopRequired,false);assert.equal(r.status.counts.objects,8);
 assert.equal(f.calls.put,8);assert.equal(r.status.counts.puts,9);assert.equal(r.status.counts.gets,10);assert.ok(r.status.counts.rpc<BUDGET.rpc);
 f.reopen();const s=await f.client.control('termux','status',{});assert.equal(s.head,r.status.head);assert.equal(s.epoch,3);
 await assert.rejects(campaign({api:f.client,master:f.master,large:false}),/CAMPAIGN_ALREADY_USED/);
});
test('forged stop proof, wrong role, expiry and no planned handoff do not permit replacement',async t=>{
 let time=Date.now();const f=use(t,{clock:()=>time});const [o,tm,r]=await setup(f);const g=await acq(f,o);assert.ok(g.ok);
 assert.equal((await acq(f,tm)).error,'PREVIOUS_STOP_UNPROVEN');
 assert.equal((await f.client.control('oracle','stopped',{...stopped(o,g),signature:'0'.repeat(128)})).error,'SIGNATURE_INVALID');
 assert.equal((await f.client.control('termux','stopped',stopped(o,g))).error,'INSTANCE_NOT_ENROLLED');
 assert.equal((await f.client.control('oracle','stopped',stopped(o,{...g,challenge:'f'.repeat(64)}))).error,'STOP_BINDING_MISMATCH');
 time+=121000;f.reopen();assert.equal((await acq(f,tm)).error,'PREVIOUS_STOP_UNPROVEN');assert.equal((await acq(f,r)).error,'PREVIOUS_STOP_UNPROVEN');assert.equal((await acq(f,o)).error,'PREVIOUS_STOP_UNPROVEN');
 assert.ok((await f.client.control('oracle','stopped',stopped(o,g))).ok);
 assert.equal((await acq(f,tm)).error,'HANDOFF_REQUIRED');
 assert.equal((await acq(f,o)).error,'INSTANCE_RETIRED');
});
test('initial standby, identity replacement, incomplete enrolment, and unauthenticated requests are blocked',async t=>{
 const f=use(t),o=identity('oracle','primary');
 assert.ok((await f.client.control('oracle','enroll',{slot:o.slot,instance:o.instance,publicKey:o.publicKey})).ok);
 assert.equal((await acq(f,o)).error,'ENROLLMENT_INCOMPLETE');
 const another=identity('oracle','primary');assert.equal((await f.client.control('oracle','enroll',{slot:another.slot,instance:another.instance,publicKey:another.publicKey})).error,'ENROLLMENT_LOCKED');
 for(const [role,slot] of [['termux','standby'],['oracle','replacement']]){const q=identity(role,slot);assert.ok((await f.client.control(role,'enroll',{slot,instance:q.instance,publicKey:q.publicKey})).ok);if(slot==='standby')t.tm=q;}
 assert.equal((await acq(f,t.tm)).error,'PRIMARY_NOT_INITIALIZED');
 const bad=api({url:f.url,keys:{...f.keys,oracle:'0'.repeat(64)},local:true,transport:f.transport});assert.equal((await bad.control('oracle','status',{})).error,'UNAUTHORIZED');
 for(const action of ['db-ack','pair-ack','release','reset','isolate'])assert.equal((await f.client.control('oracle',action,{})).error,'NOT_FOUND');
 f.env.PILOT_MODE='disabled';assert.equal((await f.client.control('oracle','status',{})).error,'PILOT_DISABLED');
});
test('corrupt remote ciphertext prevents ready and dummy start after transfer',async t=>{
 const f=use(t),client={...f.client,pair:async(n,a,x)=>{if(n==='termux'&&a==='chunk'){const s=f.row();f.corrupt(s.pairs[s.head].d.chunks[x.index].id);}return f.client.pair(n,a,x);}};
 await assert.rejects(campaign({api:client,master:f.master,large:false}),/OBJECT_INTEGRITY/);
 const s=f.row();assert.equal(s.lease.epoch,2);assert.equal(s.ready,false);assert.ok(s.fence);assert.equal(s.handoff.target,s.lease.instance);
});
test('persistent authenticated application RPC budget includes rejected operations',async t=>{
 const f=use(t);for(let i=0;i<BUDGET.rpc;i++){const r=await f.client.control('oracle','status',i%2?{extra:true}:{});assert.equal(r.ok,i%2===0);}
 f.reopen();assert.equal((await f.client.control('oracle','status',{})).error,'RPC_BUDGET');assert.equal(f.row().counts.rpc,BUDGET.rpc);assert.equal(f.calls.put,0);
});
test('restrict host, no redirects or unbounded response; public health never authorizes start',async t=>{
 const f=use(t);
 for(const url of ['http://evil.test','https://disconnection-sentinel.axyro.workers.dev','https://disconnection-sentinel-5d-pilot.axyro.workers.dev/a','https://u:p@disconnection-sentinel-5d-pilot.axyro.workers.dev'])assert.throws(()=>origin5d(url),/PILOT_URL/);
 assert.equal(origin5d('https://disconnection-sentinel-5d-pilot.axyro.workers.dev/'),'https://disconnection-sentinel-5d-pilot.axyro.workers.dev');
 const r=await f.route(new Request(f.url+'/health'),f.env);assert.equal((await r.json()).botStartAuthorized,false);
 const client=api({url:f.url,keys:f.keys,local:true,transport:async(u,o)=>{assert.equal(o.redirect,'error');return new Response('x'.repeat(40000),{headers:{'x-sentinel-protocol':PROTOCOL}});}});
 await assert.rejects(client.control('oracle','status',{}),/RESPONSE_LIMIT/);
});
test('wrong upload bytes cannot confirm the independent DB or publish a pair',async t=>{
 const f=use(t);let altered=false;
 const a=api({url:f.url,keys:f.keys,local:true,transport:(url,opts)=>{
  if(!altered&&url.endsWith('/db-upload')){altered=true;const b=Buffer.from(opts.body);b[0]^=255;opts={...opts,body:b};}
  return f.transport(url,opts);
 }});
 await assert.rejects(campaign({api:a,master:f.master,large:false}),/CHECKSUM/);
 const s=f.row();assert.equal(s.db,null);assert.equal(s.head,null);assert.equal(s.counts.objects,1);
 assert.equal(Object.values(s.objects)[0].confirmed,false);assert.equal(f.objects.size,0);
});
test('a replacement cannot present an unsigned frame or cross-role transfer',async t=>{
 const f=use(t),[o,tm]=await setup(f),g=await acq(f,o);
 const x={instance:o.instance,epoch:g.epoch,frame:{}};
 assert.equal((await f.client.request('oracle','db-upload',x,{binary:Buffer.from('x')})).error,'FRAME_INVALID');
 const h='a'.repeat(64);
 assert.equal((await f.client.control('termux','ready',{instance:tm.instance,epoch:g.epoch,head:h,dbHead:h,dbHash:h,archiveHash:h})).error,'RECOVERY_NOT_PINNED');
 assert.equal((await f.client.control('oracle','handoff',{instance:o.instance,epoch:g.epoch,head:h,to:tm.role,target:tm.instance})).error,'HANDOFF_INVALID');
 assert.equal(f.calls.put,0);assert.equal(f.row().head,null);
});
