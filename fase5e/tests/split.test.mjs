import {test} from 'node:test';
import assert from 'node:assert/strict';
import {randomUUID,generateKeyPairSync,sign} from 'node:crypto';
import {mkdtempSync,rmSync,writeFileSync,mkdirSync,chmodSync,readFileSync,existsSync} from 'node:fs';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {fixture} from './fixture.mjs';
import {listenFixture} from './http-fixture.mjs';
import {runTwo} from './two-processes.mjs';
import {splitTrial} from '../src/split.mjs';
import {api,origin5e} from '../src/remote5e.mjs';
import {configure,load,oracleFile,workerSecret,importOracle,validateNode,begin,charge} from '../src/private5e.mjs';
import {requireProductionPermit,productionStartAuthorized} from '../guard/entry-guard.mjs';
import {auditLaunch} from '../guard/audit.mjs';
import {BUDGET,PROTOCOL} from '../coordinator/src/protocol.mjs';
function use(t,opts){const f=fixture(opts);t.after(()=>f.close());return f;}
function home(t){const r=mkdtempSync(join(tmpdir(),'sentinel5e-test-'));t.after(()=>rmSync(r,{recursive:true,force:true}));return r;}
const url='https://disconnection-sentinel-5e-pilot.axyro.workers.dev';
function identity(role,slot){const k=generateKeyPairSync('ed25519');return {role,slot,instance:randomUUID(),publicKey:k.publicKey.export({type:'spki',format:'der'}).toString('hex'),key:k.privateKey};}
async function setup(f){const list=[identity('oracle','primary'),identity('termux','standby'),identity('oracle','replacement')];for(const {role,slot,instance,publicKey} of list)assert.ok((await f.client.control(role,'enroll',{slot,instance,publicKey})).ok);return list;}
const acq=(f,w)=>f.client.control(w.role,'acquire',{instance:w.instance});
function stopped(w,g){const p={version:1,role:w.role,instance:w.instance,epoch:g.epoch,challenge:g.challenge,result:'exited',pid:123};const statement=JSON.stringify(['sentinel-5a-dummy-stop-v1',...Object.values(p)]);return {...p,signature:sign(null,Buffer.from(statement),w.key).toString('hex')};}

test('two separate Node processes exchange full-size SQLite and session through actual loopback HTTP; both deny concurrent acquisition; final state durable',async t=>{
 const f=use(t);const server=await listenFixture(f);t.after(()=>server.close());
 const events=[];const [tm,o]=await runTwo({url:server.url,credentials:f.credentials,large:true,report:s=>events.push(s)});
 assert.equal(tm.rows,2);assert.equal(o.rows,2);assert.equal(o.status.epoch,3);assert.equal(o.status.owner,null);
 assert.equal(o.status.stopRequired,false);assert.equal(o.status.running,null);assert.equal(o.status.counts.objects,8);
 assert.equal(f.calls.put,8);assert.equal(o.status.counts.puts,9);assert.equal(o.status.counts.gets,10);
 assert.ok(events.some(s=>s.includes('ÉPOCA 1 · arranque simultáneo DENEGADO')));assert.ok(events.some(s=>s.includes('ÉPOCA 2 · arranque simultáneo DENEGADO')));
 f.reopen();const s=await f.client.control('termux','status',{});assert.equal(s.head,o.status.head);assert.equal(s.epoch,3);
});
test('partition after real synthetic process starts stops local watchdog, preserves fence, no successor or automatic release',async t=>{
 const f=use(t),ctl=new AbortController();let started=false;const root=home(t);
 // Use exact dedicated private lab root names expected by the watchdog.
 const roots=['oracle','termux'].map(x=>{const p=join(root,'sentinel5a-'+x);mkdirSync(p,{mode:0o700});return p;});
 const client=n=>api({url:f.url,keys:{[n]:f.keys[n]},local:true,transport:async(u,o)=>{
  if(n==='oracle'&&started&&u.endsWith('/status'))throw Error('simulated partition');
  const r=await f.transport(u,o);if(n==='oracle'&&u.endsWith('/mark-running')&&r.ok)started=true;return r;
 }});
 const go=(role,root)=>splitTrial({role,api:client(role),master:f.master,root,preserveOnError:true,pollMs:100,waitMs:8000,signal:ctl.signal}).catch(e=>{ctl.abort();throw e;});
 const settled=await Promise.allSettled([go('oracle',roots[0]),go('termux',roots[1])]);
 assert.ok(started);assert.ok(settled.every(x=>x.status==='rejected'));
 const s=f.row();assert.equal(s.lease.epoch,1);assert.ok(s.fence);assert.equal(s.head,null);assert.equal(s.counts.objects,0);
 assert.equal((await f.client.control('termux','acquire',{instance:s.roster.standby.instance})).error,'PREVIOUS_STOP_UNPROVEN');
 const proofPath=join(roots[0],'stop-oracle-'+s.roster.primary.instance+'.json');assert.ok(existsSync(proofPath));assert.equal(JSON.parse(readFileSync(proofPath)).result,'exited');
});
test('corrupted pair prevents destination running, preserved fence; no handoff back',async t=>{
 const f=use(t),ctl=new AbortController();let corrupted=false;
 const client=n=>{const a=api({url:f.url,keys:{[n]:f.keys[n]},local:true,transport:f.transport});return n==='termux'?{...a,pair:async(...args)=>{if(args[1]==='chunk'&&!corrupted){corrupted=true;const s=f.row();f.corrupt(s.pairs[s.head].d.chunks[args[2].index].id);}return a.pair(...args);}}:a;};
 const go=role=>splitTrial({role,api:client(role),master:f.master,pollMs:100,waitMs:8000,signal:ctl.signal}).catch(e=>{ctl.abort();throw e;});
 const r=await Promise.allSettled([go('oracle'),go('termux')]);assert.ok(corrupted);assert.ok(r.every(v=>v.status==='rejected'));
 assert.ok(r.some(v=>v.reason?.message==='OBJECT_INTEGRITY'));const s=f.row();assert.equal(s.lease.epoch,2);assert.equal(s.ready,false);assert.equal(s.running,null);assert.ok(s.fence);
});
test('proof of observed start bound to the current ready role, probe only valid for other designated enrolled role',async t=>{
 const f=use(t),[o,tm,r]=await setup(f),g=await acq(f,o);assert.ok(g.ok);
 const q={instance:tm.instance,epoch:g.epoch};
 assert.equal((await f.client.control('termux','mark-running',q)).error,'RUNNING_NOT_READY');
 assert.equal((await f.client.control('termux','probe-denied',q)).error,'PROBE_INVALID');
 assert.equal((await acq(f,tm)).error,'PREVIOUS_STOP_UNPROVEN');
 assert.ok((await f.client.control('oracle','mark-running',{instance:o.instance,epoch:g.epoch})).running);
 assert.equal((await f.client.control('oracle','probe-denied',{instance:r.instance,epoch:g.epoch})).error,'PROBE_INVALID');
 assert.ok((await f.client.control('termux','probe-denied',q)).denied);
 assert.equal(f.row().probes[1],tm.instance);
});
test('lease expiry, forged stop, missing handoff and retired identities all fail closed',async t=>{
 let time=Date.now();const f=use(t,{clock:()=>time});const [o,tm,r]=await setup(f),g=await acq(f,o);assert.ok(g.ok);
 assert.equal((await f.client.control('oracle','stopped',{...stopped(o,g),signature:'0'.repeat(128)})).error,'SIGNATURE_INVALID');
 assert.equal((await f.client.control('termux','stopped',stopped(o,g))).error,'INSTANCE_NOT_ENROLLED');
 time+=121000;f.reopen();for(const w of [o,tm,r])assert.equal((await acq(f,w)).error,'PREVIOUS_STOP_UNPROVEN');
 assert.ok((await f.client.control('oracle','stopped',stopped(o,g))).ok);
 assert.equal((await acq(f,tm)).error,'HANDOFF_REQUIRED');assert.equal((await acq(f,o)).error,'INSTANCE_RETIRED');
});
test('separate host provisioning files, correct key derivation, no overwrite, private permissions and no cross-role token',async t=>{
 const h=home(t),a=join(h,'termux'),b=join(h,'oracle');
 configure(a,url);const tcfg=load(a),keys=workerSecret(a),file=oracleFile(a);assert.equal(tcfg.role,'termux');assert.equal(tcfg.token,keys.termux);assert.equal(tcfg.oracle,undefined);
 importOracle(b,file);const ocfg=load(b);assert.equal(ocfg.role,'oracle');assert.equal(ocfg.token,keys.oracle);assert.equal(ocfg.master,tcfg.master);assert.notEqual(ocfg.token,tcfg.token);
 assert.throws(()=>configure(a,url));assert.throws(()=>importOracle(b,file));assert.throws(()=>workerSecret(b),/ROLE_INVALID/);
 assert.throws(()=>validateNode({...ocfg,master:'f'.repeat(64)}),/CONFIG_KEY_MISMATCH/);
 chmodSync(file,0o644);assert.throws(()=>importOracle(join(h,'bad'),file),/PRIVATE_PATH/);chmodSync(file,0o600);
 const client=api({url,keys:{termux:tcfg.token},transport:()=>{throw Error('NOT_EXPECTED');}});
 await assert.rejects(client.control('oracle','status',{}),/ROLE_TOKEN_MISSING/);
 begin(a);assert.throws(()=>begin(a),/CAMPAIGN_ALREADY_ATTEMPTED/);for(let i=0;i<240;i++)charge(a);assert.throws(()=>charge(a),/CLIENT_BUDGET/);
});
test('coordinator authenticated budget persists; unknown endpoints and wrong credentials denied',async t=>{
 const f=use(t);const bad=api({url:f.url,keys:{oracle:'0'.repeat(64)},local:true,transport:f.transport});assert.equal((await bad.control('oracle','status',{})).error,'UNAUTHORIZED');
 for(const a of ['db-ack','pair-ack','release','isolate','reset','start-real'])assert.equal((await f.client.control('oracle',a,{})).error,'NOT_FOUND');
 for(let i=0;i<BUDGET.rpc;i++){const r=await f.client.control('oracle','status',i%2?{extra:true}:{});assert.equal(r.ok,i%2===0);}
 f.reopen();assert.equal((await f.client.control('oracle','status',{})).error,'RPC_BUDGET');assert.equal(f.row().counts.rpc,BUDGET.rpc);
});
test('production entry is intentionally locked; explicit project audit only, no changes to actual process',t=>{
 const h=home(t),p=join(h,'DISCONNECTION');mkdirSync(p);writeFileSync(join(p,'index.js'),'// test');writeFileSync(join(p,'package.json'),JSON.stringify({scripts:{start:'node index.js',dev:'PRIVATE_VALUE'}}));
 assert.throws(()=>requireProductionPermit({ok:true,botStartAuthorized:true,mode:'production'}),/SENTINEL_PRODUCTION_LOCKED/);assert.equal(productionStartAuthorized,false);
 const r=auditLaunch(p);assert.equal(r.entry,'index.js');assert.equal(r.scripts,2);assert.equal(r.bootGuardInstalled,false);assert.equal(r.productionStartAuthorized,false);assert.ok(!JSON.stringify(r).includes('PRIVATE_VALUE'));
 assert.throws(()=>auditLaunch(h),/PROJECT_PATH/);assert.equal(readFileSync(join(p,'index.js'),'utf8'),'// test');
});
test('restricted worker origin, bounded JSON and no unconditional authorization in public health',async t=>{
 const f=use(t);for(const u of ['https://evil.test','https://disconnection-sentinel-5d-pilot.axyro.workers.dev','https://disconnection-sentinel-5e-pilot.axyro.workers.dev/a'])assert.throws(()=>origin5e(u),/PILOT_URL/);
 assert.equal(origin5e(url),url);assert.equal((await (await f.route(new Request(f.url+'/health'),f.env)).json()).botStartAuthorized,false);
 const a=api({url:f.url,keys:f.keys,local:true,transport:async()=>new Response('x'.repeat(40000),{headers:{'x-sentinel-protocol':PROTOCOL}})});await assert.rejects(a.control('oracle','status',{}),/RESPONSE_LIMIT/);
});
