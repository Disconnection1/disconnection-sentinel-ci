// Linux-only local workerd check. Never deploys or connects to a remote Worker.
// Uses a generated test entrypoint and local-only R2 and DO resources.
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {randomBytes} from 'node:crypto';
import {mkdtemp,cp,writeFile,rm,readFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {dirname,join,resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import net from 'node:net';
import {setTimeout as sleep} from 'node:timers/promises';
import {fixture,instance,digest} from '../../tests/fixture.mjs';
import {keyId,publicKeyHex,restoreVerified,attestMaintenance} from '../../client/checkpoint.mjs';
const root=resolve(dirname(fileURLToPath(import.meta.url)),'..'),work=await mkdtemp(join(tmpdir(),'sentinel-4j-runtime-'));
const f=fixture(),keys={oracle:randomBytes(32).toString('hex'),termux:randomBytes(32).toString('hex')};
const server=net.createServer();await new Promise((res,rej)=>{server.once('error',rej);server.listen(0,'127.0.0.1',res);});
const {port}=server.address();await new Promise((res,rej)=>server.close(e=>e?rej(e):res()));
const endpoint='http://127.0.0.1:'+port;let child=null,log='';
const scrub=s=>s.replaceAll(keys.oracle,'[redacted]').replaceAll(keys.termux,'[redacted]');
async function req(node,path,input={},binary=null){
  const method=binary?'PUT':path.startsWith('replica-object/')?'GET':'POST',headers={authorization:'Bearer '+keys[node],'x-sentinel-node':node,'content-type':binary?'application/octet-stream':'application/json',...(binary?{'content-length':String(binary.length),'x-sentinel-frame':JSON.stringify(input)}:{})};
  return fetch(endpoint+'/v1/'+path,{method,headers,body:method==='GET'?undefined:binary??JSON.stringify(input),redirect:'error',signal:AbortSignal.timeout(10000)});
}
async function json(node,path,input={},binary=null){const r=await req(node,path,input,binary),b=await r.json();if(!r.ok)throw Error(b.error);return b;}
const remote=node=>({status:()=>json(node,'replica-status'),manifest:headId=>json(node,'replica-manifest',{headId}),lease:(a,x={})=>json(node,a,x),upload:(x,b)=>json(node,'replica-upload',x,b),budget:()=>json(node,'replica-budget'),gc:(a,x={})=>json(node,'gc-'+a,x),get:async(id,n)=>{const r=await req(node,'replica-object/'+id);if(!r.ok)throw Error((await r.json()).error);const b=Buffer.from(await r.arrayBuffer());assert.equal(b.length,n);return b;}});
async function stop(){
  if(!child)return;const p=child;child=null;
  try{process.kill(-p.pid,'SIGTERM');}catch(e){if(e.code!=='ESRCH')throw e;}
  for(let i=0;i<100&&p.exitCode===null&&p.signalCode===null;i++)await sleep(50);
  try{process.kill(-p.pid,'SIGKILL');}catch(e){if(e.code!=='ESRCH')throw e;}
  for(let i=0;i<40&&p.exitCode===null&&p.signalCode===null;i++)await sleep(50);
  assert(p.exitCode!==null||p.signalCode!==null,'RUNTIME_NOT_STOPPED');
}
async function start(enabled,offset=0){
  const cfg=JSON.parse(await readFile(join(root,'wrangler.jsonc'),'utf8'));
  cfg.name='sentinel-4j-local-only';cfg.main=enabled?'src/local-entry.mjs':'src/locked-entry.mjs';cfg.workers_dev=false;cfg.vars.REPLICA_UPLOADS='enabled';cfg.vars.MAINTENANCE_MODE='enabled';cfg.vars.TEST_OFFSET=String(offset);cfg.r2_buckets=[{binding:'REPLICA_R2',bucket_name:'sentinel-4j-local-only',remote:false}];
  await writeFile(join(work,'wrangler.jsonc'),JSON.stringify(cfg));
  const pkg=JSON.parse(await readFile(join(root,'node_modules/wrangler/package.json'),'utf8')),bin=typeof pkg.bin==='string'?pkg.bin:pkg.bin.wrangler,env={...process.env,CI:'true',WRANGLER_SEND_METRICS:'false'};
  for(const k of Object.keys(env))if(/^CLOUDFLARE_|^CF_API_/i.test(k))delete env[k];
  child=spawn(process.execPath,[join(root,'node_modules/wrangler',bin),'dev','--local','--ip','127.0.0.1','--port',String(port),'--persist-to',join(work,'state')],{cwd:work,env,detached:true,stdio:['ignore','pipe','pipe']});
  const p=child;let error;p.on('error',e=>{error=e;});for(const stream of [p.stdout,p.stderr])stream.on('data',b=>{log=(log+b.toString()).slice(-24000);});
  const until=Date.now()+60000;
  while(Date.now()<until){
    if(error)throw error;if(p.exitCode!==null||p.signalCode!==null)throw Error('RUNTIME_EXIT');
    try{const l=await remote('oracle').lease('status');if(l.ok&&(enabled?l.scope==='replica-only':l.enabled===false))return;}catch{}
    await sleep(500);
  }throw Error('RUNTIME_NOT_READY');
}
try{
  await cp(join(root,'src'),join(work,'src'),{recursive:true});
  await cp(join(root,'package.json'),join(work,'package.json'));
  const rewrite="const u=new URL(request.url);return new Request('https://disconnection-sentinel-replica.test.workers.dev'+u.pathname+u.search,request);";
  await writeFile(join(work,'src','locked-entry.mjs'),"import worker,{ProductionReplica} from './index.mjs';export {ProductionReplica};function rewrite(request){"+rewrite+"}export default {fetch(request,env){return worker.fetch(rewrite(request),env);}};");
  await writeFile(join(work,'src','local-entry.mjs'),"import {DurableObject} from 'cloudflare:workers';import {init,execute} from './store.mjs';import {makeRoute} from './http.mjs';export class ProductionReplica extends DurableObject{constructor(ctx,env){super(ctx,env);ctx.blockConcurrencyWhile(async()=>init(ctx.storage.sql));}command(n,a,x){return execute(this.ctx.storage,n,a,x,Date.now()+Number(this.env.TEST_OFFSET),{enabled:true,keyId:this.env.REPLICA_KEY_ID});}internal(n,a,x){return execute(this.ctx.storage,n,a,x,Date.now()+Number(this.env.TEST_OFFSET),{enabled:true,internal:true,keyId:this.env.REPLICA_KEY_ID});}}const route=makeRoute({enabled:true,maintenance:true});function rewrite(request){"+rewrite+"}export default {fetch(request,env){return route(rewrite(request),env);}};");
  await writeFile(join(work,'.dev.vars'),['ORACLE_TOKEN='+keys.oracle,'TERMUX_TOKEN='+keys.termux,'REPLICA_KEY_ID='+keyId(f.aes),'REPLICA_VERIFY_KEY='+publicKeyHex(f.aes)].join('\n')+'\n',{mode:0o600});
  const a=remote('oracle'),b=remote('termux'),owner=instance();await start(false);await assert.rejects(a.lease('acquire',{instance:owner}),/PRODUCTION_LOCKED/);await stop();await start(true);
  const g=await a.lease('acquire',{instance:owner});assert.equal(g.epoch,1);
  const f1=f.building({owner,epoch:1,base:true,capture:Date.now()});await assert.rejects(a.upload({...f1.x,proof:'0'.repeat(128)},f1.b),/CHECKPOINT_AUTH/);await a.upload(f1.x,f1.b);
  await stop();await start(true);await a.lease('renew',{instance:owner,epoch:1});assert.equal((await a.upload(f1.x,f1.b)).duplicate,true);
  const d=f.building({owner,epoch:1,capture:Date.now()});await a.upload(d.x,d.b);
  assert.equal((await restoreVerified({remote:b,key:f.aes,expectedHead:d.x.id})).dbHash,digest(d.raw));
  await a.lease('release',{instance:owner,epoch:1});const other=instance();assert.equal((await b.lease('acquire',{instance:other})).epoch,2);
  await assert.rejects(a.lease('renew',{instance:owner,epoch:1}),/LEASE_NOT_OWNED/);
  const next=f.building({owner:other,epoch:2,base:true,capture:Date.now()});await b.upload(next.x,next.b);assert.equal((await restoreVerified({remote:a,key:f.aes,expectedHead:next.x.id})).dbHash,digest(next.raw));
  const third=f.building({owner:other,epoch:2,base:true,capture:Date.now()});await b.upload(third.x,third.b);
  const budget=await b.budget();assert.equal(budget.storage.objects,4);assert.equal(budget.quota.a,5);await b.lease('release',{instance:other,epoch:2});
  // Advance only the disposable local coordinator clock; production has no
  // TEST_OFFSET variable or code path. This makes retirement grace testable.
  await stop();await start(true,86400001);
  const gcOwner=instance(),gg=await a.lease('acquire',{instance:gcOwner});
  const opened=await a.gc('open',{job:instance(),instance:gcOwner,epoch:gg.epoch,head:third.x.id,previous:next.x.id});
  const j=opened.maintenance,params={job:j.job,instance:gcOwner,epoch:gg.epoch};
  for(const [node,remote] of [['oracle',a],['termux',b]])await remote.gc('attest',await attestMaintenance({remote,key:f.aes,node,job:j,assertQuiescent:async()=>true}));
  await a.gc('arm',params);const first=await a.gc('step',params);assert(first.releasedBytes>0);
  await stop();await start(true,86400001);await a.lease('renew',{instance:gcOwner,epoch:gg.epoch});
  const second=await a.gc('step',params);assert(second.releasedBytes>0);assert.equal((await a.gc('step',params)).complete,true);await a.gc('close',params);
  const final=await a.budget();assert.equal(final.storage.objects,2);assert.equal((await a.gc('status')).tombstones,2);
  assert.equal((await restoreVerified({remote:b,key:f.aes,expectedHead:third.x.id})).dbHash,digest(third.raw));
  assert.equal((await restoreVerified({remote:b,key:f.aes,expectedHead:next.x.id,target:'previous'})).dbHash,digest(next.raw));
  await a.lease('release',{instance:gcOwner,epoch:gg.epoch});
  console.log('SENTINEL 4J · WORKER + DO + R2 LOCAL OK · firma, reinicio, retención, borrado, capacidad y restauraciones');
}catch(e){console.error('SENTINEL 4J RUNTIME ERROR: '+scrub(String(e.stack??e)));console.error(scrub(log));process.exitCode=1;}
finally{try{await stop();}finally{f.close();await rm(work,{recursive:true,force:true});}}
