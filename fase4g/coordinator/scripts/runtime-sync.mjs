// A real local workerd/DO/R2 runtime test for Linux CI. Never deploys.
// No production files, real Cloudflare endpoints or credentials are used.
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {randomBytes,randomUUID} from 'node:crypto';
import {mkdtemp,cp,writeFile,rm,readFile,mkdir} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {dirname,join,resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import net from 'node:net';
import {setTimeout as sleep} from 'node:timers/promises';
import {createRemote,restoreRemote} from '../../client/src/r2-client.mjs';
import {sourceAt} from '../../src/source.mjs';
import {createRun} from '../../src/private-run.mjs';
import {capture} from '../../src/capture.mjs';
import {newConfig,openQueue} from '../../src/queue.mjs';
import {limitedTransport,publishOne} from '../../src/publish.mjs';
import {synthetic} from '../../tests/source-fixture.mjs';
const root=resolve(dirname(fileURLToPath(import.meta.url)),'..');
const work=await mkdtemp(join(tmpdir(),'sentinel-sync4g-runtime-'));
const origin='https://disconnection-sentinel-sync-pilot.test.workers.dev';
const keys={oracle:randomBytes(32).toString('hex'),termux:randomBytes(32).toString('hex')};
const server=net.createServer();
await new Promise((res,rej)=>{server.once('error',rej);server.listen(0,'127.0.0.1',res);});
const {port}=server.address();await new Promise((res,rej)=>server.close(e=>e?rej(e):res()));
const base='http://127.0.0.1:'+port;
let child=null,log='';
const scrub=s=>s.replaceAll(keys.oracle,'[redacted]').replaceAll(keys.termux,'[redacted]');
const transport=async(url,opts)=>{
  const u=new URL(url);if(u.origin!==origin||!u.pathname.startsWith('/v1/')||u.search)throw Error('LOCAL_ONLY');
  return fetch(base+u.pathname,{...opts,redirect:'error'});
};
const limited=limitedTransport(transport);
const remote=(node,t=limited.transport)=>createRemote({origin,node,token:keys[node],transport:t,pilot:true,requireFix:true});
const oracle=remote('oracle'),termux=remote('termux');
async function stop(){
  if(!child)return;const p=child;child=null;
  try{process.kill(-p.pid,'SIGTERM');}catch(e){if(e.code!=='ESRCH')throw e;}
  for(let i=0;i<100&&p.exitCode===null&&p.signalCode===null;i++)await sleep(50);
  try{process.kill(-p.pid,'SIGKILL');}catch(e){if(e.code!=='ESRCH')throw e;}
  for(let i=0;i<40&&p.exitCode===null&&p.signalCode===null;i++)await sleep(50);
  assert.ok(p.exitCode!==null||p.signalCode!==null,'runtime not stopped');
}
async function start(enabled){
  const cfg=JSON.parse(await readFile(join(root,'wrangler.jsonc'),'utf8'));
  cfg.name='sentinel-sync4g-local-only';cfg.main='src/runtime-entry.mjs';cfg.workers_dev=false;
  cfg.r2_buckets=[{binding:'REPLICA_R2',bucket_name:'sentinel-sync4g-local-only',remote:false}];
  cfg.vars.REPLICA_UPLOADS=enabled?'enabled':'disabled';
  await writeFile(join(work,'wrangler.jsonc'),JSON.stringify(cfg));
  const pkg=JSON.parse(await readFile(join(root,'node_modules/wrangler/package.json'),'utf8'));
  const bin=typeof pkg.bin==='string'?pkg.bin:pkg.bin.wrangler;
  const env={...process.env,CI:'true',WRANGLER_SEND_METRICS:'false'};
  for(const k of Object.keys(env))if(/^CLOUDFLARE_|^CF_API_/i.test(k))delete env[k];
  child=spawn(process.execPath,[join(root,'node_modules/wrangler',bin),'dev','--local','--ip','127.0.0.1','--port',String(port),'--persist-to',join(work,'state')],{cwd:work,env,detached:true,stdio:['ignore','pipe','pipe']});
  const p=child;let error;p.on('error',e=>{error=e;});
  for(const stream of [p.stdout,p.stderr])stream.on('data',b=>{log=(log+b.toString()).slice(-20000);});
  const until=Date.now()+60000,probe=remote('oracle',transport);
  while(Date.now()<until){
    if(error)throw error;
    if(p.exitCode!==null||p.signalCode!==null)throw Error('RUNTIME_EXIT');
    try{const x=await probe.lease('status');if(enabled&&x.ok)return;}
    catch(e){if(!enabled&&e.message==='PILOT_EDGE_DISABLED')return;}
    await sleep(500);
  }
  throw Error('RUNTIME_NOT_READY');
}
let s,run,q,key,expected;
try{
  await cp(join(root,'src'),join(work,'src'),{recursive:true});
  await cp(join(root,'package.json'),join(work,'package.json'));
  await writeFile(join(work,'src','runtime-entry.mjs'),`import pilot,{SyncSentinelLease} from './pilot-index.mjs';
export {SyncSentinelLease};
export default {fetch(request,env){const u=new URL(request.url);return pilot.fetch(new Request('https://disconnection-sentinel-sync-pilot.test.workers.dev'+u.pathname+u.search,request),env);}};`);
  await writeFile(join(work,'.dev.vars'),'ORACLE_TOKEN='+keys.oracle+'\nTERMUX_TOKEN='+keys.termux+'\n',{mode:0o600});
  await start(false);await assert.rejects(oracle.budget(),/PILOT_EDGE_DISABLED/);
  await stop();await start(true);
  s=synthetic({large:true});run=createRun(s.home);const dir=join(s.home,'queue');await mkdir(dir,{mode:0o700});
  const owner=randomUUID(),grant=await oracle.lease('acquire',{instance:owner});
  assert.equal(grant.epoch,1);
  const source=sourceAt(s.home),config=newConfig(source,{mode:'synthetic',owner});
  const open=create=>openQueue(dir,{mode:'synthetic',source,config,create});
  q=open(true);const sample=async()=>q.append((await capture(s.home,run.dir,source)).bytes);
  assert.equal((await sample()).kind,'base');assert.equal((await sample()).kind,'igual');s.change();assert.equal((await sample()).kind,'delta');
  expected=q.latest();
  await assert.rejects(publishOne(q,oracle,{now:1000,hook:p=>{if(p==='uploaded')throw Error('LOST_RECEIPT');}}),/LOST_RECEIPT/);
  q.close();q=open(false);assert.equal(q.status().pending,2);
  assert.equal((await publishOne(q,oracle,{now:6000})).status,'confirmed');
  assert.equal((await publishOne(q,oracle,{now:6000})).status,'confirmed');
  key=await readFile(join(dir,'key.bin'));const r=await restoreRemote(termux,key,(await oracle.status()).head.id);
  try{assert.deepEqual(r.db,expected);}finally{r.db.fill(0);}
  s.change();await sample();await oracle.lease('release',{instance:owner,epoch:1});
  const secondary=randomUUID();await termux.lease('acquire',{instance:secondary});
  await assert.rejects(publishOne(q,oracle,{now:12000}),/LEASE_NOT_OWNED/);
  assert.equal(q.status().pending,1);await termux.lease('release',{instance:secondary,epoch:2});
  const budget=await termux.budget();assert.equal(budget.objects,2);assert.equal(budget.attempts,2);
  console.log('SENTINEL 4G · WORKER + DO + R2 LOCAL OK · objetos 2 · llamadas '+limited.count());
}catch(e){console.error('SENTINEL 4G RUNTIME ERROR: '+scrub(String(e.stack??e)));console.error(scrub(log));process.exitCode=1;}
finally{try{q?.close();key?.fill(0);expected?.fill(0);run?.close();s?.close();}
  finally{try{await stop();}finally{await rm(work,{recursive:true,force:true});}}}
