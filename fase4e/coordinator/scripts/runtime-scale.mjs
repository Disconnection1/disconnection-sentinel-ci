// Real workerd + R2 + Durable Object, strictly local; run on Linux CI only.
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {randomBytes} from 'node:crypto';
import {mkdtemp,cp,writeFile,rm,readFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {dirname,join,resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import net from 'node:net';
import {setTimeout as sleep} from 'node:timers/promises';
import {createRemote} from '../../client/src/r2-client.mjs';
import {runResume} from '../../client/src/pilot-resume.mjs';
const root=resolve(dirname(fileURLToPath(import.meta.url)),'..');
const work=await mkdtemp(join(tmpdir(),'sentinel-scale-4e-runtime-'));
const origin='https://disconnection-sentinel-scale-pilot.test.workers.dev';
const keys={oracle:randomBytes(32).toString('hex'),termux:randomBytes(32).toString('hex')};
const server=net.createServer();
await new Promise((res,rej)=>{server.once('error',rej);server.listen(0,'127.0.0.1',res);});
const {port}=server.address();await new Promise((res,rej)=>server.close(e=>e?rej(e):res()));
const base='http://127.0.0.1:'+port;
let child=null,log='',record=null,failRelease=true;
const scrub=s=>s.replaceAll(keys.oracle,'[redacted]').replaceAll(keys.termux,'[redacted]');
const transport=async(url,opts)=>{
  if(!url.startsWith(origin+'/v1/'))throw Error('LOCAL_ONLY');
  if(failRelease&&url.endsWith('/release')&&opts.headers['x-sentinel-node']==='oracle'){
    // No release sent; simulate network outage exactly at transfer boundary.
    throw new TypeError('fetch failed');
  }
  return fetch(base+new URL(url).pathname,{...opts,redirect:'error'});
};
const remote=node=>createRemote({origin,node,token:keys[node],transport,pilot:true,requireFix:true});
const oracle=remote('oracle'),termux=remote('termux');
const run=startNew=>runResume({oracle,termux,origin,record,save:s=>{record=structuredClone(s);},startNew,report:console.log,wait:async()=>{}});
async function stop(){
  if(!child)return;
  const p=child;child=null;
  try{process.kill(-p.pid,'SIGTERM');}catch(e){if(e.code!=='ESRCH')throw e;}
  for(let i=0;i<120&&p.exitCode===null&&p.signalCode===null;i++)await sleep(50);
  try{process.kill(-p.pid,'SIGKILL');}catch(e){if(e.code!=='ESRCH')throw e;}
  for(let i=0;i<60&&p.exitCode===null&&p.signalCode===null;i++)await sleep(50);
  assert.ok(p.exitCode!==null||p.signalCode!==null,'runtime not stopped');
}
async function start(enabled){
  const cfg=JSON.parse(await readFile(join(root,'wrangler.jsonc'),'utf8'));
  cfg.name='sentinel-scale-4e-local-only';cfg.main='src/runtime-entry.mjs';cfg.workers_dev=false;
  cfg.r2_buckets=[{binding:'REPLICA_R2',bucket_name:'sentinel-scale-4e-local-only',remote:false}];
  cfg.vars.REPLICA_UPLOADS=enabled?'enabled':'disabled';
  await writeFile(join(work,'wrangler.jsonc'),JSON.stringify(cfg));
  const pkg=JSON.parse(await readFile(join(root,'node_modules/wrangler/package.json'),'utf8'));
  const bin=typeof pkg.bin==='string'?pkg.bin:pkg.bin.wrangler;
  const env={...process.env,CI:'true',WRANGLER_SEND_METRICS:'false'};
  for(const k of Object.keys(env))if(/^CLOUDFLARE_|^CF_API_/i.test(k))delete env[k];
  log='';child=spawn(process.execPath,[join(root,'node_modules/wrangler',bin),'dev','--local','--ip','127.0.0.1','--port',String(port),'--persist-to',join(work,'state')],{cwd:work,env,detached:true,stdio:['ignore','pipe','pipe']});
  const p=child;let error;
  p.on('error',e=>{error=e;});
  for(const stream of [p.stdout,p.stderr])stream.on('data',b=>{log=(log+b.toString()).slice(-20000);});
  const until=Date.now()+60000;
  while(Date.now()<until){
    if(error)throw error;
    if(p.exitCode!==null||p.signalCode!==null)throw Error('RUNTIME_EXIT');
    try{const s=await oracle.lease('status');if(enabled&&s.ok)return;}
    catch(e){if(!enabled&&e.message==='PILOT_EDGE_DISABLED')return;}
    await sleep(500);
  }
  throw Error('RUNTIME_NOT_READY');
}
try{
  await cp(join(root,'src'),join(work,'src'),{recursive:true});
  await cp(join(root,'package.json'),join(work,'package.json'));
  await writeFile(join(work,'src','runtime-entry.mjs'),`import pilot,{ScaleSentinelLease} from './pilot-index.mjs';
export {ScaleSentinelLease};
export default {fetch(request,env){const u=new URL(request.url);return pilot.fetch(new Request('https://disconnection-sentinel-scale-pilot.test.workers.dev'+u.pathname+u.search,request),env);}};`);
  await writeFile(join(work,'.dev.vars'),'ORACLE_TOKEN='+keys.oracle+'\nTERMUX_TOKEN='+keys.termux+'\n',{mode:0o600});
  await start(true);
  await assert.rejects(run(true),/PILOT_NETWORK/);
  assert.equal(record.verified,true);assert.equal(record.phase,'oracle');
  assert.equal((await oracle.budget()).objects,2);
  await stop();await start(false);
  await assert.rejects(oracle.budget(),/PILOT_EDGE_DISABLED/);
  await stop();await start(true);failRelease=false;
  const b=await run(false);
  assert.equal(b.objects,3);assert.equal(b.attempts,4);assert.equal(record.phase,'done');
  assert.equal((await oracle.lease('status')).owner,null);
  console.log('SENTINEL 4E · WORKER + DO + R2 LOCAL OK');
}catch(e){console.error('SENTINEL 4E RUNTIME ERROR: '+scrub(String(e.stack??e)));console.error(scrub(log));process.exitCode=1;}
finally{try{await stop();}finally{await rm(work,{recursive:true,force:true});}}
