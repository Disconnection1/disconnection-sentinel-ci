// Linux integration test for the real local Cloudflare Workers runtime.
// No Cloudflare account required. Never contacts a deployed Worker.
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {randomBytes, randomUUID, createHash} from 'node:crypto';
import {mkdtemp, cp, writeFile, rm, readFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {dirname, join, resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import net from 'node:net';
import {setTimeout as sleep} from 'node:timers/promises';
import {LEASE_MS} from '../src/lease.mjs';

const root=resolve(dirname(fileURLToPath(import.meta.url)),'..');
const work=await mkdtemp(join(tmpdir(),'dc-sentinel-runtime-'));
const state=join(work,'state');
const keys={oracle:randomBytes(32).toString('hex'),termux:randomBytes(32).toString('hex')};
let child=null,log='',passed=0;
const scrub=s=>s.replaceAll(keys.oracle,'[redacted]').replaceAll(keys.termux,'[redacted]');
const ok=s=>{passed++;console.log('OK '+passed+' '+s);};
async function freePort(){
  const server=net.createServer();
  await new Promise((res,rej)=>{server.once('error',rej);server.listen(0,'127.0.0.1',res);});
  const {port}=server.address();await new Promise((res,rej)=>server.close(err=>err?rej(err):res()));
  return port;
}
const port=await freePort(), base='http://127.0.0.1:'+port;
async function request(node,action,input={},token=keys[node]){
  const res=await fetch(base+'/v1/'+action,{method:'POST',redirect:'error',signal:AbortSignal.timeout(5000),
    headers:{'content-type':'application/json','x-sentinel-node':node,authorization:'Bearer '+token},body:JSON.stringify(input)});
  const body=await res.json();
  assert.equal(res.headers.get('cache-control'),'no-store');
  return {status:res.status,body};
}
function want(r,status,error){
  assert.equal(r.status,status,JSON.stringify(r.body));
  if(error)assert.equal(r.body.error,error);
  return r.body;
}
async function stop(){
  if(!child)return;
  const p=child;child=null;
  // Detached group is ours only. Shut down Wrangler and its child runtime.
  if(p.pid){try{process.kill(-p.pid,'SIGTERM');}catch(e){if(e.code!=='ESRCH')throw e;}}
  const deadline=Date.now()+6000;
  while(p.exitCode===null&&p.signalCode===null&&Date.now()<deadline)await sleep(50);
  if(p.pid){try{process.kill(-p.pid,'SIGKILL');}catch(e){if(e.code!=='ESRCH')throw e;}}
  // Do not reuse port/storage until the process exits.
  const hardDeadline=Date.now()+3000;
  while(p.exitCode===null&&p.signalCode===null&&Date.now()<hardDeadline)await sleep(50);
  assert.ok(p.exitCode!==null||p.signalCode!==null,'Wrangler did not stop');
}
async function start(){
  log='';
  const pkg=JSON.parse(await readFile(join(root,'node_modules/wrangler/package.json'),'utf8'));
  const bin=typeof pkg.bin==='string'?pkg.bin:pkg.bin.wrangler;
  assert.ok(bin,'Wrangler CLI not installed');
  const environment={...process.env,CI:'true',WRANGLER_SEND_METRICS:'false'};
  // Defense in depth: no inherited Cloudflare account credentials.
  for(const k of Object.keys(environment))if(/^CLOUDFLARE_|^CF_API_/i.test(k))delete environment[k];
  child=spawn(process.execPath,[join(root,'node_modules/wrangler',bin),'dev','--local','--ip','127.0.0.1','--port',String(port),'--persist-to',state],{cwd:work,env:environment,detached:true,stdio:['ignore','pipe','pipe']});
  const p=child;let spawnError;
  p.on('error',e=>{spawnError=e;});
  for(const stream of [p.stdout,p.stderr])stream?.on('data',b=>{log=(log+b.toString()).slice(-20000);});
  const deadline=Date.now()+60000;
  let last='no response';
  while(Date.now()<deadline){
    if(spawnError)throw spawnError;
    if(p.exitCode!==null||p.signalCode!==null)throw Error('Wrangler quit before readiness');
    try{
      const r=await request('oracle','status');
      if(r.status===200&&r.body.ok)return r.body;
      last=JSON.stringify(r.body).slice(0,300);
    }catch(e){last=e.message;}
    await sleep(500);
  }
  throw Error('Local runtime unavailable: '+last);
}

try{
  await cp(join(root,'tests','fixtures','legacy-src'),join(work,'src'),{recursive:true});
  for(const file of ['wrangler.jsonc','package.json'])await cp(join(root,file),join(work,file));
  await writeFile(join(work,'.dev.vars'),'ORACLE_TOKEN='+keys.oracle+'\nTERMUX_TOKEN='+keys.termux+'\n',{mode:0o600});
  const oracle=randomUUID(),backup1=randomUUID(),backup2=randomUUID();
  const initial=await start();
  assert.equal(initial.owner,null);assert.equal(initial.epoch,0);ok('Worker + Durable Object inicializado');
  want(await request('termux','acquire',{instance:backup1},keys.oracle),401,'UNAUTHORIZED');
  want(await request('termux','acquire',{instance:backup1}),409,'PRIMARY_NOT_INITIALIZED');ok('credenciales separadas y arranque inicial seguro');
  const lease=want(await request('oracle','acquire',{instance:oracle}),200);
  assert.equal(lease.granted,true);assert.equal(lease.owner,'oracle');assert.equal(lease.epoch,1);
  assert.equal(lease.expiresAt-lease.serverNow,LEASE_MS);ok('Oracle obtiene permiso único');
  const denied=await Promise.all(Array.from({length:12},(_,i)=>request(i%2?'termux':'oracle','acquire',{instance:randomUUID()})));
  for(const r of denied)want(r,409,'LEASE_HELD');ok('12 solicitudes concurrentes rechazan desplazamiento del titular');
  const renewed=want(await request('oracle','renew',{instance:oracle,epoch:1}),200);
  assert.ok(renewed.expiresAt>=lease.expiresAt);
  want(await request('termux','renew',{instance:oracle,epoch:1}),409,'LEASE_NOT_OWNED');ok('renovación exclusiva');
  await stop();
  await rm(join(work,'src'),{recursive:true,force:true});
  await cp(join(root,'src'),join(work,'src'),{recursive:true});
  const after=await start();
  assert.equal(after.owner,'oracle');assert.equal(after.epoch,1);assert.equal(after.expiresAt,renewed.expiresAt);
  ok('actualización de versión original a 4D.2 conserva la concesión SQLite');
  const off=want(await request('termux','replica-status'),200);
  assert.equal(off.commitsEnabled,false);assert.equal(off.head,null);
  want(await request('oracle','replica-commit',{}),503,'REPLICA_DISABLED');
  ok('publicaciones reales desactivadas por defecto');
  const active=want(await request('oracle','renew',{instance:oracle,epoch:1}),200);
  console.log('Esperando vencimiento real del permiso (120 s), sin generar carga artificial.');
  const elapsed=performance.now();let current;
  do{
    await sleep(2000);
    current=want(await request('termux','status'),200);
    if(current.owner===null)break;
    assert.equal(current.owner,'oracle');assert.ok(performance.now()-elapsed<LEASE_MS+15000,'Lease did not expire');
  }while(true);
  assert.equal(current.epoch,1);assert.equal(current.expiresAt,null);
  assert.ok(current.serverNow>=active.expiresAt);
  want(await request('oracle','renew',{instance:oracle,epoch:1}),409,'LEASE_NOT_OWNED');ok('vencimiento real y renovación tardía rechazada');
  const contenders=await Promise.all([backup1,backup2].map(instance=>request('termux','acquire',{instance})));
  const winners=contenders.filter(r=>r.status===200&&r.body.granted);
  assert.equal(winners.length,1);const b=winners[0].body;
  assert.equal(b.epoch,2);assert.equal(b.owner,'termux');
  want(contenders.find(r=>r!==winners[0]),409,'LEASE_HELD');ok('un único respaldo gana adquisiciones concurrentes');
  want(await request('oracle','release',{instance:oracle,epoch:1}),409,'LEASE_NOT_OWNED');
  want(await request('oracle','acquire',{instance:randomUUID()}),409,'LEASE_HELD');
  ok('Oracle recuperado no toma control de Termux activo');
  want(await request('termux','release',{instance:b.instance,epoch:b.epoch}),200);
  const newOracle=want(await request('oracle','acquire',{instance:randomUUID()}),200);
  assert.equal(newOracle.epoch,3);
  want(await request('oracle','release',{instance:newOracle.instance,epoch:3}),200);
  assert.equal(want(await request('termux','status'),200).owner,null);
  ok('transferencia explícita y época incrementada');
  // Enable only the local R2 adapter. Public metadata-only commits stay blocked.
  await stop();
  const cfg=JSON.parse(await readFile(join(work,'wrangler.jsonc'),'utf8'));
  cfg.r2_buckets=[{binding:'REPLICA_R2',bucket_name:'sentinel-4d2-local-only',remote:false}];
  cfg.vars={REPLICA_UPLOADS:'enabled'};
  await writeFile(join(work,'wrangler.jsonc'),JSON.stringify(cfg));
  await start();
  const auth=(node)=>({authorization:'Bearer '+keys[node],'x-sentinel-node':node});
  const sha=b=>createHash('sha256').update(b).digest('hex');
  const upload=async(node,x,b)=>{
    const r=await fetch(base+'/v1/replica-upload',{method:'PUT',redirect:'error',signal:AbortSignal.timeout(30000),
      headers:{...auth(node),'content-type':'application/octet-stream','content-length':String(b.length),'x-sentinel-frame':JSON.stringify(x)},body:b});
    return {status:r.status,body:await r.json()};
  };
  const fetchObject=async(node,id)=>fetch(base+'/v1/replica-object/'+id,{headers:auth(node),redirect:'error',signal:AbortSignal.timeout(30000)});
  const testInstance=randomUUID(),grant=want(await request('oracle','acquire',{instance:testInstance}),200);
  const frame=randomBytes(8*1024*1024),id=sha(frame),b1={instance:testInstance,epoch:grant.epoch,generation:1,stream:randomBytes(16).toString('hex'),seq:0,id,parent:null,expectedHead:null,bytes:frame.length};
  want(await request('oracle','replica-commit',b1),503,'REPLICA_DISABLED');
  want(await upload('termux',b1,frame),409,'LEASE_NOT_OWNED');
  const bad=Buffer.from(frame);bad[0]^=1;
  assert.equal((await upload('oracle',b1,bad)).status,503);
  assert.equal(want(await request('oracle','replica-status'),200).head,null);
  ok('R2 local rechaza checksum incorrecto y no permite bypass');
  const t=performance.now();
  const committed=want(await upload('oracle',b1,frame),200);
  assert.equal(committed.storageVerified,true);assert.equal(committed.duplicate,false);
  console.log('R2 local 8 MiB: '+Math.round(performance.now()-t)+' ms (no es medición de la nube)');
  console.log('R2 TRACE: iniciando reintento 8 MiB');
  assert.equal(want(await upload('oracle',b1,frame),200).duplicate,true);
  ok('R2 local: reintento 8 MiB con recibo completo, sin sobrescritura');
  console.log('R2 TRACE: iniciando lectura 8 MiB');
  const res=await fetchObject('termux',id);
  console.log('R2 TRACE: lectura HTTP '+res.status);
  assert.equal(res.status,200);
  const readBack=Buffer.from(await res.arrayBuffer());
  assert.equal(readBack.length,frame.length);assert.equal(sha(readBack),id);
  ok('R2 local: lectura completa de 8 MiB y SHA-256 exacto');
  const frames=[randomBytes(2048),randomBytes(2048)];
  const candidates=frames.map(b=>({...b1,seq:1,id:sha(b),parent:id,expectedHead:id,bytes:b.length}));
  const results=await Promise.all(candidates.map((x,i)=>upload('oracle',x,frames[i])));
  assert.equal(results.filter(r=>r.status===200).length,1);
  want(results.find(r=>r.status!==200),409,'HEAD_CHANGED');
  const winner=results.find(r=>r.status===200).body.head;
  const manifest=want(await request('termux','replica-manifest',{headId:winner.id}),200);
  assert.deepEqual(manifest.frames.map(x=>x.id),[id,winner.id]);
  ok('CAS y R2 local: dos candidatos, una cabeza confirmada');
  await stop();await start();
  assert.equal(want(await request('termux','replica-status'),200).head.id,winner.id);
  const afterRestart=await fetchObject('termux',id);
  assert.equal(afterRestart.status,200);assert.equal(sha(Buffer.from(await afterRestart.arrayBuffer())),id);
  ok('SQLite de lease y R2 local persisten tras reiniciar workerd');
  want(await request('oracle','release',{instance:testInstance,epoch:grant.epoch}),200);
  const nextInstance=randomUUID(),g2=want(await request('termux','acquire',{instance:nextInstance}),200);
  want(await upload('oracle',b1,frame),409,'LEASE_NOT_OWNED');
  const replacement=randomBytes(4096),b2={...b1,instance:nextInstance,epoch:g2.epoch,generation:2,stream:randomBytes(16).toString('hex'),id:sha(replacement),expectedHead:winner.id,bytes:replacement.length};
  assert.equal(want(await upload('termux',b2,replacement),200).storageVerified,true);
  assert.equal(want(await request('oracle','replica-status'),200).previousHead.id,winner.id);
  want(await request('termux','release',{instance:nextInstance,epoch:g2.epoch}),200);
  ok('nueva autoridad publica nueva base; antigua autoridad bloqueada');
  console.log('SENTINEL RUNTIME '+passed+'/'+passed+' OK');
}catch(e){
  console.error('SENTINEL RUNTIME ERROR: '+scrub(String(e.stack??e)));
  console.error(scrub(log));process.exitCode=1;
}finally{
  try{await stop();}catch(e){console.error('ERROR cierre del runtime: '+scrub(String(e.message)));process.exitCode=1;}
  await rm(work,{recursive:true,force:true});
}
