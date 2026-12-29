import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync,lstatSync,readFileSync,writeFileSync,symlinkSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fixture,NODE_A,NODE_B} from './fixture.mjs';
import {createRemote} from '../client/src/r2-client.mjs';
import {runResume,retryPilot} from '../client/src/pilot-resume.mjs';
import {checkpoint} from '../client/src/pilot-checkpoint.mjs';
import {runPilot} from '../client/src/pilot-scenario.mjs';
const origin='https://disconnection-sentinel-scale-pilot.test.workers.dev';
const noWait=async()=>{};
function setup(){
  const f=fixture({pilot:true});
  let intercept=async(url,opts)=>f.transport(url,opts),record=null,requests=0;
  const remotes=Object.fromEntries(['oracle','termux'].map(node=>[node,createRemote({origin,node,token:node==='oracle'?NODE_A:NODE_B,pilot:true,requireFix:true,transport:(url,opts)=>{requests++;return intercept(url,opts);}})]));
  const go=async(startNew=false,smallForTest=true)=>runResume({...remotes,origin,record:record&&structuredClone(record),save:s=>{record=structuredClone(s);},startNew,smallForTest,wait:noWait});
  return {f,...remotes,go,record:()=>record,requests:()=>requests,intercept:fn=>{intercept=fn;},close:()=>f.close()};
}
const scoped=fn=>async()=>{const c=setup();try{await fn(c);}finally{c.close();}};
test('fix identifies EDGE vs DO disabled and missing binding without consuming quota',scoped(async({f,oracle})=>{
  f.env.REPLICA_UPLOADS='disabled';
  await assert.rejects(oracle.lease('status'),/PILOT_EDGE_DISABLED/);
  f.env.REPLICA_UPLOADS='enabled';f.doEnv.REPLICA_UPLOADS='disabled';
  await assert.rejects(oracle.lease('status'),/PILOT_DO_DISABLED/);
  f.doEnv.REPLICA_UPLOADS='enabled';f.doEnv.PILOT_PROTOCOL='wrong';
  await assert.rejects(oracle.budget(),/PILOT_DO_PROTOCOL/);
  assert.equal(f.db.prepare('SELECT count(*) AS n FROM pilot_rpc').get().n,0);
  f.doEnv.PILOT_PROTOCOL=f.env.PILOT_PROTOCOL;f.env.REPLICA_R2=null;
  await assert.rejects(oracle.budget(),/PILOT_EDGE_R2_MISSING/);
}));
test('bounded retry for transport only; disable, auth, quota and integrity stop immediately',async()=>{
  for(const code of ['PILOT_EDGE_DISABLED','PILOT_DO_DISABLED','PILOT_DISABLED','UNAUTHORIZED','STORAGE_BUDGET','OBJECT_INTEGRITY']){
    let n=0;await assert.rejects(retryPilot(()=>{n++;throw Error(code);},noWait),new RegExp(code));assert.equal(n,1);
  }
  let n=0;assert.equal(await retryPilot(()=>{if(++n===1)throw Error('PILOT_NETWORK');return 7;},noWait),7);assert.equal(n,2);
  n=0;await assert.rejects(retryPilot(()=>{n++;throw Error('COORDINATOR_UNAVAILABLE');},noWait),/COORDINATOR_UNAVAILABLE/);assert.equal(n,2);
});
test('fresh campaign finishes in original capped budget; refuses local second run',scoped(async(c)=>{
  const b=await c.go(true);
  assert.equal(b.objects,3);assert.equal(b.attempts,4);assert.equal(c.record().phase,'done');
  assert.equal((await c.oracle.lease('status')).owner,null);
  assert.ok(c.requests()<=80);
  await assert.rejects(c.go(),/PILOT_ALREADY_DONE/);
}));
test('scale refuses used pilot even after previous authority expires; no reset',scoped(async(c)=>{
  // Reproduce historical failure after initial base/delta; old run loses its key.
  await assert.rejects(runPilot({oracle:c.oracle,termux:c.termux,report:s=>{if(s.startsWith('R2: reintento'))c.f.env.REPLICA_UPLOADS='disabled';}}),/PILOT_EDGE_DISABLED/);
  const oldKeys=[...c.f.objects.keys()];assert.equal(oldKeys.length,2);
  c.f.env.REPLICA_UPLOADS='enabled';c.f.tick(121000);
  const before=await c.oracle.budget();assert.equal(before.objects,2);assert.equal(before.attempts,3);
  await assert.rejects(c.go(true),/SCALE_PILOT_ALREADY_USED/);
  assert.equal(c.f.objects.size,2);
  assert.ok(oldKeys.every(k=>c.f.objects.has(k)));
}));
test('disabled at authority transfer, resume saved checkpoint without reuploading verified Oracle',scoped(async(c)=>{
  let stopped=false;
  c.intercept(async(url,opts)=>{
    if(!stopped&&url.endsWith('/release')&&opts.headers['x-sentinel-node']==='oracle'){
      stopped=true;c.f.doEnv.REPLICA_UPLOADS='disabled';
    }
    return c.f.transport(url,opts);
  });
  await assert.rejects(c.go(true),/PILOT_DO_DISABLED/);
  assert.equal(c.record().phase,'oracle');assert.equal(c.record().verified,true);
  assert.equal(c.f.objects.size,2);
  c.f.doEnv.REPLICA_UPLOADS='enabled';c.f.tick(121000);
  const b=await c.go();assert.equal(b.objects,3);assert.equal(b.attempts,4);
}));
test('disabled during first upload after R2 PUT, resume same frame and no overwrite',scoped(async(c)=>{
  c.f.hook(()=>{c.f.doEnv.REPLICA_UPLOADS='disabled';c.f.hook(null);});
  await assert.rejects(c.go(true),/PILOT_DO_DISABLED/);
  const old=[...c.f.objects.keys()][0];assert.equal(c.f.objects.size,1);
  assert.ok(c.record().plan);
  c.f.doEnv.REPLICA_UPLOADS='enabled';
  const b=await c.go();assert.equal(b.objects,3);assert.equal(c.f.calls.put,3);assert.ok(c.f.objects.has(old));assert.equal(b.attempts,5);
}));
test('expired incomplete Oracle lease rebases on known confirmed partial head; no reset or delete',scoped(async(c)=>{
  let n=0;
  c.intercept(async(url,opts)=>{
    if(url.endsWith('/replica-upload')&&++n===3){c.f.env.REPLICA_UPLOADS='disabled';}
    return c.f.transport(url,opts);
  });
  await assert.rejects(c.go(true),/PILOT_EDGE_DISABLED/);
  assert.equal(c.f.objects.size,1);
  c.f.env.REPLICA_UPLOADS='enabled';c.f.tick(121000);
  const b=await c.go();assert.equal(b.objects,4);assert.equal(c.record().rebases,1);assert.equal(c.f.objects.size,4);
}));
test('lost release response reconciles via status instead of granting a second lease',scoped(async(c)=>{
  let dropped=false;
  c.intercept(async(url,opts)=>{
    const result=await c.f.transport(url,opts);
    if(!dropped&&url.endsWith('/release')&&result.ok){dropped=true;throw new TypeError('fetch failed');}
    return result;
  });
  const b=await c.go(true);assert.equal(b.objects,3);assert.equal((await c.oracle.lease('status')).epoch,2);
}));
test('checkpoint refuses foreign authority and does not reset or overwrite used objects',scoped(async(c)=>{
  let stopped=false;
  c.intercept(async(url,opts)=>{
    if(!stopped&&url.endsWith('/replica-upload')){stopped=true;c.f.env.REPLICA_UPLOADS='disabled';}
    return c.f.transport(url,opts);
  });
  await assert.rejects(c.go(true),/PILOT_EDGE_DISABLED/);
  c.f.env.REPLICA_UPLOADS='enabled';c.f.tick(121000);
  await c.termux.lease('acquire',{instance:'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'});
  await assert.rejects(c.go(),/PILOT_FOREIGN_EPOCH|PILOT_FOREIGN_OWNER/);
  assert.equal(c.f.objects.size,0);
}));
test('private durable checkpoint is atomic, exclusive and rejects symlinks and cross-origin',()=>{
  const dir=mkdtempSync(join(tmpdir(),'pilotfix-')),file=join(dir,'run-4e.json');
  try{
    let c=checkpoint(file,origin);
    assert.equal(c.load(),null);
    assert.throws(()=>checkpoint(file,origin),/PILOT_CHECKPOINT_LOCKED/);
    c.save({schema:1,origin,phase:'oracle'});assert.equal(lstatSync(file).mode&0o777,0o600);
    c.close();c=checkpoint(file,origin);assert.equal(c.load().phase,'oracle');
    c.save({schema:1,origin,phase:'termux'});c.close();
    assert.equal(JSON.parse(readFileSync(file,'utf8')).phase,'termux');
    const other=checkpoint(file,'https://disconnection-sentinel-scale-pilot.other.workers.dev');
    assert.throws(()=>other.load(),/PILOT_CHECKPOINT_INVALID/);other.close();
    const link=join(dir,'link.json');symlinkSync(file,link);
    const x=checkpoint(link,origin);assert.throws(()=>x.load(),/PILOT_CHECKPOINT_PERMISSIONS/);assert.throws(()=>x.save({schema:1,origin}),/PILOT_CHECKPOINT_PERMISSIONS/);x.close();
  }finally{rmSync(dir,{recursive:true,force:true});}
});
test('stale outer Worker or Durable Object version stops before any new lease',scoped(async(c)=>{
  c.intercept(async(url,opts)=>{
    const response=await c.f.transport(url,opts);
    const headers=new Headers(response.headers);headers.delete('x-sentinel-pilot-revision');
    return new Response(response.body,{status:response.status,headers});
  });
  await assert.rejects(c.go(true),/PILOT_EDGE_VERSION_MISMATCH/);
  assert.equal(c.f.objects.size,0);
  c.intercept(async(url,opts)=>{
    const response=await c.f.transport(url,opts);
    if(!url.endsWith('/replica-budget'))return response;
    const b=await response.json();delete b.fixRevision;
    return new Response(JSON.stringify(b),{status:response.status,headers:response.headers});
  });
  await assert.rejects(c.go(true),/PILOT_DO_VERSION_MISMATCH/);
  assert.equal(c.f.db.prepare('SELECT count(*) AS n FROM lease').get().n,0);
}));
test('Termux final committed but disabled before readback; resume after lease expires without rebase',scoped(async(c)=>{
  let stop=false;
  c.intercept(async(url,opts)=>{
    const r=await c.f.transport(url,opts);
    if(!stop&&url.endsWith('/replica-upload')&&opts.headers['x-sentinel-node']==='termux'&&r.ok){
      stop=true;c.f.doEnv.REPLICA_UPLOADS='disabled';
    }
    return r;
  });
  await assert.rejects(c.go(true),/PILOT_DO_DISABLED/);
  assert.equal(c.record().phase,'termux');assert.equal(c.f.objects.size,3);
  c.f.doEnv.REPLICA_UPLOADS='enabled';c.f.tick(121000);
  const b=await c.go();assert.equal(b.objects,3);assert.equal(b.attempts,4);
  assert.equal(c.record().rebases,0);
}));
test('checkpoint storage survives process-local state loss and resumes from file',scoped(async(c)=>{
  const dir=mkdtempSync(join(tmpdir(),'pilotfix-data-')),file=join(dir,'run-4e.json');
  let j=checkpoint(file,origin);let stopped=false;
  try{
    c.intercept(async(url,opts)=>{
      if(!stopped&&url.endsWith('/release')){stopped=true;c.f.env.REPLICA_UPLOADS='disabled';}
      return c.f.transport(url,opts);
    });
    await assert.rejects(runResume({oracle:c.oracle,termux:c.termux,origin,record:null,save:j.save,startNew:true,smallForTest:true,wait:noWait}),/PILOT_EDGE_DISABLED/);
    j.close();
    c.f.env.REPLICA_UPLOADS='enabled';c.f.tick(121000);
    j=checkpoint(file,origin);
    assert.equal(j.load().verified,true);
    const b=await runResume({oracle:c.oracle,termux:c.termux,origin,record:j.load(),save:j.save,smallForTest:true,wait:noWait});
    assert.equal(b.objects,3);assert.equal(j.load().phase,'done');
  }finally{j.close();rmSync(dir,{recursive:true,force:true});}
}));
test('8 MiB incompressible synthetic SQLite complete scale campaign on bounded R2, metrics and fencing',scoped(async(c)=>{
  const dir=mkdtempSync(join(tmpdir(),'sentinel-scale-real-')),file=join(dir,'run-4e.json'),j=checkpoint(file,origin);
  try {
    const started=performance.now(),cpu=process.cpuUsage();
    const b=await runResume({oracle:c.oracle,termux:c.termux,origin,record:null,save:j.save,startNew:true,wait:noWait});
    const used=process.cpuUsage(cpu);
    console.log('4E SIMULACION GRANDE: '+Math.round(performance.now()-started)+' ms · CPU '+Math.round((used.user+used.system)/1000)+' ms · RSS pico '+(process.resourceUsage().maxRSS/1024).toFixed(1)+' MiB · disco cifrado '+j.inventory().bytes+' B');
    assert.equal(b.objects,3);assert.equal(b.attempts,4);
    assert.ok(b.bytes>16*1024*1024&&b.bytes<20*1024*1024);
    assert.ok(c.requests()<=80);
    assert.equal(JSON.parse(readFileSync(file,'utf8')).phase,'done');
    assert.ok(lstatSync(file).size<4096);
    assert.ok(j.inventory().bytes<40*1024*1024);
    assert.equal((await c.oracle.lease('status')).owner,null);
  }finally{j.close();rmSync(dir,{recursive:true,force:true});}
}));
test('large encrypted checkpoint bodies only written once, small JSON, integrity failure detected',()=>{
  const dir=mkdtempSync(join(tmpdir(),'sentinel-scale-')),file=join(dir,'run-4e.json');
  try{
    const j=checkpoint(file,origin),body=Buffer.alloc(8*1024*1024,3).toString('base64');
    const rec={schema:1,origin,phase:'oracle',source:{frames:[body,body]},plan:{frames:[{body}]}};
    j.save(rec);
    assert.equal(j.inventory().objects,1);assert.equal(j.inventory().bytes,8*1024*1024);
    assert.ok(lstatSync(file).size<4096);
    j.save({...rec,phase:'termux'});assert.equal(j.inventory().objects,1);
    assert.equal(j.load().source.frames[0],body);
    const raw=JSON.parse(readFileSync(file,'utf8'));
    assert.equal(raw.source.frames[0].id,raw.plan.frames[0].body.id);
    writeFileSync(join(dir,'frames-4e',raw.source.frames[0].id+'.dci'),Buffer.alloc(8*1024*1024,4));
    assert.throws(()=>j.load(),/SCALE_LOCAL_FRAME_HASH/);j.close();
  }finally{rmSync(dir,{recursive:true,force:true});}
});
