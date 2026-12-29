import {join} from 'node:path';
import {mkdirSync,readFileSync} from 'node:fs';
import {performance} from 'node:perf_hooks';
import {fixture,NODE_A,NODE_B,INSTANCE,INSTANCE_B} from './tests/remote-fixture.mjs';
import {synthetic} from './tests/source-fixture.mjs';
import {createRemote,restoreRemote} from './client/src/r2-client.mjs';
import {sourceAt,check} from './src/source.mjs';
import {createRun} from './src/private-run.mjs';
import {capture} from './src/capture.mjs';
import {newConfig,openQueue} from './src/queue.mjs';
import {limitedTransport,publishOne} from './src/publish.mjs';
async function main(){
  const start=performance.now(),f=fixture({pilot:true}),s=synthetic({large:true}),run=createRun(s.home);
  const origin='https://disconnection-sentinel-sync-pilot.synthetic.workers.dev',t=limitedTransport(f.transport);
  const oracle=createRemote({origin,node:'oracle',token:NODE_A,transport:t.transport,pilot:true,requireFix:true});
  const termux=createRemote({origin,node:'termux',token:NODE_B,transport:t.transport,pilot:true,requireFix:true});
  const dir=join(s.home,'queue');mkdirSync(dir,{mode:0o700});let q,expected,key;
  try{
    const l=await oracle.lease('acquire',{instance:INSTANCE});
    check(l.granted&&l.epoch===1,'LEASE_INVALID');
    const source=sourceAt(s.home),config=newConfig(source,{mode:'synthetic',owner:INSTANCE,epoch:l.epoch});
    const open=create=>openQueue(dir,{create,config,source,mode:'synthetic'});
    q=open(true);
    const sample=async()=>q.append((await capture(s.home,run.dir,source)).bytes);
    const b=await sample();console.log('BASE · '+b.bytes+' B');
    const u=await sample();check(u.kind==='igual'&&q.status().count===1,'UNCHANGED_ERROR');
    s.change();const d=await sample();check(d.kind==='delta','DELTA_ERROR');console.log('DELTA · '+d.bytes+' B · sin cambios: no se encola');
    expected=q.latest();
    // Simulate loss of receipt AFTER a real in-process HTTP/DO/R2 commit.
    try{
      await publishOne(q,oracle,{now:1000,hook:phase=>{if(phase==='uploaded')throw Error('LOST_RECEIPT');}});
      throw Error('EXPECTED_FAILURE');
    }catch(e){check(e.message==='LOST_RECEIPT','EXPECTED_FAILURE');}
    q.close();q=open(false);check(q.status().pending===2,'QUEUE_RECOVERY');
    check((await publishOne(q,oracle,{now:1001})).status==='backoff','BACKOFF_ERROR');
    check((await publishOne(q,oracle,{now:6000})).status==='confirmed','RESUME_ERROR');
    check((await publishOne(q,oracle,{now:6000})).status==='confirmed','DELTA_ERROR');
    const before=t.count();check((await publishOne(q,oracle,{now:6000})).status==='idle'&&t.count()===before,'UNNECESSARY_HTTP');
    key=readFileSync(join(dir,'key.bin'));const h=(await oracle.status()).head;
    const restored=await restoreRemote(termux,key,h.id);
    try{check(restored.db.equals(expected),'RESTORE_MISMATCH');}finally{restored.db.fill(0);}
    check(f.objects.size===2&&q.status().pending===0,'QUEUE_ACK_ERROR');
    // Old owner cannot publish following handoff, even if it still has queued bytes.
    s.change();await sample();
    await oracle.lease('release',{instance:INSTANCE,epoch:1});
    check((await termux.lease('acquire',{instance:INSTANCE_B})).epoch===2,'LEASE_TRANSFER');
    try{await publishOne(q,oracle,{now:12000});throw Error('EXPECTED_FAILURE');}
    catch(e){check(e.message==='LEASE_NOT_OWNED','STALE_LEASE_NOT_BLOCKED');}
    check(q.status().pending===1&&f.objects.size===2,'STALE_QUEUE_LOST');
    await termux.lease('release',{instance:INSTANCE_B,epoch:2});
    console.log('CORTE DE RED SIMULADO · cola recuperada · recibo perdido reconciliado · 2 objetos únicos');
    console.log('Restauración remota simulada · SQLite y coincidencia byte a byte OK');
    console.log('Autoridad anterior BLOQUEADA · pendiente conservado · solicitudes simuladas '+t.count());
    console.log('Duración '+Math.round(performance.now()-start)+' ms · RSS pico '+(process.resourceUsage().maxRSS/1024).toFixed(1)+' MiB');
    console.log('Producción: NO ACCEDIDA · Internet: NO UTILIZADO · R2 real: NO UTILIZADO');
    console.log('SENTINEL 4G · SIMULACIÓN OK');
  }finally{expected?.fill(0);key?.fill(0);q?.close();run.close();s.close();f.close();}
}
try{await main();}catch(e){console.error('SENTINEL 4G ERROR: '+(/^[A-Z0-9_]{1,60}$/.test(e?.message??'')?e.message:'SIMULATION_FAILED'));process.exitCode=1;}
