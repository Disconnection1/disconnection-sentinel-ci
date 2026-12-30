// End-to-end local simulation. All keys, source DB and remote objects synthetic.
// No environment credentials, fetch, PM2 or production project.
import assert from 'node:assert/strict';
import {lab} from './tests/queue-fixture.mjs';
import {publishOne,maintenanceEvidence} from './src/publish.mjs';
import {restoreVerified} from './client/checkpoint.mjs';
import {instance} from './tests/fixture.mjs';
import {performance} from 'node:perf_hooks';
const start=performance.now();
let l,stage;
try{
  l=await lab({large:true});
  const a=await l.append();l.s.change();l.f.tick(1000);const d=await l.append(),same=await l.append();
  assert.equal(same.kind,'igual');console.log('CAPTURA WAL · base '+a.bytes+' B · delta '+d.bytes+' B · sin cambios: no se encola');
  const offline={...l.remote,upload:async()=>{throw Error('SIMULATED_OFFLINE');}};
  await assert.rejects(publishOne(l.q,offline,l.key),/SIMULATED_OFFLINE/);l.reopen();
  assert.equal(l.q.status().pending,2);assert.equal((await publishOne(l.q,l.remote,l.key)).status,'backoff');
  l.f.tick(5000);
  await assert.rejects(publishOne(l.q,l.remote,l.key,{beforeAck(){throw Error('SIMULATED_LOST_ACK');}}),/SIMULATED_LOST_ACK/);
  l.reopen();l.f.reopen();
  assert.equal((await publishOne(l.q,l.remote,l.key)).status,'reconciled');assert.equal(l.f.calls.put,1);
  console.log('COLA DURADERA · corte de red y recibo perdido recuperados · reintento con identidad intacta · sin PUT repetido');
  await publishOne(l.q,l.remote,l.key);
  const s=await l.remote.status(),restored=await restoreVerified({remote:l.remote,key:l.key,expectedHead:s.head.id});
  assert.equal(restored.dbHash,l.q.verify().dbHash);assert.equal(l.q.status().pending,0);
  console.log('RESTAURACIÓN · '+restored.tables+' tablas · SQLite integrity/foreign keys y SHA-256 OK · '+l.f.calls.put+' objetos únicos');
  l.s.change();l.f.tick(1000);await l.append();l.f.tick(120001);await l.f.remote('termux').lease('acquire',{instance:instance()});
  await assert.rejects(publishOne(l.q,l.remote,l.key),/LEASE_NOT_OWNED/);l.q.pause();l.reopen();
  await assert.rejects(maintenanceEvidence(l.q,l.remote,l.key,{}),/QUEUE_NOT_QUIESCENT/);
  console.log('AUTORIDAD · anterior BLOQUEADA · pendiente conservado · pausa persistente · mantenimiento denegado');
  stage=await lab({mode:'stage'});
  await stage.append();await assert.rejects(publishOne(stage.q,stage.remote,stage.key),/STAGE_NOT_PUBLISHABLE/);
  assert.equal(stage.f.calls.put,0);console.log('CAPTURA LOCAL · clave de ensayo independiente · publicación bloqueada');
  console.log('Duración '+Math.round(performance.now()-start)+' ms · RSS pico '+(process.resourceUsage().maxRSS/1024).toFixed(1)+' MiB');
  console.log('Producción: NO ACCEDIDA · Internet: NO UTILIZADO · R2: SIMULADO · PM2: NO UTILIZADO · sesión: NO ACCEDIDA');
  console.log('SENTINEL 4K · SIMULACIÓN LOCAL OK');
}catch(e){console.error('SENTINEL 4K ERROR: '+(/^[A-Z0-9_]{1,60}$/.test(e.message)?e.message:'SIMULATION_FAILED'));process.exitCode=1;}
finally{stage?.close();l?.close();}
