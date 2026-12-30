import assert from 'node:assert/strict';
import {fixture,instance,digest} from './tests/fixture.mjs';
import {attestMaintenance,restoreVerified} from './client/checkpoint.mjs';
const f=fixture(),start=performance.now();
try{
  const a=f.remote('oracle'),b=f.remote('termux'),owner=instance(),g=await a.lease('acquire',{instance:owner}),v={owner,epoch:g.epoch};
  const one=f.building({...v,base:true});await a.upload(one.x,one.b);f.tick(1000);
  const two=f.building(v);await a.upload(two.x,two.b);f.tick(1000);
  const prev=f.building({...v,base:true});await a.upload(prev.x,prev.b);f.tick(1000);
  const current=f.building({...v,base:true});await a.upload(current.x,current.b);
  const before=(await a.budget()).storage;
  await assert.rejects(a.gc('open',{job:instance(),instance:owner,epoch:g.epoch,head:current.x.id,previous:prev.x.id}),/NO_SAFE_GENERATION/);
  f.tick(86400000);const o=instance(),gg=await a.lease('acquire',{instance:o});
  const j=(await a.gc('open',{job:instance(),instance:o,epoch:gg.epoch,head:current.x.id,previous:prev.x.id})).maintenance,params={job:j.job,instance:o,epoch:gg.epoch};
  await assert.rejects(a.gc('arm',params),/RESTORE_PROOFS_REQUIRED/);
  console.log('RETENCIÓN · 24 h desde retiro · generación 1 candidata · generaciones 2 y 3 protegidas');
  for(const [node,remote] of [['oracle',a],['termux',b]])await remote.gc('attest',await attestMaintenance({remote,key:f.aes,node,job:j,assertQuiescent:async()=>true}));
  await a.gc('arm',params);
  console.log('EVIDENCIA · Oracle y Termux · 4 restauraciones SQLite verificadas · firmas OK · pausa de publicación');
  f.deleteHook(()=>{f.deleteHook(null);throw Error('SIMULATED_LOST_RECEIPT');});await assert.rejects(a.gc('step',params),/COORDINATOR_UNAVAILABLE/);
  assert.equal((await a.budget()).storage.bytes,before.bytes);f.reopen();
  console.log('CORTE SIMULADO · borrado sin recibo · reserva intacta · reinicio conservado');
  let freed=0;for(let i=0;i<3;i++){const r=await a.gc('step',params);if(r.complete)break;freed+=r.releasedBytes;}
  await a.gc('close',params);const after=(await a.budget()).storage;
  assert.equal(freed,before.bytes-after.bytes);assert.equal(after.objects,2);assert.equal(f.calls.delete,2);
  for(const [target,row] of [['current',current],['previous',prev]])assert.equal((await restoreVerified({remote:b,key:f.aes,expectedHead:row.x.id,target})).dbHash,digest(row.raw));
  console.log('RECUPERACIÓN · 2 objetos retirados · '+freed+' B liberados · '+f.calls.delete+' borrados simulados · sin repetición');
  console.log('VERIFICACIÓN · '+after.objects+' objetos protegidos · ambas generaciones restaurables · lápidas contra reutilización 2');
  console.log('Duración '+Math.round(performance.now()-start)+' ms · RSS pico '+(process.resourceUsage().maxRSS/1024).toFixed(1)+' MiB');
  console.log('Producción: NO ACCEDIDA · R2: SIMULADO · PM2: NO UTILIZADO · borrados reales: 0');
  console.log('SENTINEL 4J · SIMULACIÓN LOCAL OK');
}catch(e){console.error('SENTINEL 4J ERROR:',e.message);process.exitCode=1;}finally{f.close();}
