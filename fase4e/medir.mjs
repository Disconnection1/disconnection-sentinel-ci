// Standalone, entirely local, synthetic benchmark. No credentials or production.
import {randomBytes} from 'node:crypto';
import {join} from 'node:path';
import {performance} from 'node:perf_hooks';
import {temp,capture,reconstruct} from './client/src/snapshot.mjs';
import {scaleFixture,scaleChange,SCALE_RANGE} from './client/src/scale-fixture.mjs';
import {full,delta,apply,newStream,frameId} from './client/src/frames.mjs';
const t=performance.now(),cpu=process.cpuUsage();
const check=(ok,code)=>{if(!ok)throw Error(code);};
const stage=async(name,fn)=>{const t=performance.now(),result=await fn();console.log(name+' · '+Math.round(performance.now()-t)+' ms');return result;};
try{
  console.log('SENTINEL 4E · MEDICIÓN LOCAL · SOLO SINTÉTICO');
  await temp(async dir=>{
    const path=join(dir,'synthetic.db'),db=await stage('Generación SQLite',()=>scaleFixture(path)),key=randomBytes(32),a={stream:newStream(),epoch:1};
    try{
      const base=await stage('Captura consistente',()=>capture(path));
      check(base.length>=SCALE_RANGE.min&&base.length<=SCALE_RANGE.max,'SCALE_SIZE_INVALID');
      const first=await stage('Compresión + AES-GCM',()=>full(base,key,a));a.baseId=frameId(first);
      await stage('Cambio real de filas y BLOB',()=>scaleChange(db));
      const changed=await stage('Captura incremental',()=>capture(path));
      const next=await stage('Delta + AES-GCM',()=>delta(apply(null,first,key,a).state,changed,key));
      check(next&&next.length<=SCALE_RANGE.maxDelta,'SCALE_DELTA_INVALID');
      const restored=await stage('Reconstrucción + SHA-256 + SQLite',()=>reconstruct([first,next],key,a,{headId:frameId(next),sequence:1}));
      check(restored.db.equals(changed),'SCALE_RESTORE_INVALID');
      console.log('SQLite: '+base.length+' B · base cifrada: '+first.length+' B · delta: '+next.length+' B');
      console.log('Reducción incremental: '+(100*(1-next.length/first.length)).toFixed(3)+' %');
      console.log('Datos reconstruidos: SHA-256 exacto · SQLite OK');
    }finally{db.close();}
  });
  const used=process.cpuUsage(cpu);
  console.log('Total: '+Math.round(performance.now()-t)+' ms · CPU: '+Math.round((used.user+used.system)/1000)+' ms · RSS pico: '+(process.resourceUsage().maxRSS/1024).toFixed(1)+' MiB');
  console.log('Producción: NO ACCEDIDA · Red: NO UTILIZADA · R2: NO UTILIZADO');
  console.log('SENTINEL 4E · MEDICIÓN LOCAL OK');
}catch(e){console.error('SENTINEL 4E ERROR: '+(/^[A-Z0-9_]{1,60}$/.test(e.message)?e.message:'LOCAL_ERROR'));process.exitCode=1;}
