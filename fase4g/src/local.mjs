import {homedir} from 'node:os';
import {lstatSync} from 'node:fs';
import {join} from 'node:path';
import {performance} from 'node:perf_hooks';
import {setTimeout as sleep} from 'node:timers/promises';
import {sourceAt,check,MAX_RSS} from './source.mjs';
import {createRun,cleanDeadRun} from './private-run.mjs';
import {localDir,newConfig,openQueue} from './queue.mjs';
import {capture} from './capture.mjs';
const safe=e=>/^[A-Z0-9_]{1,60}$/.test(e?.message??'')?e.message:'LOCAL_ERROR';
function exists(file){try{lstatSync(file);return true;}catch(e){if(e.code==='ENOENT')return false;throw e;}}
function show(q){
  const s=q.status();
  console.log('COLA LOCAL · cifrados '+s.count+'/'+s.maxFrames+' · bytes '+s.bytes+'/'+s.maxBytes+' · pendientes '+s.pending+' · confirmados '+s.confirmed);
}
function parse(args){
  if(args.length===1&&args[0]==='--una')return {duration:0,interval:60};
  let minutes=10,interval=60;const seen=new Set();
  for(let i=0;i<args.length;i+=2){
    const [k,v]=args.slice(i,i+2);check(['--minutos','--intervalo'].includes(k)&&!seen.has(k)&&/^\d{1,3}$/.test(v??''),'USAGE');seen.add(k);
    if(k==='--minutos')minutes=Number(v);else interval=Number(v);
  }
  check(minutes>=1&&minutes<=15&&interval>=30&&interval<=300&&interval<=minutes*60,'USAGE');
  return {duration:minutes*60000,interval};
}
export async function runLocal(args,{home=homedir()}={}){
  if(args[0]==='estado'&&args.length===1){
    let dir;try{dir=localDir(home);}catch(e){if(e.code==='ENOENT'){console.log('COLA LOCAL · sin inicializar');return;}throw e;}
    const q=openQueue(dir,{mode:'local',readOnly:true});try{show(q);}finally{q.close();}return;
  }
  if(args[0]==='limpiar-temporal'&&args.length===1){
    console.log(cleanDeadRun(home)?'Temporal de captura eliminado; cola intacta.':'Sin temporal pendiente.');return;
  }
  check(args.shift()==='local','USAGE');
  const options=parse(args),source=sourceAt(home),run=createRun(home),c=new AbortController();
  let q,unsafe=false,skipped=0,valid=0,reason='COMPLETADO',failed=false;
  const stop=()=>c.abort();
  process.on('SIGINT',stop);process.on('SIGTERM',stop);
  try{
    const dir=localDir(home,true),hasKey=exists(join(dir,'key.bin')),hasQueue=exists(join(dir,'queue.sqlite'));
    check(hasKey===hasQueue,'QUEUE_PARTIAL');
    q=openQueue(dir,{create:!hasQueue,config:hasQueue?undefined:newConfig(source),source,mode:'local'});
    console.log('SENTINEL 4G · COLA LOCAL CIFRADA · SIN RED · SQLITE ORIGEN SOLO LECTURA');
    show(q);
    const start=performance.now(),until=start+options.duration;
    let target=start,i=0,bytes=0;
    while(true){
      if(c.signal.aborted){reason='INTERRUMPIDO';break;}
      if(process.memoryUsage().rss>MAX_RSS){reason='LIMITE_RAM';failed=true;break;}
      if(i&&target>until+1)break;
      if(i&&target>performance.now())try{await sleep(target-performance.now(),undefined,{signal:c.signal});}catch{reason='INTERRUMPIDO';break;}
      if(c.signal.aborted){reason='INTERRUMPIDO';break;}
      if(i&&performance.now()>until+1000)break;
      i++;
      let sample;
      try{
        sample=await capture(home,run.dir,source,{signal:c.signal});
        const out=q.append(sample.bytes);bytes+=out.bytes;valid++;skipped=0;
        console.log('MUESTRA '+i+' · '+out.kind+' · cifrado '+out.bytes+' B · captura '+sample.captureMs+' ms');
      }catch(e){
        const code=safe(e);
        if(code==='CAPTURE_STOP_UNCONFIRMED')unsafe=true;
        if(code==='CAPTURE_ABORT'){reason='INTERRUMPIDO';break;}
        if(['CAPTURE_TIMEOUT','CAPTURE_BUSY','SOURCE_WAL_MISSING'].includes(code)){
          skipped++;console.log('MUESTRA '+i+' · OMITIDA '+code);
          if(skipped>=2){reason='DOS_OMISIONES';failed=true;break;}
        }else{
          reason=code;failed=code!=='QUEUE_FULL';
          console.log('PAUSA SEGURA · '+code+' · cola conservada');break;
        }
      }finally{sample?.bytes.fill(0);}
      if(process.memoryUsage().rss>MAX_RSS){reason='LIMITE_RAM';failed=true;break;}
      if(!options.duration)break;
      target+=options.interval*1000;if(target<performance.now())target=performance.now()+options.interval*1000;
    }
    show(q);
    console.log('RESUMEN 4G · '+reason+' · válidas '+valid+' · nuevos cifrados '+bytes+' B · RSS pico '+(process.resourceUsage().maxRSS/1024).toFixed(1)+' MiB');
    console.log('Red: NO UTILIZADA · R2: NO UTILIZADO · sesión WhatsApp: NO ACCEDIDA');
    check(!failed&&valid>0||reason==='QUEUE_FULL','OBSERVATION_STOPPED');
    console.log('SENTINEL 4G · '+(reason==='COMPLETADO'?'COLA LOCAL OK':'PAUSA SEGURA'));
  }finally{
    q?.close();process.off('SIGINT',stop);process.off('SIGTERM',stop);
    if(!unsafe)run.close();else console.error('TEMPORAL CONSERVADO: salida de captura no confirmada.');
  }
}
