import {homedir} from 'node:os';
import {lstatSync,writeFileSync,unlinkSync} from 'node:fs';
import {DatabaseSync} from 'node:sqlite';
import {join} from 'node:path';
import {performance} from 'node:perf_hooks';
import {setTimeout as sleep} from 'node:timers/promises';
import {load,rootFor} from './client/custody.mjs';
import {sourceAt,check,MAX_RSS} from './src/source.mjs';
import {createRun,cleanDeadRun} from './src/private-run.mjs';
import {capture} from './src/capture.mjs';
import {localDir,newConfig,openQueue,stageKey} from './src/queue.mjs';
const safe=e=>/^[A-Z0-9_]{1,60}$/.test(e?.message??'')?e.message:/busy|locked/i.test(e?.message??'')?'QUEUE_BUSY':'LOCAL_ERROR';
function exists(p){try{lstatSync(p);return true;}catch(e){if(e.code==='ENOENT')return false;throw e;}}
function show(q){const s=q.status();console.log('COLA 4K LOCAL · cifrados '+s.count+'/'+s.maxFrames+' · bytes '+s.bytes+'/'+s.maxBytes+' · pendientes '+s.pending+' · confirmados '+s.confirmed+' · '+(s.paused?'PAUSADA':'ABIERTA'));}
function parse(a){
  if(a.length===1&&a[0]==='--una')return {duration:0,interval:60};
  check(a.length===4&&a[0]==='--minutos'&&a[2]==='--intervalo'&&/^\d{1,2}$/.test(a[1])&&/^\d{2,3}$/.test(a[3]),'USAGE');
  const m=+a[1],i=+a[3];check(m>=1&&m<=10&&i>=60&&i<=300&&i<=m*60,'USAGE');return {duration:m*60000,interval:i};
}
async function main(args){
  const home=homedir(),op=args.shift();
  check(['local','estado','verificar','pausar','limpiar-temporal'].includes(op),'USAGE');
  if(op==='limpiar-temporal'){
    check(!args.length,'USAGE');console.log(cleanDeadRun(home)?'Temporal 4K eliminado; cola intacta.':'Sin temporal pendiente.');return;
  }
  const options=op==='local'?parse(args):null;check(op==='local'||!args.length,'USAGE');
  if(op!=='local'&&!exists(join(home,'.sentinel-sync-4k-stage','queue.sqlite'))){console.log('COLA 4K LOCAL · sin inicializar');return;}
  const identity=load(rootFor(home));let key;
  try{key=stageKey(identity.key);}finally{identity.key.fill(0);}
  let run,q,unsafe=false;const ac=new AbortController(),abort=()=>ac.abort();
  try{
    const source=op==='local'?sourceAt(home):undefined;
    // Same lock isolates all CLI operations, including pause/status/verify.
    run=createRun(home);
    const dir=localDir(home,op==='local'),create=!exists(join(dir,'queue.sqlite'));
    check(!create||op==='local','QUEUE_MISSING');
    q=openQueue(dir,{mode:'stage',key,source,create,config:create?newConfig(source,key,{node:identity.role}):undefined});
    if(op==='estado'){show(q);return;}
    if(op==='pausar'){q.pause();show(q);console.log('Pausa persistente. No se borra ni publica ningún dato.');return;}
    if(op==='verificar'){
      const v=q.verify(bytes=>{
        const file=join(run.dir,'snapshot.db');let db;
        try{
          writeFileSync(file,bytes,{flag:'wx',mode:0o600});
          db=new DatabaseSync(file,{readOnly:true,allowExtension:false});
          db.exec('PRAGMA query_only=ON; PRAGMA trusted_schema=OFF;');
          const r=db.prepare('PRAGMA integrity_check(1)').all();
          check(r.length===1&&r[0].integrity_check==='ok','COPY_INTEGRITY');
          check(!db.prepare('PRAGMA foreign_key_check').get(),'COPY_FOREIGN_KEYS');
          return db.prepare("SELECT count(*) AS n FROM sqlite_schema WHERE type='table'").get().n;
        }finally{db?.close();if(exists(file))unlinkSync(file);}
      });
      if(v.frames)console.log('RECONSTRUCCIÓN LOCAL · '+v.frames+' tramas · '+v.bytes+' B · AES-GCM, firma y SHA-256 OK · SQLite '+v.verified+' tablas · integrity/foreign keys OK');
      else console.log('RECONSTRUCCIÓN LOCAL · sin capturas');
      show(q);return;
    }
    process.on('SIGINT',abort);process.on('SIGTERM',abort);
    console.log('SENTINEL 4K · CAPTURA LOCAL · SQLITE ORIGEN SOLO LECTURA');
    show(q);check(!q.status().paused,'QUEUE_PAUSED');
    const start=performance.now(),until=start+options.duration;
    let target=start,i=0,valid=0,newBytes=0,reason='COMPLETADO',missed=0;
    while(!ac.signal.aborted){
      if(i&&target>until+1)break;
      if(process.memoryUsage().rss>MAX_RSS){reason='LIMITE_RAM';break;}
      if(i&&target>performance.now())try{await sleep(target-performance.now(),undefined,{signal:ac.signal});}catch{reason='INTERRUMPIDO';break;}
      if(ac.signal.aborted){reason='INTERRUMPIDO';break;}
      if(i&&performance.now()>until+1000)break;
      i++;
      let sample;
      try{
        const capturedAt=Date.now();sample=await capture(home,run.dir,source,{signal:ac.signal});
        check(!ac.signal.aborted,'CAPTURE_ABORT');
        const a=q.append(sample.bytes,capturedAt);
        console.log('MUESTRA '+i+' · '+a.kind+' · '+a.bytes+' B cifrados · captura '+sample.captureMs+' ms');
        valid++;newBytes+=a.bytes;missed=0;
      }catch(e){
        const code=safe(e);if(code==='CAPTURE_STOP_UNCONFIRMED')unsafe=true;
        if(['CAPTURE_TIMEOUT','CAPTURE_BUSY','SOURCE_WAL_MISSING'].includes(code)&&++missed<2&&options.duration){
          console.log('MUESTRA '+i+' · OMITIDA '+code);
        }else{reason=code;break;}
      }finally{sample?.bytes.fill(0);}
      if(process.memoryUsage().rss>MAX_RSS){reason='LIMITE_RAM';break;}
      if(!options.duration)break;
      target+=options.interval*1000;if(target<performance.now())target=performance.now()+options.interval*1000;
    }
    if(ac.signal.aborted&&reason==='COMPLETADO')reason='INTERRUMPIDO';
    show(q);console.log('RESUMEN 4K · '+reason+' · válidas '+valid+' · cifrados nuevos '+newBytes+' B · RSS pico '+(process.resourceUsage().maxRSS/1024).toFixed(1)+' MiB');
    console.log('Red: NO UTILIZADA · R2: NO UTILIZADO · sesión WhatsApp: NO ACCEDIDA · autorización arranque: NO');
    if(reason==='COMPLETADO'&&valid>0)console.log('SENTINEL 4K · CAPTURA LOCAL OK');
    else if(['QUEUE_FULL','QUEUE_PAUSED','INTERRUMPIDO','CAPTURE_ABORT','LIMITE_RAM'].includes(reason))console.log('SENTINEL 4K · PAUSA SEGURA · cola conservada');
    else throw Error(reason==='COMPLETADO'?'NO_VALID_SAMPLE':reason);
  }finally{
    q?.close();key.fill(0);process.off('SIGINT',abort);process.off('SIGTERM',abort);
    if(run&&!unsafe)run.close();else if(unsafe)console.error('TEMPORAL PRIVADO CONSERVADO: salida de captura no confirmada.');
  }
}
try{await main(process.argv.slice(2));}catch(e){console.error('SENTINEL 4K ERROR: '+safe(e));if(e.message==='USAGE')console.error('Uso: node sincronizar.mjs local --una | local --minutos 1-10 --intervalo 60-300 | estado | verificar | pausar | limpiar-temporal');process.exitCode=1;}
