import {DatabaseSync,backup} from 'node:sqlite';
import {join} from 'node:path';
import {openSync,closeSync,lstatSync,writeFileSync,fsyncSync} from 'node:fs';
import {performance} from 'node:perf_hooks';
import {sourceAt,sameSource,MAX_DB,check} from './source.mjs';
import {privateDir} from './private-run.mjs';
const [home,dir,dev,ino,...rest]=process.argv.slice(2);
let source=null,copy=null;
try{
  check(home&&dir&&dev&&ino&&!rest.length,'CAPTURE_ARGS');
  privateDir(dir);
  const marker=openSync(join(dir,'child.pid'),'wx',0o600);
  try{writeFileSync(marker,String(process.pid)+'\n');fsyncSync(marker);}finally{closeSync(marker);}
  const original=sourceAt(home);
  check(String(original.dev)===dev&&String(original.ino)===ino,'SOURCE_CHANGED');
  const out=join(dir,'snapshot.db');
  closeSync(openSync(out,'wx',0o600));
  const start=performance.now(),cpu=process.cpuUsage();
  source=new DatabaseSync(original.file,{readOnly:true,allowExtension:false});
  source.exec('PRAGMA query_only=ON; PRAGMA trusted_schema=OFF; PRAGMA busy_timeout=150');
  const page=source.prepare('PRAGMA page_size').get().page_size;
  const pages=source.prepare('PRAGMA page_count').get().page_count;
  check(Number.isSafeInteger(page)&&page>=512&&page<=65536&&pages*page<=MAX_DB,'SOURCE_SIZE_LIMIT');
  await backup(source,out,{rate:128,progress:p=>{
    check(p.totalPages*page<=MAX_DB,'SOURCE_SIZE_LIMIT');
    check(performance.now()-start<=2200,'CAPTURE_TIMEOUT');
  }});
  source.close();source=null;
  const captured=performance.now();
  const after=sourceAt(home);check(sameSource(original,after),'SOURCE_CHANGED');
  // The following writes affect ONLY the private copy, not the source DB.
  copy=new DatabaseSync(out,{allowExtension:false});copy.exec('PRAGMA trusted_schema=OFF; PRAGMA journal_mode=DELETE;');
  const rows=copy.prepare('PRAGMA quick_check').all();
  check(rows.length===1&&rows[0].quick_check==='ok','COPY_INTEGRITY');
  check(!copy.prepare('PRAGMA foreign_key_check').get(),'COPY_FOREIGN_KEYS');
  const pageSize=copy.prepare('PRAGMA page_size').get().page_size;
  const pageCount=copy.prepare('PRAGMA page_count').get().page_count;
  copy.close();copy=null;
  const size=lstatSync(out).size;check(size===pageSize*pageCount&&size<=MAX_DB,'COPY_SIZE');
  const used=process.cpuUsage(cpu);
  console.log(JSON.stringify({ok:true,bytes:size,pageSize,pageCount,walBytes:after.walBytes,captureMs:Math.round(captured-start),verifyMs:Math.round(performance.now()-captured),cpuMs:Math.round((used.user+used.system)/1000),rssKiB:process.resourceUsage().maxRSS}));
}catch(e){
  const known=/^[A-Z0-9_]{1,50}$/.test(e?.message??'')?e.message:null;
  const msg=String(e?.message??'');
  const error=known??(/busy|locked/i.test(msg)?'CAPTURE_BUSY':'CAPTURE_FAILED');
  console.log(JSON.stringify({ok:false,error}));process.exitCode=1;
}finally{try{copy?.close();}catch{}try{source?.close();}catch{}}
