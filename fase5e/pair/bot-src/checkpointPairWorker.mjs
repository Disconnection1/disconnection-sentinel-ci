// Only used by the protected v3 capture. Never writes to SQLite origin.
import {DatabaseSync,backup} from 'node:sqlite';
import {openSync,closeSync,lstatSync,realpathSync,readFileSync} from 'node:fs';
import {join} from 'node:path';
import {createHash} from 'node:crypto';
import {performance} from 'node:perf_hooks';
import {sourceAt,sameSource,MAX_DB,check} from './checkpointPairSource.mjs';
const [home,project,dir,dev,ino,...rest]=process.argv.slice(2);
let source,copy,b;
try{
  check(!rest.length&&home&&project===join(realpathSync(home),'DISCONNECTION')&&realpathSync(project)===project,'PAIR_SOURCE_INVALID');
  const s=lstatSync(dir);check(s.isDirectory()&&!s.isSymbolicLink()&&s.uid===process.getuid()&&(s.mode&0o077)===0,'PAIR_PRIVATE_DIR');
  const original=sourceAt(home);check(String(original.dev)===dev&&String(original.ino)===ino,'SOURCE_CHANGED');
  const out=join(dir,'disconnection.db');closeSync(openSync(out,'wx',0o600));
  const start=performance.now();
  source=new DatabaseSync(original.file,{readOnly:true,allowExtension:false});
  source.exec('PRAGMA query_only=ON; PRAGMA trusted_schema=OFF; PRAGMA busy_timeout=150');
  const page=source.prepare('PRAGMA page_size').get().page_size,pages=source.prepare('PRAGMA page_count').get().page_count;
  check(Number.isSafeInteger(page)&&page>=512&&page<=65536&&pages*page<=MAX_DB,'SOURCE_SIZE_LIMIT');
  await backup(source,out,{rate:128,progress:p=>{check(p.totalPages*page<=MAX_DB,'SOURCE_SIZE_LIMIT');check(performance.now()-start<=2000,'PAIR_DB_TIMEOUT');}});
  source.close();source=null;
  check(sameSource(original,sourceAt(home)),'SOURCE_CHANGED');
  copy=new DatabaseSync(out,{allowExtension:false});copy.exec('PRAGMA trusted_schema=OFF; PRAGMA journal_mode=DELETE');
  const q=copy.prepare('PRAGMA quick_check(1)').all();check(q.length===1&&q[0].quick_check==='ok','COPY_INTEGRITY');
  check(!copy.prepare('PRAGMA foreign_key_check').get(),'COPY_FOREIGN_KEYS');
  const tables=copy.prepare("SELECT count(*) n FROM sqlite_schema WHERE type='table'").get().n;
  copy.close();copy=null;check(Number.isSafeInteger(tables)&&tables>0,'SQLITE_EMPTY');
  const st=lstatSync(out);check(st.isFile()&&!st.isSymbolicLink()&&st.size>=512&&st.size<=MAX_DB,'COPY_SIZE');
  b=readFileSync(out);check(b.length===st.size&&b[18]===1&&b[19]===1,'COPY_INVALID');
  console.log(JSON.stringify({ok:true,dbBytes:b.length,dbHash:createHash('sha256').update(b).digest('hex'),dbTables:tables}));
}catch(e){
  const message=String(e.message??'');console.log(JSON.stringify({ok:false,error:/^[A-Z0-9_]{1,50}$/.test(message)?message:/busy|locked/i.test(message)?'PAIR_DB_BUSY':'PAIR_DB_FAILED'}));process.exitCode=1;
}finally{b?.fill(0);try{source?.close();}catch{}try{copy?.close();}catch{}}
