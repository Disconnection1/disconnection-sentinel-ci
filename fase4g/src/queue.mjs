// Private durable queue. Only authenticated ciphertext and routing metadata are
// persisted here. The source SQLite connection is managed by capture-worker.
import {DatabaseSync} from 'node:sqlite';
import {randomBytes,randomUUID} from 'node:crypto';
import {join} from 'node:path';
import {mkdirSync,lstatSync,openSync,closeSync,writeFileSync,readFileSync,fsyncSync,realpathSync,statfsSync} from 'node:fs';
import {apply,full,delta,frameId,newStream} from '../client/src/frames.mjs';
import {check,MIB,MAX_DB} from './source.mjs';
export const LIMITS=Object.freeze({frames:12,bytes:24*MIB,frame:10*MIB,attempts:4});
const id=x=>typeof x==='string'&&/^[a-f0-9]{64}$/.test(x);
const stream=x=>typeof x==='string'&&/^[a-f0-9]{32}$/.test(x);
const instance=x=>typeof x==='string'&&/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(x);
const int=x=>Number.isSafeInteger(x)&&x>=0;
const privateFile=(file,limit)=>{
  const s=lstatSync(file);check(s.isFile()&&!s.isSymbolicLink()&&(s.mode&0o077)===0&&s.size<=limit,'QUEUE_PATH_INVALID');return s;
};
export function privateDir(dir){
  const s=lstatSync(dir);check(s.isDirectory()&&!s.isSymbolicLink()&&(s.mode&0o077)===0,'QUEUE_PATH_INVALID');
}
function writeNew(file,bytes){
  const fd=openSync(file,'wx',0o600);try{writeFileSync(fd,bytes);fsyncSync(fd);}finally{closeSync(fd);}
}
function syncDir(dir){const fd=openSync(dir,'r');try{fsyncSync(fd);}finally{closeSync(fd);}}
export function localDir(home,create=false){
  const root=join(realpathSync(home),'.sentinel-sync-4g-local');
  if(create){try{mkdirSync(root,{mode:0o700});}catch(e){if(e.code!=='EEXIST')throw e;}}
  privateDir(root);return root;
}
function txn(db,fn,hook=()=>{}){
  db.exec('BEGIN IMMEDIATE');let done=false;
  try{const v=fn();hook('beforeCommit');db.exec('COMMIT');done=true;hook('afterCommit');return v;}
  catch(e){if(!done)try{db.exec('ROLLBACK');}catch{}throw e;}
}
const schema=`
CREATE TABLE config(id INTEGER PRIMARY KEY CHECK(id=1),schema INTEGER NOT NULL,mode TEXT NOT NULL,instance TEXT NOT NULL,stream TEXT NOT NULL,epoch INTEGER NOT NULL,generation INTEGER NOT NULL,expectedHead TEXT,sourceDev TEXT NOT NULL,sourceIno TEXT NOT NULL);
CREATE TABLE frames(seq INTEGER PRIMARY KEY,id TEXT NOT NULL UNIQUE,parent TEXT,bytes INTEGER NOT NULL,body BLOB NOT NULL,confirmed INTEGER NOT NULL DEFAULT 0 CHECK(confirmed IN (0,1)),attempts INTEGER NOT NULL DEFAULT 0,due INTEGER NOT NULL DEFAULT 0);
`;
function configOk(c){
  check(c?.schema===1&&['local','synthetic'].includes(c.mode)&&instance(c.instance)&&stream(c.stream)&&int(c.epoch)&&c.epoch>0&&int(c.generation)&&c.generation>0&&(c.expectedHead===null||id(c.expectedHead))&&/^\d+$/.test(c.sourceDev)&&/^\d+$/.test(c.sourceIno),'QUEUE_CONFIG_INVALID');
  if(c.mode==='local')check(c.epoch===1&&c.generation===1&&c.expectedHead===null,'QUEUE_CONFIG_INVALID');
}
export function newConfig(source,{mode='local',epoch=1,generation=1,expectedHead=null,owner=randomUUID()}={}){
  const c={schema:1,mode,instance:owner,stream:newStream(),epoch,generation,expectedHead,sourceDev:String(source.dev),sourceIno:String(source.ino)};configOk(c);return c;
}
function sameConfig(a,b){return Object.keys(a).every(k=>a[k]===b[k]);}
export function openQueue(dir,{create=false,config,source,mode,readOnly=false}={}){
  privateDir(dir);
  check(!create||!readOnly,'QUEUE_CONFIG_INVALID');
  const file=join(dir,'queue.sqlite'),keyFile=join(dir,'key.bin');
  if(create){
    configOk(config);check(config.mode===mode,'QUEUE_MODE');
    const free=statfsSync(dir,{bigint:true});check(free.bavail*free.bsize>=200n*1024n*1024n,'QUEUE_SPACE_LOW');
    const key=randomBytes(32);
    try{writeNew(keyFile,key);writeNew(file,Buffer.alloc(0));syncDir(dir);}finally{key.fill(0);}
  }
  privateFile(keyFile,32);privateFile(file,32*MIB);
  // A rollback journal can be present after an interrupted transaction; no symlinks.
  for(const suffix of ['-journal','-wal','-shm']){
    try{privateFile(file+suffix,40*MIB);}catch(e){if(e.code!=='ENOENT')throw e;}
  }
  const key=readFileSync(keyFile);check(key.length===32,'QUEUE_KEY_INVALID');
  let db,state=null,closed=false;
  try{
    db=new DatabaseSync(file,{readOnly,allowExtension:false});
    if(readOnly)db.exec('PRAGMA query_only=ON; PRAGMA trusted_schema=OFF; PRAGMA busy_timeout=100');
    else db.exec('PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA trusted_schema=OFF; PRAGMA busy_timeout=100; PRAGMA max_page_count=8192;');
    if(create)txn(db,()=>{db.exec(schema);db.prepare('INSERT INTO config VALUES(1,?,?,?,?,?,?,?,?,?)').run(config.schema,config.mode,config.instance,config.stream,config.epoch,config.generation,config.expectedHead,config.sourceDev,config.sourceIno);});
    const integrity=db.prepare('PRAGMA quick_check').all();check(integrity.length===1&&integrity[0].quick_check==='ok','QUEUE_INTEGRITY');
    const {id:_,...c}=db.prepare('SELECT * FROM config WHERE id=1').get()??{};
    configOk(c);check(c.mode===mode,'QUEUE_MODE');
    if(config)check(sameConfig(c,config),'QUEUE_CONFIG_CHANGED');
    if(source)check(c.sourceDev===String(source.dev)&&c.sourceIno===String(source.ino),'SOURCE_CHANGED');
    const stats=()=>db.prepare('SELECT count(*) count,coalesce(sum(bytes),0) bytes,coalesce(sum(confirmed),0) confirmed FROM frames').get();
    const pre=stats();check(pre.count<=LIMITS.frames&&pre.bytes<=LIMITS.bytes,'QUEUE_LIMIT');
    let seq=0,seenPending=false,baseId=null;
    for(const r of db.prepare('SELECT * FROM frames ORDER BY seq').iterate()){
      const b=Buffer.from(r.body);
      try{
        check(r.seq===seq&&r.parent===(state?.id??null)&&id(r.id)&&r.bytes===b.length&&r.bytes<=LIMITS.frame&&frameId(b)===r.id&&[0,1].includes(r.confirmed)&&int(r.attempts)&&r.attempts<=LIMITS.attempts&&int(r.due),'QUEUE_CHAIN');
        if(!r.confirmed)seenPending=true;else check(!seenPending,'ACK_GAP');
        if(!seq)baseId=r.id;
        const next=apply(state,b,key,{stream:c.stream,epoch:c.epoch,baseId}).state;
        check(next.meta.seq===seq&&next.meta.parent===r.parent,'QUEUE_CHAIN');
        state?.db.fill(0);state=next;seq++;
      }finally{b.fill(0);}
    }
    const writable=()=>check(!readOnly&&!closed,'QUEUE_READ_ONLY');
    const rowAt=seq=>db.prepare('SELECT seq,id,parent,bytes,confirmed,attempts,due FROM frames WHERE seq=?').get(seq);
    const pending=()=>db.prepare('SELECT seq,id,parent,bytes,confirmed,attempts,due FROM frames WHERE confirmed=0 ORDER BY seq LIMIT 1').get();
    const confirmedHead=()=>db.prepare('SELECT seq,id,parent,bytes,confirmed FROM frames WHERE confirmed=1 ORDER BY seq DESC LIMIT 1').get()??null;
    const status=()=>{const s=stats();return {...s,pending:s.count-s.confirmed,maxFrames:LIMITS.frames,maxBytes:LIMITS.bytes};};
    return {
      config:Object.freeze({...c}),status,confirmedHead,pending,
      latest(){return state?Buffer.from(state.db):null;},
      append(raw,hook){
        writable();check(Buffer.isBuffer(raw)&&raw.length<=MAX_DB,'SOURCE_SIZE_LIMIT');
        let b,next,committed=false;
        try{
          if(state?.db.equals(raw))return {kind:'igual',bytes:0};
          const before=stats();
          check(before.count<LIMITS.frames,'QUEUE_FULL');
          // A bounded experimental chain never silently rotates or discards data.
          b=state?delta(state,raw,key):full(raw,key,c);
          check(b&&b.length<=LIMITS.frame&&before.bytes+b.length<=LIMITS.bytes,'QUEUE_FULL');
          const newId=frameId(b),a={stream:c.stream,epoch:c.epoch,baseId:state?.baseId??newId};
          next=apply(state,b,key,a).state;
          check(next.db.equals(raw),'RECONSTRUCTION_MISMATCH');
          const m=next.meta;
          txn(db,()=>{
            const h=db.prepare('SELECT id FROM frames ORDER BY seq DESC LIMIT 1').get()?.id??null;
            check(h===(state?.id??null)&&m.parent===h,'QUEUE_RACE');
            const s=stats();check(s.count<LIMITS.frames&&s.bytes+b.length<=LIMITS.bytes,'QUEUE_FULL');
            db.prepare('INSERT INTO frames(seq,id,parent,bytes,body) VALUES(?,?,?,?,?)').run(m.seq,newId,m.parent,b.length,b);
          },phase=>{if(phase==='afterCommit')committed=true;hook?.(phase);});
          state?.db.fill(0);state=next;next=null;
          return {kind:m.seq===0?'base':'delta',bytes:b.length,seq:m.seq};
        }catch(e){
          // After an ambiguous local commit, force reopen to replay from durable storage.
          if(committed){closed=true;state?.db.fill(0);state=null;key.fill(0);db.close();}
          throw e;
        }finally{b?.fill(0);next?.db.fill(0);raw.fill(0);}
      },
      claim(now=Date.now()){
        writable();check(int(now)&&now<=Number.MAX_SAFE_INTEGER-60000,'CLOCK_INVALID');
        return txn(db,()=>{
          const p=pending();if(!p)return {status:'idle'};
          if(p.attempts>=LIMITS.attempts)throw Error('ATTEMPTS_EXHAUSTED');
          if(p.due>now)return {status:'backoff',due:p.due};
          const r=db.prepare('SELECT body FROM frames WHERE seq=?').get(p.seq),body=Buffer.from(r.body);
          check(frameId(body)===p.id,'QUEUE_CHAIN');
          const attempts=p.attempts+1,due=now+Math.min(60000,5000*2**(attempts-1));
          db.prepare('UPDATE frames SET attempts=?,due=? WHERE seq=?').run(attempts,due,p.seq);
          return {status:'ready',...p,body,attempts,due};
        });
      },
      acknowledge(r){
        writable();return txn(db,()=>{
          check(r&&r.stream===c.stream&&r.epoch===c.epoch&&r.generation===c.generation&&id(r.id)&&int(r.seq),'RECEIPT_INVALID');
          const v=rowAt(r.seq);check(v&&v.id===r.id,'RECEIPT_MISMATCH');
          if(v.confirmed)return false;
          check(pending()?.seq===r.seq,'ACK_GAP');
          db.prepare('UPDATE frames SET confirmed=1 WHERE seq=?').run(r.seq);return true;
        });
      },
      close(){if(closed)return;closed=true;state?.db.fill(0);key.fill(0);db.close();}
    };
  }catch(e){state?.db.fill(0);key.fill(0);try{db?.close();}catch{}throw e;}
}
