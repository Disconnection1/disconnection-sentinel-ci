import {DatabaseSync} from 'node:sqlite';
import {createHmac,hkdfSync,randomUUID,timingSafeEqual} from 'node:crypto';
import {join} from 'node:path';
import {mkdirSync,lstatSync,openSync,closeSync,fsyncSync,realpathSync,statfsSync,constants} from 'node:fs';
import {apply,full,delta,frameId,newStream} from '../client/frames.mjs';
import {keyId,signFrame,verifyStatement} from '../client/checkpoint.mjs';
import {metaFields,uuid,stream,hash,int,pos,fields,LIMITS as REMOTE_LIMITS} from '../coordinator/src/policy.mjs';
import {check,MIB,MAX_DB} from './source.mjs';

export const LIMITS=Object.freeze({frames:12,bytes:24*MIB,frame:10*MIB,attempts:4});
const DB_MAX=32*MIB;
const safeMode=m=>m==='stage'||m==='synthetic';
const role=r=>r==='oracle'||r==='termux';
const cfgFields=['schema','mode','node','instance','epoch','generation','stream','expectedHead','sourceDev','sourceIno','keyId'];
export const sameMeta=(a,b)=>!!a&&!!b&&metaFields.every(k=>a[k]===b[k]);
export function stageKey(key){
  check(Buffer.isBuffer(key)&&key.length===32,'KEY_INVALID');
  return Buffer.from(hkdfSync('sha256',key,Buffer.from('sentinel-4k-local-stage'),Buffer.from('NEVER-PUBLISH-v1'),32));
}
function privateDir(p){
  const s=lstatSync(p);check(s.isDirectory()&&!s.isSymbolicLink()&&(s.mode&0o077)===0&&s.uid===process.getuid(),'PRIVATE_DIRECTORY_REQUIRED');
}
function secureFile(p,limit,optional=false){
  let s;try{s=lstatSync(p);}catch(e){if(optional&&e.code==='ENOENT')return false;throw e;}
  check(s.isFile()&&!s.isSymbolicLink()&&s.nlink===1&&(s.mode&0o077)===0&&s.uid===process.getuid()&&s.size<=limit,'QUEUE_PATH_INVALID');
  return true;
}
export function localDir(home,create=false){
  const p=join(realpathSync(home),'.sentinel-sync-4k-stage');
  if(create)try{mkdirSync(p,{mode:0o700});}catch(e){if(e.code!=='EEXIST')throw e;}
  privateDir(p);return p;
}
function syncDir(p){const fd=openSync(p,constants.O_RDONLY|constants.O_DIRECTORY);try{fsyncSync(fd);}finally{closeSync(fd);}}
function authConfig(k,c){
  return createHmac('sha256',k).update('sentinel-4k-config\0').update(JSON.stringify(cfgFields.map(x=>c[x]))).digest('hex');
}
function configOk(c,k){
  check(fields(c,cfgFields)&&c.schema===1&&safeMode(c.mode)&&role(c.node)&&uuid(c.instance)&&pos(c.epoch)&&pos(c.generation)&&stream(c.stream)&&
    (c.expectedHead===null||hash(c.expectedHead))&&/^\d+$/.test(c.sourceDev)&&/^\d+$/.test(c.sourceIno)&&c.keyId===keyId(k),'QUEUE_CONFIG_INVALID');
  // This release supports a single initial generation, with no authority rebind.
  check(c.generation===1&&c.expectedHead===null,'REBASE_NOT_IMPLEMENTED');
  if(c.mode==='stage')check(c.epoch===1,'QUEUE_CONFIG_INVALID');
}
export function newConfig(source,key,{mode='stage',node='termux',instance=randomUUID(),epoch=1}={}){
  const c={schema:1,mode,node,instance,epoch,generation:1,stream:newStream(),expectedHead:null,sourceDev:String(source.dev),sourceIno:String(source.ino),keyId:keyId(key)};
  configOk(c,key);return c;
}
function tx(db,fn){
  db.exec('BEGIN IMMEDIATE');
  try{const v=fn();db.exec('COMMIT');return v;}catch(e){try{db.exec('ROLLBACK');}catch{}throw e;}
}
const schema=`
CREATE TABLE cfg(id INTEGER PRIMARY KEY CHECK(id=1),config TEXT NOT NULL,mac TEXT NOT NULL,paused INTEGER NOT NULL DEFAULT 0 CHECK(paused IN (0,1)));
CREATE TABLE frames(seq INTEGER PRIMARY KEY,id TEXT NOT NULL UNIQUE,meta TEXT NOT NULL,bytes INTEGER NOT NULL,body BLOB NOT NULL,confirmed INTEGER NOT NULL DEFAULT 0 CHECK(confirmed IN (0,1)),attempts INTEGER NOT NULL DEFAULT 0,due INTEGER NOT NULL DEFAULT 0);
`;
export function openQueue(dir,{key,mode,source,config,create=false}={}){
  privateDir(dir);check(safeMode(mode)&&Buffer.isBuffer(key)&&key.length===32,'QUEUE_CONFIG_INVALID');
  const k=Buffer.from(key),file=join(dir,'queue.sqlite');
  let db,closed=false;
  try{
    if(create){
      configOk(config,k);check(config.mode===mode,'QUEUE_MODE');
      const free=statfsSync(dir,{bigint:true});check(free.bavail*free.bsize>=200n*1024n*1024n,'QUEUE_SPACE_LOW');
      closeSync(openSync(file,constants.O_WRONLY|constants.O_CREAT|constants.O_EXCL|constants.O_NOFOLLOW,0o600));syncDir(dir);
    }
    secureFile(file,DB_MAX);
    for(const s of ['-journal','-wal','-shm'])secureFile(file+s,40*MIB,true);
    db=new DatabaseSync(file,{allowExtension:false});
    db.exec('PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA trusted_schema=OFF; PRAGMA busy_timeout=200; PRAGMA max_page_count=8192;');
    if(create)tx(db,()=>{db.exec(schema);db.prepare('INSERT INTO cfg VALUES(1,?,?,0)').run(JSON.stringify(config),authConfig(k,config));});
    const integrity=db.prepare('PRAGMA quick_check(1)').all();check(integrity.length===1&&integrity[0].quick_check==='ok','QUEUE_INTEGRITY');
    const stored=db.prepare('SELECT config,mac FROM cfg WHERE id=1').get();check(stored&&hash(stored.mac),'QUEUE_CONFIG_INVALID');
    let c;try{c=JSON.parse(stored.config);}catch{throw Error('QUEUE_CONFIG_INVALID');}
    configOk(c,k);
    check(timingSafeEqual(Buffer.from(stored.mac,'hex'),Buffer.from(authConfig(k,c),'hex')),'QUEUE_CONFIG_AUTH');
    check(c.mode===mode,'QUEUE_MODE');
    if(config)check(cfgFields.every(x=>c[x]===config[x]),'QUEUE_CONFIG_CHANGED');
    if(source)check(c.sourceDev===String(source.dev)&&c.sourceIno===String(source.ino),'SOURCE_CHANGED');
    const assertOpen=()=>check(!closed,'QUEUE_CLOSED');
    const stats=()=>{
      assertOpen();const p=db.prepare('SELECT paused FROM cfg WHERE id=1').get();
      const s=db.prepare('SELECT count(*) count,coalesce(sum(bytes),0) bytes,coalesce(sum(confirmed),0) confirmed FROM frames').get();
      check([0,1].includes(p?.paused)&&s.count<=LIMITS.frames&&s.bytes<=LIMITS.bytes&&s.confirmed<=s.count,'QUEUE_LIMIT');
      return {...s,pending:s.count-s.confirmed,paused:p.paused===1,maxFrames:LIMITS.frames,maxBytes:LIMITS.bytes};
    };
    function row(r){
      let x;try{x=JSON.parse(r.meta);}catch{throw Error('QUEUE_META');}
      const m=verifyStatement(k,x);
      check(m.id===r.id&&m.seq===r.seq&&m.bytes===r.bytes&&m.instance===c.instance&&m.epoch===c.epoch&&m.generation===c.generation&&m.stream===c.stream&&
        [0,1].includes(r.confirmed)&&int(r.attempts)&&r.attempts<=LIMITS.attempts&&int(r.due),'QUEUE_META');
      return {...r,x:m};
    }
    const records=()=>db.prepare('SELECT seq,id,meta,bytes,confirmed,attempts,due FROM frames ORDER BY seq').all().map(row);
    function replay(){
      stats();let state=null,previous=null,seenPending=false;
      try{
        for(const r of records()){
          const x=r.x,body=Buffer.from(db.prepare('SELECT body FROM frames WHERE seq=?').get(r.seq).body);
          try{
            check(x.seq===(previous?.seq??-1)+1&&x.parent===(previous?.id??null)&&x.expectedHead===(previous?.id??c.expectedHead)&&
              (!previous||x.capturedAt>=previous.capturedAt)&&body.length===x.bytes&&frameId(body)===x.id,'QUEUE_CHAIN');
            if(!r.confirmed)seenPending=true;else check(!seenPending,'ACK_GAP');
            if(c.mode==='stage')check(r.confirmed===0&&r.attempts===0&&r.due===0,'STAGE_NOT_PUBLISHABLE');
            const next=apply(state,body,k,{stream:c.stream,epoch:c.epoch,baseId:state?.baseId??x.id}).state;
            check(next.meta.seq===x.seq&&next.meta.parent===x.parent,'QUEUE_CHAIN');
            state?.db.fill(0);state=next;previous=x;
          }finally{body.fill(0);}
        }
        return {state,previous};
      }catch(e){state?.db.fill(0);throw e;}
    }
    // Reopen validates signatures, exact bytes and entire reconstruction. No
    // persistent plaintext or cached state survives a transaction.
    tx(db,()=>{const r=replay();r.state?.db.fill(0);});
    const pending=()=>{assertOpen();const r=db.prepare('SELECT seq,id,meta,bytes,confirmed,attempts,due FROM frames WHERE confirmed=0 ORDER BY seq LIMIT 1').get();return r?row(r):null;};
    const confirmed=()=>{assertOpen();const r=db.prepare('SELECT seq,id,meta,bytes,confirmed,attempts,due FROM frames WHERE confirmed=1 ORDER BY seq DESC LIMIT 1').get();return r?row(r).x:null;};
    const publisher=()=>{assertOpen();check(c.mode==='synthetic','STAGE_NOT_PUBLISHABLE');};
    return {
      config:Object.freeze({...c}),
      status:stats,pending,confirmed,
      pause(){assertOpen();return tx(db,()=>{db.exec('UPDATE cfg SET paused=1 WHERE id=1');return stats();});},
      // Monotone pause; no resume or purge in this release. No external
      // assertion is accepted in place of the durable empty/paused state.
      assertQuiescent(){assertOpen();return tx(db,()=>{const s=stats();return c.mode==='synthetic'&&s.paused&&s.pending===0;});},
      verify(checkDb){assertOpen();return tx(db,()=>{const {state}=replay();try{const verified=state&&checkDb?checkDb(state.db):null;return {bytes:state?.db.length??0,dbHash:state?.meta.target??null,frames:stats().count,...(verified===null?{}:{verified})};}finally{state?.db.fill(0);}});},
      append(raw,capturedAt,{beforeCommit}={}){
        assertOpen();check(Buffer.isBuffer(raw)&&raw.length<=MAX_DB&&int(capturedAt),'CAPTURE_INVALID');
        return tx(db,()=>{
          const s=stats();check(!s.paused,'QUEUE_PAUSED');
          const {state,previous}=replay();let body,next;
          try{
            check(!previous||capturedAt>=previous.capturedAt,'CLOCK_BACKWARD');
            if(state?.db.equals(raw))return {kind:'igual',bytes:0};
            check(s.count<LIMITS.frames,'QUEUE_FULL');
            body=state?delta(state,raw,k):full(raw,k,c);
            check(body&&body.length<=LIMITS.frame&&s.bytes+body.length<=LIMITS.bytes,'QUEUE_FULL');
            const x=signFrame(k,body,{instance:c.instance,epoch:c.epoch,generation:c.generation,stream:c.stream,seq:s.count,parent:previous?.id??null,expectedHead:previous?.id??c.expectedHead,capturedAt});
            next=apply(state,body,k,{stream:c.stream,epoch:c.epoch,baseId:state?.baseId??x.id}).state;
            check(next.db.equals(raw),'RECONSTRUCTION_MISMATCH');
            db.prepare('INSERT INTO frames(seq,id,meta,bytes,body) VALUES(?,?,?,?,?)').run(x.seq,x.id,JSON.stringify(x),x.bytes,body);
            beforeCommit?.();return {kind:x.seq?'delta':'base',bytes:x.bytes,seq:x.seq};
          }finally{state?.db.fill(0);next?.db.fill(0);body?.fill(0);}
        });
      },
      claim(expected,now){
        publisher();check(int(now)&&now<=Number.MAX_SAFE_INTEGER-60000,'CLOCK_INVALID');
        return tx(db,()=>{
          check(!stats().paused,'QUEUE_PAUSED');
          const p=pending();check(p&&sameMeta(p.x,expected),'QUEUE_CHANGED');
          check(p.attempts<LIMITS.attempts,'ATTEMPTS_EXHAUSTED');
          if(p.due>now)return {status:'backoff',due:p.due};
          const body=Buffer.from(db.prepare('SELECT body FROM frames WHERE seq=?').get(p.seq).body);
          check(body.length===p.bytes&&frameId(body)===p.id,'QUEUE_CHAIN');
          const attempts=p.attempts+1,due=now+Math.min(60000,5000*2**(attempts-1));
          db.prepare('UPDATE frames SET attempts=?,due=? WHERE seq=?').run(attempts,due,p.seq);
          return {status:'ready',x:p.x,body,attempts,due};
        });
      },
      acknowledge(receipt){
        publisher();return tx(db,()=>{
          check(receipt?.storageVerified===true,'RECEIPT_INVALID');
          const x=verifyStatement(k,receipt.head);
          const v=db.prepare('SELECT seq,id,meta,bytes,confirmed,attempts,due FROM frames WHERE seq=?').get(x.seq);
          check(v&&sameMeta(row(v).x,x),'RECEIPT_MISMATCH');
          if(v.confirmed)return false;
          check(pending()?.id===x.id&&v.attempts>0,'ACK_GAP');
          db.prepare('UPDATE frames SET confirmed=1 WHERE seq=?').run(x.seq);return true;
        });
      },
      close(){if(closed)return;closed=true;k.fill(0);db.close();}
    };
  }catch(e){k.fill(0);try{db?.close();}catch{}throw e;}
}
