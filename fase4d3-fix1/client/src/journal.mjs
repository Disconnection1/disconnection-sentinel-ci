import {DatabaseSync} from 'node:sqlite';
import {openSync,closeSync,lstatSync} from 'node:fs';
import {frameId,MAX_CHAIN,apply} from './frames.mjs';
import {accept,inspect} from './snapshot.mjs';

export const DEFAULT_BYTES=64*1024*1024;
export const DEFAULT_FRAMES=MAX_CHAIN+1;
export const BASE_RETRY=1000,MAX_RETRY=60_000; // accelerated simulation only
export const requireOk=(v,m)=>{if(!v)throw Error(m);};
export const isId=x=>typeof x==='string'&&/^[a-f0-9]{64}$/.test(x);
export function authorityOk(a){
  requireOk(a&&typeof a.stream==='string'&&/^[a-f0-9]{32}$/.test(a.stream)&&Number.isSafeInteger(a.epoch)&&a.epoch>0&&isId(a.baseId),'AUTHORITY_INVALID');
}
export function equalAuthority(a,b){return a.stream===b.stream&&a.epoch===b.epoch&&a.baseId===b.baseId;}
export function limitsOk(maxBytes,maxFrames){
  requireOk(Number.isSafeInteger(maxBytes)&&maxBytes>0&&maxBytes<=DEFAULT_BYTES&&Number.isSafeInteger(maxFrames)&&maxFrames>0&&maxFrames<=DEFAULT_FRAMES,'LIMIT_INVALID');
}
export function tx(db,fn,hook=()=>{}){
  db.exec('BEGIN IMMEDIATE');
  let done=false;
  try{const r=fn();hook('beforeCommit');db.exec('COMMIT');done=true;hook('afterCommit');return r;}
  catch(e){if(!done)try{db.exec('ROLLBACK');}catch{}throw e;}
}
export function openDb(file,create){
  if(create){const fd=openSync(file,'wx',0o600);closeSync(fd);}
  const st=lstatSync(file);
  requireOk(st.isFile()&&!st.isSymbolicLink(),'JOURNAL_PATH');
  const db=new DatabaseSync(file);
  try{
    db.exec('PRAGMA busy_timeout=3000; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA trusted_schema=OFF;');
    const r=db.prepare('PRAGMA quick_check').all();
    requireOk(r.length===1&&r[0].quick_check==='ok','JOURNAL_INTEGRITY');
    return db;
  }catch(e){db.close();throw e;}
}
const schema=`
CREATE TABLE config(singleton INTEGER PRIMARY KEY CHECK(singleton=1),stream TEXT NOT NULL,epoch INTEGER NOT NULL,baseId TEXT NOT NULL,maxBytes INTEGER NOT NULL,maxFrames INTEGER NOT NULL);
CREATE TABLE frames(seq INTEGER PRIMARY KEY,id TEXT UNIQUE NOT NULL,parent TEXT,body BLOB NOT NULL,confirmed INTEGER NOT NULL DEFAULT 0 CHECK(confirmed IN (0,1)),attempts INTEGER NOT NULL DEFAULT 0,due INTEGER NOT NULL DEFAULT 0);
`;
const bytesOf=x=>Buffer.from(x);
function rowToFrame(r){return {...r,body:bytesOf(r.body)};}
function readRows(db){return db.prepare('SELECT seq,id,parent,body,confirmed,attempts,due FROM frames ORDER BY seq').all().map(rowToFrame);}
function sumRows(rows){return rows.reduce((sum,r)=>sum+r.body.length,0);}
function checkRows(rows,config){
  requireOk(rows.length<=config.maxFrames&&sumRows(rows)<=config.maxBytes,'JOURNAL_LIMIT');
  let pending=false;
  for(let i=0;i<rows.length;i++){
    const r=rows[i];
    requireOk(r.seq===i&&r.parent===(i===0?null:rows[i-1].id)&&isId(r.id)&&frameId(r.body)===r.id,'JOURNAL_CHAIN');
    requireOk((i!==0||r.id===config.baseId)&&[0,1].includes(r.confirmed)&&Number.isSafeInteger(r.attempts)&&r.attempts>=0&&Number.isSafeInteger(r.due)&&r.due>=0,'JOURNAL_STATE');
    if(!r.confirmed)pending=true;
    else requireOk(!pending,'ACK_GAP');
  }
}
function head(rows){return rows.at(-1)?.id??null;}
function stats(db){
  return db.prepare('SELECT count(*) AS count,coalesce(sum(length(body)),0) AS bytes,coalesce(sum(confirmed),0) AS confirmed FROM frames').get();
}
export async function queue(file,key,authority,{create=false,maxBytes=DEFAULT_BYTES,maxFrames=DEFAULT_FRAMES}={}){
  authorityOk(authority);requireOk(Buffer.isBuffer(key)&&key.length===32,'KEY_INVALID');
  authority=Object.freeze({stream:authority.stream,epoch:authority.epoch,baseId:authority.baseId});key=Buffer.from(key);
  if(create)limitsOk(maxBytes,maxFrames);
  const db=openDb(file,create);
  try{
    if(create)tx(db,()=>{db.exec(schema);db.prepare('INSERT INTO config VALUES(1,?,?,?,?,?)').run(authority.stream,authority.epoch,authority.baseId,maxBytes,maxFrames);});
    const config=db.prepare('SELECT * FROM config WHERE singleton=1').get();
    requireOk(config&&equalAuthority(config,authority),'QUEUE_AUTHORITY');limitsOk(config.maxBytes,config.maxFrames);
    // Check sizes before materializing bodies; refuse rather than delete a chain.
    const pre=stats(db);requireOk(pre.count<=config.maxFrames&&pre.bytes<=config.maxBytes,'JOURNAL_LIMIT');
    async function verified(){
      const rs=readRows(db);checkRows(rs,config);
      let state=null;
      // apply() rechecks crypto + sequence on every row. SQLite only for the final state.
      for(const r of rs){
        const next=apply(state,r.body,key,authority);
        requireOk(!next.duplicate&&next.state.meta.seq===r.seq&&next.state.meta.parent===r.parent,'JOURNAL_CHAIN');
        state=next.state;
      }
      if(state)await inspect(state.db);
      return {rs,state};
    }
    await verified();
    return {
      close(){db.close();},
      status(){const s=stats(db);return {...s,pending:s.count-s.confirmed,maxBytes:config.maxBytes,maxFrames:config.maxFrames};},
      async latest(){return (await verified()).state;},
      async enqueue(frame,hook=()=>{}){
        requireOk(Buffer.isBuffer(frame)&&frame.length<=config.maxBytes,'FRAME_LIMIT');
        frame=Buffer.from(frame); // immutable against caller mutation across awaits
        const id=frameId(frame),{rs,state}=await verified();
        const known=rs.find(r=>r.id===id);
        if(known)return {duplicate:true,seq:known.seq,id};
        const next=await accept(state,frame,key,authority),m=next.state.meta;
        return tx(db,()=>{
          const known=db.prepare('SELECT seq FROM frames WHERE id=?').get(id);
          if(known)return {duplicate:true,seq:known.seq,id};
          const current=db.prepare('SELECT id FROM frames ORDER BY seq DESC LIMIT 1').get()?.id??null;
          requireOk(current===head(rs)&&m.parent===current,'QUEUE_RACE');
          const s=stats(db);
          requireOk(s.count<config.maxFrames&&s.bytes+frame.length<=config.maxBytes,'QUEUE_FULL');
          db.prepare('INSERT INTO frames(seq,id,parent,body) VALUES(?,?,?,?)').run(m.seq,id,m.parent,frame);
          return {duplicate:false,seq:m.seq,id};
        },hook);
      },
      claim(now=Date.now()){
        requireOk(Number.isSafeInteger(now)&&now>=0&&now<=Number.MAX_SAFE_INTEGER-MAX_RETRY,'CLOCK_INVALID');
        return tx(db,()=>{
          const row=db.prepare('SELECT seq,id,parent,body,attempts,due FROM frames WHERE confirmed=0 ORDER BY seq LIMIT 1').get();
          if(!row)return {status:'idle'};
          if(row.due>now)return {status:'backoff',due:row.due};
          const body=bytesOf(row.body);
          requireOk(frameId(body)===row.id,'JOURNAL_CHAIN');
          requireOk(row.attempts<Number.MAX_SAFE_INTEGER,'ATTEMPTS_EXHAUSTED');
          const attempts=row.attempts+1,delay=Math.min(MAX_RETRY,BASE_RETRY*2**Math.min(attempts-1,16));
          db.prepare('UPDATE frames SET attempts=?,due=? WHERE seq=?').run(attempts,now+delay,row.seq);
          return {status:'ready',seq:row.seq,id:row.id,parent:row.parent,body,attempts,due:now+delay};
        });
      },
      acknowledge(receipt,hook=()=>{}){
        requireOk(receipt&&equalAuthority(receipt,authority)&&isId(receipt.id)&&Number.isSafeInteger(receipt.seq)&&receipt.seq>=0,'RECEIPT_INVALID');
        return tx(db,()=>{
          const r=db.prepare('SELECT seq,id,confirmed FROM frames WHERE seq=?').get(receipt.seq);
          requireOk(r&&r.id===receipt.id,'RECEIPT_MISMATCH');
          if(r.confirmed)return {duplicate:true};
          const first=db.prepare('SELECT seq FROM frames WHERE confirmed=0 ORDER BY seq LIMIT 1').get();
          requireOk(first?.seq===r.seq,'ACK_GAP');
          requireOk(db.prepare('UPDATE frames SET confirmed=1 WHERE seq=? AND confirmed=0').run(r.seq).changes===1,'ACK_RACE');
          return {duplicate:false};
        },hook);
      },
    };
  }catch(e){db.close();throw e;}
}
