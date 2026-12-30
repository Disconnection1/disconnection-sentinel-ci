import {DatabaseSync,backup} from 'node:sqlite';
import {mkdtemp,readFile,writeFile,rm,lstat} from 'node:fs/promises';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {LIMIT,MAX_CHAIN,apply} from './frames.mjs';
export async function temp(fn){
  const root=await mkdtemp(join(tmpdir(),'sentinel4b-'));
  try{return await fn(root);}finally{await rm(root,{recursive:true,force:true});}
}
function check(db){
  const r=db.prepare('PRAGMA quick_check').all();
  if(r.length!==1||r[0].quick_check!=='ok')throw Error('SQLITE_INTEGRITY');
  return db.prepare("SELECT count(*) AS n FROM sqlite_schema WHERE type='table'").get().n;
}
export async function capture(file){
  const info=await lstat(file);
  if(!info.isFile()||info.isSymbolicLink()||info.size>LIMIT)throw Error('SOURCE_INVALID');
  return temp(async root=>{
    const path=join(root,'snapshot.db'),db=new DatabaseSync(file,{readOnly:true});
    try{
      db.exec('PRAGMA query_only=ON; PRAGMA busy_timeout=3000;');
      const pages=db.prepare('PRAGMA page_count').get().page_count;
      const size=db.prepare('PRAGMA page_size').get().page_size;
      if(pages*size>LIMIT)throw Error('SOURCE_TOO_LARGE');
      await backup(db,path,{rate:64});
    }finally{db.close();}
    const copy=new DatabaseSync(path);
    try{copy.exec('PRAGMA journal_mode=DELETE');check(copy);}finally{copy.close();}
    const st=await lstat(path);
    if(st.size>LIMIT)throw Error('SNAPSHOT_TOO_LARGE');
    return readFile(path);
  });
}
// Called only with synthetic or reconstructed bytes in a fresh private directory.
// Never opens or overwrites a named production DB.
export async function inspect(bytes,fn=()=>{}){
  if(!Buffer.isBuffer(bytes)||bytes.length>LIMIT)throw Error('DB_INVALID');
  return temp(async root=>{
    const path=join(root,'restored.db');
    await writeFile(path,bytes,{flag:'wx',mode:0o600});
    const db=new DatabaseSync(path,{readOnly:true});
    try{
      db.exec('PRAGMA query_only=ON; PRAGMA trusted_schema=OFF;');
      const tables=check(db);
      return {tables,result:await fn(db)};
    }finally{db.close();}
  });
}
export async function accept(previous,frame,key,authority){
  const next=apply(previous,frame,key,authority);
  if(!next.duplicate)await inspect(next.state.db);
  return next;
}
// Restore from a complete chain against a trusted externally confirmed head.
// A missing tail or gap is a failure, not an automatic fallback.
export async function reconstruct(frames,key,authority,{headId,sequence}){
  if(!Array.isArray(frames)||!Number.isSafeInteger(sequence)||sequence<0||
    sequence>MAX_CHAIN||frames.length!==sequence+1||!/^[a-f0-9]{64}$/.test(headId??'')){
    throw Error('HEAD_INVALID');
  }
  let state=null;
  for(const frame of frames){
    const next=apply(state,frame,key,authority);
    if(next.duplicate)throw Error('DUPLICATE_IN_CHAIN');
    state=next.state;
  }
  if(state.id!==headId||state.meta.seq!==sequence)throw Error('HEAD_MISMATCH');
  await inspect(state.db);
  return state;
}
