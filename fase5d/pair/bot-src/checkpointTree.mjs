// Private staging only. Source is never written by this module.
import {constants} from 'node:fs';
import {lstat,mkdir,rename,rm,rmdir,readdir,open} from 'node:fs/promises';
import {dirname,join} from 'node:path';
import {checkpointError} from './authGate.mjs';

const MAX_FILES=100_000,MAX_BYTES=512*1024**2,MAX_FILE=64*1024**2;
const statConcurrency=32,copyConcurrency=8;
export const assert=(ok,code)=>{if(!ok)throw checkpointError(code);};
export const checkSignal=s=>{if(s?.aborted)throw s.reason??checkpointError('ABORTED');};
const validRel=rel=>rel.length<=4096&&!/[\\\\\x00-\x1f\x7f]/.test(rel)&&rel.split('/').every(x=>x&&x!=='.'&&x!=='..');
const volatile=e=>['ENOENT','ENOTDIR','SESSION_TREE_CHANGED'].includes(e?.code);
const identity=s=>({dev:s.dev,ino:s.ino,size:s.size,mtimeNs:s.mtimeNs,ctimeNs:s.ctimeNs,mode:s.mode});
function same(a,b){return !!a&&!!b&&a.dev===b.dev&&a.ino===b.ino&&a.size===b.size&&a.mtimeNs===b.mtimeNs&&a.ctimeNs===b.ctimeNs&&a.mode===b.mode;}
async function parallel(items,limit,work,check){
  let next=0,error;
  async function worker(){
    while(!error){
      try{check();const i=next++;if(i>=items.length)return;await work(items[i]);}
      catch(e){error??=e;return;}
    }
  }
  await Promise.all(Array.from({length:Math.min(limit,items.length)},worker));
  if(error)throw error;check();
}
export async function inventory(root,signal,{live=false,guard=()=>{}}={}){
  const map=new Map();let total=0,seen=0;
  const check=()=>{checkSignal(signal);guard();};
  // One directory listing, then bounded concurrent lstat of its entries.
  // lstat bigint preserves inode and sub-millisecond mtime/ctime.
  async function walk(folder,base=''){
    check();
    let entries;
    try{
      const st=await lstat(folder);
      assert(st.isDirectory()&&!st.isSymbolicLink(),'SESSION_TREE_CHANGED');
      entries=await readdir(folder,{withFileTypes:true});
    }catch(e){if(live&&base&&volatile(e))return;throw e;}
    const dirs=[];
    await parallel(entries,statConcurrency,async entry=>{
      const rel=base?base+'/'+entry.name:entry.name;
      assert(validRel(rel),'SESSION_TREE_UNSUPPORTED');
      let s;
      try{s=await lstat(join(folder,entry.name),{bigint:true});}
      catch(e){if(live&&volatile(e))return;throw e;}
      assert(!s.isSymbolicLink(),'SESSION_TREE_UNSUPPORTED');
      assert(++seen<=MAX_FILES*2,'CHECKPOINT_TOO_LARGE');
      if(s.isDirectory()){dirs.push(rel);return;}
      assert(s.isFile()&&s.size<=BigInt(MAX_FILE),'SESSION_FILE_UNSUPPORTED');
      total+=Number(s.size);
      assert(map.size<MAX_FILES&&total<=MAX_BYTES,'CHECKPOINT_TOO_LARGE');
      map.set(rel,identity(s));
    },check);
    for(const rel of dirs)await walk(join(root,rel),rel);
  }
  await walk(root);
  // In the relaxed live pass a temporary missing creds file may be recovered under the gate.
  if(!live)assert(map.has('creds.json'),'CREDS_MISSING');
  return {map,total};
}
function dirMaker(){
  const pending=new Map();
  return path=>{
    if(!pending.has(path))pending.set(path,mkdir(path,{recursive:true,mode:0o700}));
    return pending.get(path);
  };
}
async function copyOne(src,dst,expected,signal,ensureDir){
  checkSignal(signal);
  const f=await open(src,constants.O_RDONLY|constants.O_NOFOLLOW);
  let created=false;
  try{
    const before=await f.stat({bigint:true});
    assert(before.isFile()&&same(before,expected),'SESSION_TREE_CHANGED');
    await ensureDir(dirname(dst));checkSignal(signal);
    // Most signal files are small; avoid a stream/pipeline per 4 KB file.
    if(before.size<=1024n*1024n){
      // Bounded read: never allocate based on a file that grew while we read.
      const bytes=Buffer.alloc(Number(before.size)+1);
      let len=0;
      while(len<bytes.length){
        checkSignal(signal);
        const {bytesRead}=await f.read(bytes,len,bytes.length-len,len);
        if(!bytesRead)break;len+=bytesRead;
      }
      assert(len===Number(before.size),'SESSION_TREE_CHANGED');
      const out=await open(dst,'wx',0o600);created=true;
      try{await out.writeFile(bytes.subarray(0,len));}finally{await out.close();}
    }else{
      const out=await open(dst,'wx',0o600);created=true;
      try{
        // Bounded read/write loop avoids holding a large file in RAM, and
        // avoids stream-close semantics depending on the Android runtime.
        const chunk=Buffer.allocUnsafe(65536);
        const size=Number(before.size);let pos=0;
        while(pos<size){
          checkSignal(signal);
          const {bytesRead}=await f.read(chunk,0,Math.min(chunk.length,size-pos),pos);
          assert(bytesRead>0,'SESSION_TREE_CHANGED');
          let written=0;
          while(written<bytesRead){
            checkSignal(signal);
            const {bytesWritten}=await out.write(chunk,written,bytesRead-written,pos+written);
            assert(bytesWritten>0,'SESSION_TREE_CHANGED');written+=bytesWritten;
          }
          pos+=bytesRead;
        }
        const st=await out.stat({bigint:true});assert(st.size===before.size,'SESSION_TREE_CHANGED');
      }finally{await out.close();}
    }
    const after=await f.stat({bigint:true}),pathStat=await lstat(src,{bigint:true});
    assert(same(before,after)&&same(before,pathStat),'SESSION_TREE_CHANGED');
    checkSignal(signal);
  }catch(e){
    if(created)await rm(dst,{force:true});
    throw e;
  }finally{await f.close();}
}
export async function prepareTree(root,base,signal,{guard=()=>{}}={}){
  const check=()=>{checkSignal(signal);guard();};
  const {map}=await inventory(root,signal,{live:true,guard});
  await mkdir(base,{mode:0o700});
  const saved=new Map(),ensureDir=dirMaker();
  await parallel([...map],copyConcurrency,async ([rel,meta])=>{
    try{
      await copyOne(join(root,rel),join(base,rel),meta,signal,ensureDir);
      saved.set(rel,meta);
    }catch(e){if(!volatile(e))throw e;}
  },check);
  return saved;
}
export async function reconcileTree(root,delta,saved,signal){
  const check=()=>checkSignal(signal);
  const first=await inventory(root,signal);
  const reused=new Set(),updated=[];
  for(const [rel,meta] of first.map){
    if(same(saved.get(rel),meta))reused.add(rel);
    else updated.push([rel,meta]);
  }
  await mkdir(delta,{mode:0o700});
  const ensureDir=dirMaker();
  await parallel(updated,copyConcurrency,([rel,meta])=>copyOne(join(root,rel),join(delta,rel),meta,signal,ensureDir),check);
  // Detect changes by writers outside the adapter; do not accept a partial inventory.
  const final=await inventory(root,signal);
  assert(first.map.size===final.map.size&&[...first.map].every(([rel,meta])=>same(meta,final.map.get(rel))),'SESSION_TREE_CHANGED');
  check();
  return {map:final.map,total:final.total,reused,updated:updated.map(([rel])=>rel)};
}
export async function assembleTree(base,delta,saved,plan,signal){
  const check=()=>checkSignal(signal);
  // No live session reads below. Delete staging entries that were removed or superseded.
  const obsolete=[...saved.keys()].filter(rel=>!plan.reused.has(rel));
  await parallel(obsolete,copyConcurrency,async rel=>{
    await rm(join(base,rel),{force:true});
  },check);
  // Drop empty old dirs as well, including dirs created by unstable pre-copy attempts.
  async function prune(dir){
    for(const entry of await readdir(dir,{withFileTypes:true})){
      check();
      if(entry.isDirectory()){
        const sub=join(dir,entry.name);await prune(sub);
        await rmdir(sub).catch(e=>{if(!['ENOTEMPTY','EEXIST','ENOENT'].includes(e.code))throw e;});
      }
    }
  }
  if(plan.updated.length||obsolete.length)await prune(base);
  const ensureDir=dirMaker();
  await parallel(plan.updated,copyConcurrency,async rel=>{
    const dest=join(base,rel);await ensureDir(dirname(dest));
    await rename(join(delta,rel),dest);
  },check);
  // Final validation is outside the hold and compares only private staging.
  const finished=await inventory(base,signal);
  assert(finished.map.size===plan.map.size&&finished.total===plan.total&&[...plan.map].every(([rel,meta])=>finished.map.get(rel)?.size===meta.size),'SESSION_TREE_CHANGED');
  return {files:plan.map.size,bytes:plan.total,preparedFiles:saved.size,reusedFiles:plan.reused.size,updatedFiles:plan.updated.length,removedFiles:[...saved.keys()].filter(rel=>!plan.map.has(rel)).length};
}
