import {openSync,closeSync,readFileSync,writeFileSync,fsyncSync,lstatSync,renameSync,unlinkSync,mkdirSync,readdirSync} from 'node:fs';
import {dirname,join} from 'node:path';
import {randomBytes,createHash} from 'node:crypto';
import {isPilotOrigin,PILOT_LIMITS} from '../../coordinator/src/pilot-policy.mjs';
const maxRecord=1024*1024, localBytes=64*1024*1024, localObjects=24;
const isHash=x=>typeof x==='string'&&/^[0-9a-f]{64}$/.test(x);
const digest=b=>createHash('sha256').update(b).digest('hex');
const check=(ok,code)=>{if(!ok)throw Error(code);};
function privatePath(path,dir=false,max=maxRecord){
  const s=lstatSync(path);
  if(s.isSymbolicLink()||(s.mode&0o077)!==0||(dir?!s.isDirectory():!s.isFile()||s.size>max))throw Error('PILOT_CHECKPOINT_PERMISSIONS');
  return s;
}
function syncDir(dir){const d=openSync(dir,'r');try{fsyncSync(d);}finally{closeSync(d);}}
function atomic(path,bytes,dir,max){
  try{privatePath(path,false,max);}catch(e){if(e.code!=='ENOENT')throw e;}
  const part=join(dir,'.part-'+randomBytes(12).toString('hex'));
  let fd;
  try{
    fd=openSync(part,'wx',0o600);writeFileSync(fd,bytes);fsyncSync(fd);closeSync(fd);fd=undefined;
    renameSync(part,path);syncDir(dir);
  }finally{if(fd!==undefined)closeSync(fd);try{unlinkSync(part);}catch(e){if(e.code!=='ENOENT')throw e;}}
}
export function checkpoint(file,origin){
  if(!isPilotOrigin(origin))throw Error('PILOT_HOST_REQUIRED');
  const dir=dirname(file),lock=join(dir,'run-4e.lock'),frames=join(dir,'frames-4e');
  privatePath(dir,true);
  let fd;
  try{fd=openSync(lock,'wx',0o600);}catch(e){if(e.code==='EEXIST')throw Error('PILOT_CHECKPOINT_LOCKED');throw e;}
  try{writeFileSync(fd,String(process.pid)+'\n');fsyncSync(fd);}catch(e){closeSync(fd);unlinkSync(lock);throw e;}
  closeSync(fd);
  try{
    try{mkdirSync(frames,{mode:0o700});}catch(e){if(e.code!=='EEXIST')throw e;}
    privatePath(frames,true);
  }catch(e){unlinkSync(lock);throw e;}
  let closed=false;
  function inventory(){
    const names=readdirSync(frames);let bytes=0;
    check(names.length<=localObjects,'SCALE_LOCAL_BUDGET');
    for(const n of names){
      check(/^(?:[a-f0-9]{64}\.dci|\.part-[a-f0-9]{24})$/.test(n),'SCALE_LOCAL_UNKNOWN_FILE');
      bytes+=privatePath(join(frames,n),false,PILOT_LIMITS.maxFrameBytes).size;
    }
    check(bytes<=localBytes,'SCALE_LOCAL_BUDGET');return {objects:names.length,bytes};
  }
  function framePath(id){check(isHash(id),'SCALE_LOCAL_FRAME_ID');return join(frames,id+'.dci');}
  function readFrame(ref){
    check(ref&&Object.keys(ref).length===2&&isHash(ref.id)&&Number.isSafeInteger(ref.bytes)&&ref.bytes>0&&ref.bytes<=PILOT_LIMITS.maxFrameBytes,'SCALE_LOCAL_FRAME_REF');
    const p=framePath(ref.id),s=privatePath(p,false,PILOT_LIMITS.maxFrameBytes);
    check(s.size===ref.bytes,'SCALE_LOCAL_FRAME_LENGTH');
    const b=readFileSync(p);check(digest(b)===ref.id,'SCALE_LOCAL_FRAME_HASH');return b;
  }
  function putFrame(encoded){
    check(typeof encoded==='string'&&encoded.length<=Math.ceil(PILOT_LIMITS.maxFrameBytes/3)*4,'SCALE_LOCAL_FRAME_LIMIT');
    const b=Buffer.from(encoded,'base64');check(b.length>0&&b.length<=PILOT_LIMITS.maxFrameBytes&&b.toString('base64')===encoded,'SCALE_LOCAL_FRAME_INVALID');
    const ref={id:digest(b),bytes:b.length},p=framePath(ref.id);
    try{readFrame(ref);return ref;}catch(e){if(e.code!=='ENOENT')throw e;}
    const used=inventory();check(used.objects<localObjects&&used.bytes+b.length<=localBytes,'SCALE_LOCAL_BUDGET');
    atomic(p,b,frames,PILOT_LIMITS.maxFrameBytes);return ref;
  }
  // Immutable content addressed ciphertext avoids rewriting/reduplicating a large
  // base on every checkpoint transition. Only small JSON metadata is replaced.
  function map(s,fn){
    const out={...s};
    if(s.source)out.source={...s.source,frames:s.source.frames.map(fn)};
    if(s.plan)out.plan={...s.plan,frames:s.plan.frames.map(f=>({...f,body:fn(f.body)}))};
    if(s.oracleProof)out.oracleProof={...s.oracleProof,frame:{...s.oracleProof.frame,body:fn(s.oracleProof.frame.body)}};
    return out;
  }
  function load(){
    check(!closed,'PILOT_CHECKPOINT_CLOSED');
    try{privatePath(file);}catch(e){if(e.code==='ENOENT')return null;throw e;}
    let s;try{s=JSON.parse(readFileSync(file,'utf8'));}catch{throw Error('PILOT_CHECKPOINT_INVALID');}
    check(s?.schema===1&&s.origin===origin&&s.storage==='frames-4e-v1','PILOT_CHECKPOINT_INVALID');
    inventory();
    const out=map(s,ref=>readFrame(ref).toString('base64'));delete out.storage;return out;
  }
  function save(s){
    check(!closed&&s?.schema===1&&s.origin===origin,'PILOT_CHECKPOINT_INVALID');
    // Reject an unsafe checkpoint path before creating any objects.
    try{privatePath(file);}catch(e){if(e.code!=='ENOENT')throw e;}
    const stored=map(s,putFrame);
    const bytes=Buffer.from(JSON.stringify({...stored,storage:'frames-4e-v1'}));
    check(bytes.length<=maxRecord,'PILOT_CHECKPOINT_LIMIT');
    atomic(file,bytes,dir,maxRecord);
  }
  return {load,save,inventory,close(){if(!closed){closed=true;unlinkSync(lock);}}};
}
