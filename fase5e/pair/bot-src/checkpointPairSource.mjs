import {constants,lstatSync,realpathSync,openSync,readSync,closeSync} from 'node:fs';
import {join} from 'node:path';
export const MIB=1024*1024;
export const MAX_DB=16*MIB,MAX_WAL=64*MIB,MAX_RSS=256*MIB;
export const check=(ok,code)=>{if(!ok)throw Error(code);};
function plain(path,dir=false,missing='SOURCE_MISSING'){
  let s;try{s=lstatSync(path);}catch(e){if(e.code==='ENOENT')throw Error(missing);throw e;}
  check(!s.isSymbolicLink()&&(dir?s.isDirectory():s.isFile()),'SOURCE_PATH_INVALID');
  return s;
}
// Only this exact database beneath the authorized home. No settings imports,
// recursive scans, SQLite immutable mode, or reads of WhatsApp/session files.
export function sourceAt(home){
  const root=realpathSync(home),project=join(root,'DISCONNECTION'),data=join(project,'data'),file=join(data,'disconnection.db');
  plain(project,true);plain(data,true);
  const info=plain(file);
  check(info.size>=512&&info.size<=MAX_DB,'SOURCE_SIZE_LIMIT');
  const fd=openSync(file,constants.O_RDONLY|constants.O_NOFOLLOW);
  try{
    const h=Buffer.alloc(100);
    check(readSync(fd,h,0,h.length,0)===h.length&&h.subarray(0,16).equals(Buffer.from('SQLite format 3\0')),'SOURCE_NOT_SQLITE');
    // Never use immutable=1 on a live DB or checkpoint the original WAL.
    check(h[18]===2&&h[19]===2,'SOURCE_NOT_WAL');
  }finally{closeSync(fd);}
  const wal=plain(file+'-wal',false,'SOURCE_WAL_MISSING'),shm=plain(file+'-shm',false,'SOURCE_WAL_MISSING');
  check(wal.size<=MAX_WAL&&shm.size<=MAX_WAL,'SOURCE_WAL_LIMIT');
  return {file,dev:info.dev,ino:info.ino,bytes:info.size,walBytes:wal.size};
}
export const sameSource=(a,b)=>a.file===b.file&&a.dev===b.dev&&a.ino===b.ino;
