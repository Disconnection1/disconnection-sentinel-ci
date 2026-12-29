import {openSync,closeSync,readFileSync,writeFileSync,fsyncSync,lstatSync,renameSync,unlinkSync} from 'node:fs';
import {dirname,join} from 'node:path';
import {randomBytes} from 'node:crypto';
import {isPilotOrigin} from '../../coordinator/src/pilot-policy.mjs';
const max=2*1024*1024;
function privatePath(path,dir=false){
  const s=lstatSync(path);
  if(s.isSymbolicLink()||(s.mode&0o077)!==0||(dir?!s.isDirectory():!s.isFile()||s.size>max))throw Error('PILOT_CHECKPOINT_PERMISSIONS');
}
export function checkpoint(file,origin){
  if(!isPilotOrigin(origin))throw Error('PILOT_HOST_REQUIRED');
  const dir=dirname(file),lock=join(dir,'run-fix1.lock');
  privatePath(dir,true);
  let fd;
  try{fd=openSync(lock,'wx',0o600);}catch(e){if(e.code==='EEXIST')throw Error('PILOT_CHECKPOINT_LOCKED');throw e;}
  try{writeFileSync(fd,String(process.pid)+'\n');fsyncSync(fd);}catch(e){closeSync(fd);unlinkSync(lock);throw e;}
  closeSync(fd);
  let closed=false;
  function load(){
    if(closed)throw Error('PILOT_CHECKPOINT_CLOSED');
    try{privatePath(file);}catch(e){if(e.code==='ENOENT')return null;throw e;}
    let s;try{s=JSON.parse(readFileSync(file,'utf8'));}catch{throw Error('PILOT_CHECKPOINT_INVALID');}
    if(s?.schema!==1||s.origin!==origin)throw Error('PILOT_CHECKPOINT_INVALID');
    return s;
  }
  function save(s){
    if(closed||s?.schema!==1||s.origin!==origin)throw Error('PILOT_CHECKPOINT_INVALID');
    const bytes=Buffer.from(JSON.stringify(s));
    if(bytes.length>max)throw Error('PILOT_CHECKPOINT_LIMIT');
    // Replace only our private regular file. Never follow a symbolic link.
    try{privatePath(file);}catch(e){if(e.code!=='ENOENT')throw e;}
    const part=join(dir,'.run-fix1-'+randomBytes(8).toString('hex')+'.part');
    let f;try{
      f=openSync(part,'wx',0o600);writeFileSync(f,bytes);fsyncSync(f);closeSync(f);f=undefined;
      renameSync(part,file);
      const d=openSync(dir,'r');try{fsyncSync(d);}finally{closeSync(d);}
    }finally{if(f!==undefined)closeSync(f);try{unlinkSync(part);}catch(e){if(e.code!=='ENOENT')throw e;}}
  }
  return {load,save,close(){if(!closed){closed=true;unlinkSync(lock);}}};
}
