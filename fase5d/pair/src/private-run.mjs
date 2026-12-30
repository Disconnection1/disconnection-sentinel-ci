import {mkdirSync,lstatSync,realpathSync,openSync,writeFileSync,fsyncSync,closeSync,readFileSync,unlinkSync,rmdirSync,readdirSync,statfsSync} from 'node:fs';
import {join} from 'node:path';
import {randomBytes} from 'node:crypto';
import {check} from './source.mjs';
const RUN=/^run-[a-f0-9]{24}$/,NAMES=new Set(['snapshot.db','snapshot.db-wal','snapshot.db-shm','snapshot.db-journal','child.pid']);
export function privateDir(path){
  const s=lstatSync(path);check(s.isDirectory()&&!s.isSymbolicLink()&&(s.mode&0o077)===0&&s.uid===process.getuid(),'PRIVATE_DIRECTORY_REQUIRED');
}
function rootAt(home){return join(realpathSync(home),'.sentinel-capture-4l1-fixture');}
function createRoot(home){
  const root=rootAt(home);
  try{mkdirSync(root,{mode:0o700});}catch(e){if(e.code!=='EEXIST')throw e;}
  privateDir(root);return root;
}
function readLock(lock){
  const s=lstatSync(lock);check(s.isFile()&&!s.isSymbolicLink()&&(s.mode&0o077)===0&&s.size<=256,'OBSERVER_LOCK_INVALID');
  let v;try{v=JSON.parse(readFileSync(lock,'utf8'));}catch{throw Error('OBSERVER_LOCK_INVALID');}
  check(Number.isSafeInteger(v?.pid)&&v.pid>0&&RUN.test(v.run),'OBSERVER_LOCK_INVALID');return v;
}
export function removeSnapshots(dir){
  privateDir(dir);
  const names=readdirSync(dir);check(names.every(n=>NAMES.has(n)),'TEMP_UNKNOWN_FILE');
  if(names.includes('child.pid')){
    const marker=join(dir,'child.pid'),s=lstatSync(marker);
    check(s.isFile()&&!s.isSymbolicLink()&&(s.mode&0o077)===0&&s.size<=32,'TEMP_PATH_INVALID');
    const raw=readFileSync(marker,'utf8');
    check(/^\d+\n?$/.test(raw)&&Number.isSafeInteger(Number(raw))&&Number(raw)>0,'TEMP_CHILD_PID_INVALID');
    try{process.kill(Number(raw),0);throw Error('CAPTURE_CHILD_STILL_RUNNING');}catch(e){if(e.code!=='ESRCH')throw e;}
  }
  for(const n of names){
    const path=join(dir,n),s=lstatSync(path);
    check(s.isFile()&&!s.isSymbolicLink(),'TEMP_PATH_INVALID');
    unlinkSync(path);
  }
}
export function createRun(home){
  const root=createRoot(home),lock=join(root,'lock'),run='run-'+randomBytes(12).toString('hex'),dir=join(root,run);
  const free=statfsSync(root,{bigint:true});check(free.bavail*free.bsize>=200n*1024n*1024n,'TEMP_SPACE_LOW');
  let fd;
  try{fd=openSync(lock,'wx',0o600);}catch(e){if(e.code==='EEXIST')throw Error('OBSERVER_LOCKED');throw e;}
  try{writeFileSync(fd,JSON.stringify({pid:process.pid,run}));fsyncSync(fd);mkdirSync(dir,{mode:0o700});}
  catch(e){try{unlinkSync(lock);}catch{}throw e;}finally{closeSync(fd);}
  let closed=false;
  return {dir,close(){
    if(closed)return;
    // If unexpected files or a new lock owner appear, fail closed: no recursive delete.
    const v=readLock(lock);check(v.pid===process.pid&&v.run===run,'OBSERVER_LOCK_CHANGED');
    removeSnapshots(dir);rmdirSync(dir);unlinkSync(lock);closed=true;
  }};
}
// Explicit maintenance only after a hard crash. Never deletes other directories,
// never removes a live lock, and never reads/deletes the source database.
export function cleanDeadRun(home){
  const root=rootAt(home);
  try{privateDir(root);}catch(e){if(e.code==='ENOENT')return false;throw e;}
  const lock=join(root,'lock');let v;try{v=readLock(lock);}catch(e){if(e.code==='ENOENT')return false;throw e;}
  try{process.kill(v.pid,0);throw Error('OBSERVER_STILL_RUNNING');}
  catch(e){if(e.code!=='ESRCH')throw e;}
  const dir=join(root,v.run);
  try{privateDir(dir);removeSnapshots(dir);rmdirSync(dir);}catch(e){if(e.code!=='ENOENT')throw e;}
  const again=readLock(lock);check(again.pid===v.pid&&again.run===v.run,'OBSERVER_LOCK_CHANGED');unlinkSync(lock);
  return true;
}
