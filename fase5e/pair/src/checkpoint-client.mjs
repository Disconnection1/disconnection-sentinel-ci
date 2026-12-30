import {constants} from 'node:fs';
import {lstat,realpath,open,rename,writeFile,rm} from 'node:fs/promises';
import {readFileSync,realpathSync} from 'node:fs';
import {join} from 'node:path';
import {randomUUID} from 'node:crypto';
import {performance} from 'node:perf_hooks';
import {setTimeout as sleep} from 'node:timers/promises';
import {check,MAX_FILES,MAX_SESSION} from './common.mjs';
const idPattern=/^pair-checkpoint-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
export function processIdentity(pid,project){
  check(/^[1-9][0-9]{0,9}$/.test(String(pid))&&Number(pid)!==process.pid,'PID_INVALID');
  try{
    const root=realpathSync('/proc/'+pid+'/cwd');
    const raw=readFileSync('/proc/'+pid+'/stat','utf8'),end=raw.lastIndexOf(')'),f=raw.slice(end+2).split(/\s+/);
    check(root===project&&end>0&&f[0]!=='Z'&&/^\d+$/.test(f[19]),'BOT_PROCESS_INVALID');
    return {pid:String(pid),root,start:f[19]};
  }catch{throw Error('BOT_PROCESS_UNVERIFIED');}
}
export function assertProcess(identity){
  const p=processIdentity(identity.pid,identity.root);check(p.start===identity.start,'BOT_PROCESS_CHANGED');
}
async function privateDir(p){
  let s;try{s=await lstat(p);}catch{throw Error('CHECKPOINT_CHANNEL_MISSING');}
  check(s.isDirectory()&&!s.isSymbolicLink()&&(s.mode&0o077)===0&&s.uid===process.getuid(),'CHECKPOINT_PATH_INVALID');
  check(await realpath(p)===p,'CHECKPOINT_PATH_INVALID');return p;
}
async function readReply(path){
  let f;try{f=await open(path,constants.O_RDONLY|constants.O_NOFOLLOW|constants.O_NONBLOCK);}catch(e){if(e.code==='ENOENT')return null;throw e;}
  try{
    const s=await f.stat();check(s.isFile()&&s.nlink===1&&(s.mode&0o077)===0&&s.uid===process.getuid()&&s.size>0&&s.size<=4096,'CHECKPOINT_REPLY_INVALID');
    const b=Buffer.alloc(s.size+1);let n=0;
    while(n<b.length){const r=await f.read(b,n,b.length-n,n);if(!r.bytesRead)break;n+=r.bytesRead;}
    check(n===s.size,'CHECKPOINT_REPLY_INVALID');try{return JSON.parse(b.subarray(0,n).toString('utf8'));}catch{throw Error('CHECKPOINT_REPLY_INVALID');}
  }finally{await f.close();}
}
export function validateReply(r){
  if(r?.ok!==true)throw Error(/^[A-Z_]{1,40}$/.test(r?.error??'')?r.error:'CHECKPOINT_REJECTED');
  const nums=['files','bytes','holdMs','preparedFiles','reusedFiles','updatedFiles','removedFiles','prepareMs'];
  check(r.version===3&&idPattern.test(r.id)&&nums.every(k=>Number.isSafeInteger(r[k])&&r[k]>=0)&&
    r.files>0&&r.files<MAX_FILES&&r.bytes>0&&r.bytes<=MAX_SESSION&&r.holdMs<=8000&&r.preparedFiles<=100000&&
    r.reusedFiles+r.updatedFiles===r.files&&r.reusedFiles<=r.preparedFiles&&r.removedFiles<=r.preparedFiles-r.reusedFiles,'CHECKPOINT_REPLY_INVALID');
  const more=['startAt','snapshotStartAt','snapshotEndAt','afterAt','windowMs','dbMs','dbBytes','dbTables'];
  check(more.every(k=>Number.isSafeInteger(r[k])&&r[k]>=0)&&r.startAt<=r.snapshotStartAt&&r.snapshotStartAt<=r.snapshotEndAt&&r.snapshotEndAt<=r.afterAt&&r.windowMs<=8000&&r.windowMs<=r.holdMs+100&&r.dbMs<=3000&&r.dbMs<=r.windowMs&&Math.abs(r.afterAt-r.startAt-r.windowMs)<=1000&&Math.abs(r.snapshotEndAt-r.snapshotStartAt-r.dbMs)<=1000&&r.dbBytes>=512&&r.dbBytes<=16*1024**2&&r.dbTables>0&&/^[a-f0-9]{64}$/.test(r.dbHash??'')&&/^\d+$/.test(r.sourceDev??'')&&/^\d+$/.test(r.sourceIno??''),'CHECKPOINT_REPLY_INVALID');
  return {id:r.id,...Object.fromEntries([...nums,...more].map(k=>[k,r[k]])),dbHash:r.dbHash,sourceDev:r.sourceDev,sourceIno:r.sourceIno};
}
// Talks to additive v3 command of the v2 local mailbox. Never imports settings,
// starts PM2, invokes WhatsApp, reads the live auth tree, or kills the bot.
export async function claimCheckpoint({home,identity,stage,signal,deadline=performance.now()+265000}){
  assertProcess(identity);
  const conf=await privateDir(join(home,'.config/disconnection-sentinel'));
  const channel=await privateDir(join(conf,'auth-'+identity.pid));
  const root=await privateDir(join(home,'.local/share/disconnection-sentinel/checkpoints'));
  const id=randomUUID(),request=join(channel,'request-'+id),temp=request+'.part',reply=join(channel,'response-'+id);
  const active=()=>{check(!signal?.aborted&&performance.now()<deadline,'PAIR_TIMEOUT');assertProcess(identity);};
  try{
    active();await writeFile(temp,'CHECKPOINT 3\n',{flag:'wx',mode:0o600});await rename(temp,request);
    while(true){
      active();const r=await readReply(reply);
      if(r){
        const v=validateReply(r),from=join(root,v.id),target=stage;
        await privateDir(from);active();
        await privateDir(join(from,'session'));await privateDir(join(from,'db'));
        const dest=await lstat(target).catch(e=>{if(e.code==='ENOENT')return null;throw e;});check(!dest,'SESSION_ALREADY_STAGED');
        await rename(from,target);active();return v;
      }
      try{await sleep(150,undefined,{signal});}catch{throw Error('PAIR_TIMEOUT');}
    }
  }finally{for(const p of [temp,request,reply])await rm(p,{force:true}).catch(()=>{});}
}
