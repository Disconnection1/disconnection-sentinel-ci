import {spawn} from 'node:child_process';
import {lstatSync,realpathSync,statfsSync} from 'node:fs';
import {mkdir} from 'node:fs/promises';
import {join,resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import {performance} from 'node:perf_hooks';
import {inventory,assert,checkSignal} from './checkpointTree.mjs';
import {sourceAt,sameSource} from './checkpointPairSource.mjs';
import {checkpointError} from './authGate.mjs';
const worker=fileURLToPath(new URL('./checkpointPairWorker.mjs',import.meta.url));
const MAX_FILES=30000,MAX_TOTAL=128*1024**2,MAX_FILE=16*1024**2;
export function checkBudget(plan){
  assert(plan.map.size<=MAX_FILES&&plan.total<=MAX_TOTAL&&[...plan.map.values()].every(x=>x.size<=BigInt(MAX_FILE)),'PAIR_SESSION_LIMIT');
}
export function checkSource({home,project,session}){
  assert(realpathSync(project)===join(realpathSync(home),'DISCONNECTION'),'PAIR_SOURCE_INVALID');
  const s=sourceAt(home);
  const configured=resolve(project,process.env.DB_FILE||'data/disconnection.db');
  assert(configured===s.file&&!s.file.startsWith(session+'/')&&!session.startsWith(s.file+'/'),'PAIR_SOURCE_INVALID');
  return s;
}
export async function preflightPair({home,project,session,root,signal,guard}){
  const free=statfsSync(root,{bigint:true});assert(free.bavail*free.bsize>=350n*1024n*1024n,'PAIR_SPACE_LOW');
  const source=checkSource({home,project,session});
  const p=await inventory(session,signal,{live:true,guard});checkBudget(p);return source;
}
function equal(a,b){return a&&b&&['dev','ino','size','mtimeNs','ctimeNs','mode'].every(k=>a[k]===b[k]);}
export async function verifyPinned(session,plan,signal){
  const final=await inventory(session,signal);checkBudget(final);
  assert(plan.map.size===final.map.size&&plan.total===final.total&&[...plan.map].every(([k,v])=>equal(v,final.map.get(k))),'SESSION_TREE_CHANGED');
  checkSignal(signal);
}
// Promise resolves/rejects ONLY after child exits. If gate aborts while native
// I/O is stuck, freeze releases auth writers independently; capture runtime
// keeps job and staging reserved until child really stops. Never kill bot.
export async function snapshotDuringGate({home,project,dir,source,signal,timeoutMs=2500,workerPath=worker}){
  checkSignal(signal);assert(sameSource(source,sourceAt(home)),'SOURCE_CHANGED');
  await mkdir(dir,{mode:0o700});checkSignal(signal);
  const startAt=Date.now(),start=performance.now();
  const result=await new Promise((res,rej)=>{
    const env={HOME:home,TMPDIR:dir,PATH:process.env.PATH??''};
    if(process.env.LD_LIBRARY_PATH)env.LD_LIBRARY_PATH=process.env.LD_LIBRARY_PATH;
    const child=spawn(process.execPath,[workerPath,home,project,dir,String(source.dev),String(source.ino)],{cwd:dir,env,stdio:['ignore','pipe','ignore']});
    let reason=null,chunks=[],n=0,done=false,timer;
    const cleanup=()=>{clearTimeout(timer);signal.removeEventListener('abort',abort);};
    const finish=(fn,value)=>{if(done)return;done=true;cleanup();fn(value);};
    function stop(code){if(reason||done)return;reason=code;try{child.kill('SIGKILL');}catch{}}
    const abort=()=>stop('ABORTED');
    timer=setTimeout(()=>stop('PAIR_DB_TIMEOUT'),timeoutMs);signal.addEventListener('abort',abort,{once:true});if(signal.aborted)abort();
    child.stdout.on('data',b=>{if((n+=b.length)>2048)stop('PAIR_DB_PROTOCOL');else chunks.push(b);});
    child.on('error',()=>{if(!child.pid)finish(rej,checkpointError('PAIR_DB_SPAWN'));else stop('PAIR_DB_FAILED');});
    child.on('close',code=>{
      if(reason)return finish(rej,checkpointError(reason));
      let v;try{v=JSON.parse(Buffer.concat(chunks).toString('utf8'));}catch{return finish(rej,checkpointError('PAIR_DB_PROTOCOL'));}
      if(code!==0||v.ok!==true)return finish(rej,checkpointError(/^[A-Z0-9_]{1,50}$/.test(v?.error??'')?v.error:'PAIR_DB_FAILED'));
      if(!Number.isSafeInteger(v.dbBytes)||v.dbBytes<512||v.dbBytes>16*1024**2||!Number.isSafeInteger(v.dbTables)||v.dbTables<1||!/^[a-f0-9]{64}$/.test(v.dbHash??''))return finish(rej,checkpointError('PAIR_DB_PROTOCOL'));
      finish(res,v);
    });
  });
  checkSignal(signal);assert(sameSource(source,sourceAt(home)),'SOURCE_CHANGED');
  const s=lstatSync(join(dir,'disconnection.db'));
  assert(s.isFile()&&!s.isSymbolicLink()&&s.uid===process.getuid()&&(s.mode&0o077)===0&&s.size===result.dbBytes,'PAIR_DB_PROTOCOL');
  const endAt=Date.now(),elapsed=Math.round(performance.now()-start);
  assert(endAt>=startAt&&Math.abs(endAt-startAt-elapsed)<=1000&&elapsed<=timeoutMs+500,'PAIR_CLOCK_UNCERTAIN');
  return {...result,snapshotStartAt:startAt,snapshotEndAt:endAt,dbMs:elapsed,sourceDev:String(source.dev),sourceIno:String(source.ino)};
}
