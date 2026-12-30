import {rmSync} from 'node:fs';
import {lstat,mkdir,realpath,mkdtemp,rename,rm,readdir,readFile,writeFile} from 'node:fs/promises';
import {join,resolve,relative,sep,isAbsolute} from 'node:path';
import {randomUUID} from 'node:crypto';
import {homedir} from 'node:os';
import {createAuthGate,checkpointError} from './authGate.mjs';
import {prepareTree,reconcileTree,assembleTree,assert,checkSignal} from './checkpointTree.mjs';
import {preflightPair,checkBudget,snapshotDuringGate,verifyPinned} from './checkpointPair.mjs';

const gate=createAuthGate({limitMs:8000});
const ROOT=resolve(import.meta.dirname,'..','..');
let source=null,serverPromise=null,capturing=false;
const HOME=homedir();
const conf=join(HOME,'.config/disconnection-sentinel');
const checkpointRoot=join(HOME,'.local/share/disconnection-sentinel/checkpoints');
const mailbox=join(conf,'auth-'+process.pid);
async function secureDir(p){
  await mkdir(p,{recursive:true,mode:0o700});
  const s=await lstat(p);
  assert(s.isDirectory()&&!s.isSymbolicLink()&&(s.mode&0o077)===0,'PRIVATE_DIR_REQUIRED');
  return realpath(p);
}
async function authorizedSource(path){
  const root=await realpath(ROOT),raw=resolve(root,path),s=await lstat(raw),p=await realpath(raw),rel=relative(root,p);
  assert(s.isDirectory()&&!s.isSymbolicLink()&&rel&&rel!=='..'&&!rel.startsWith('..'+sep)&&!isAbsolute(rel),'SESSION_PATH_UNSUPPORTED');
  assert(!['data','src','node_modules','.git'].includes(rel),'SESSION_PATH_UNSUPPORTED');
  return p;
}
async function capture({signal,paired=false}){
  if(capturing)throw checkpointError('CHECKPOINT_BUSY');
  const initial=gate.status();
  if(!source||!initial.online)throw checkpointError('SESSION_OFFLINE');
  if(initial.tainted)throw checkpointError('AUTH_WRITE_FAILED');
  capturing=true;
  let dir,target,job,success=false,prepareTimer,assembleTimer;
  const path=source;
  const guard=()=>{
    const current=gate.status();
    assert(source===path&&current.generation===initial.generation&&current.online&&!signal.aborted,'SESSION_CHANGED');
    assert(!current.tainted,'AUTH_WRITE_FAILED');
  };
  try{
    const started=performance.now();
    const root=await secureDir(checkpointRoot);
    dir=await mkdtemp(join(root,'pending-'));
    const base=join(dir,'base'),delta=join(dir,'delta'),dbstage=join(dir,'db');
    const prepareCtl=new AbortController();
    prepareTimer=setTimeout(()=>prepareCtl.abort(checkpointError('PREPARE_TIMEOUT')),180_000);
    prepareTimer.unref();
    const prepSignal=AbortSignal.any([signal,prepareCtl.signal]);
    const pairSource=paired?await preflightPair({home:HOME,project:ROOT,session:path,root,signal:prepSignal,guard}):null;
    const saved=await prepareTree(path,base,prepSignal,{guard});
    clearTimeout(prepareTimer);
    const prepareMs=Math.round(performance.now()-started);
    guard();
    // Only the reconciliation pass freezes writes; the full baseline was copied live.
    const result=await gate.freeze(s=>{
      job=(async()=>{
        const startAt=Date.now(),start=performance.now();
        const plan=await reconcileTree(path,delta,saved,s);
        if(!paired)return {plan};
        checkBudget(plan);checkSignal(s);
        const db=await snapshotDuringGate({home:HOME,project:ROOT,dir:dbstage,source:pairSource,signal:s});
        // Auth writes are still frozen. Validate the exact pinned session
        // roster again after DB backup, detecting changes outside the gate.
        await verifyPinned(path,plan,s);checkSignal(s);
        const afterAt=Date.now(),windowMs=Math.round(performance.now()-start);
        assert(startAt<=db.snapshotStartAt&&db.snapshotStartAt<=db.snapshotEndAt&&db.snapshotEndAt<=afterAt&&windowMs<=8000&&Math.abs(afterAt-startAt-windowMs)<=1000,'PAIR_CLOCK_UNCERTAIN');
        return {plan,pair:{startAt,snapshotStartAt:db.snapshotStartAt,snapshotEndAt:db.snapshotEndAt,afterAt,windowMs,dbMs:db.dbMs,dbBytes:db.dbBytes,dbHash:db.dbHash,dbTables:db.dbTables,sourceDev:db.sourceDev,sourceIno:db.sourceIno}};
      })();
      return job;
    },{signal});
    guard();
    const assembleCtl=new AbortController();
    assembleTimer=setTimeout(()=>assembleCtl.abort(checkpointError('ASSEMBLE_TIMEOUT')),60_000);
    assembleTimer.unref();
    const stats=await assembleTree(base,delta,saved,result.value.plan,AbortSignal.any([signal,assembleCtl.signal]));
    clearTimeout(assembleTimer);
    // Verify creds without printing or reopening live source.
    const cred=JSON.parse(await readFile(join(base,'creds.json'),'utf8'));
    assert(cred&&cred.noiseKey&&cred.signedIdentityKey&&cred.registered===true,'CREDS_NOT_REGISTERED');
    guard();
    const id=(paired?'pair-checkpoint-':'checkpoint-')+randomUUID();target=join(root,id);
    if(paired){
      const bundle=join(dir,'bundle');await mkdir(bundle,{mode:0o700});
      await rename(base,join(bundle,'session'));await rename(dbstage,join(bundle,'db'));
      await rename(bundle,target);
    }else await rename(base,target);
    guard();
    // The client claims by renaming the private snapshot, never by reading live auth.
    const timer=setTimeout(()=>void rm(target,{recursive:true,force:true}).catch(()=>{}),60_000);timer.unref();
    success=true;
    return {ok:true,version:paired?3:2,id,...stats,prepareMs,holdMs:result.holdMs,...(paired?result.value.pair:{})};
  }finally{
    clearTimeout(prepareTimer);clearTimeout(assembleTimer);
    const clean=async()=>{
      try{
        if(dir)await rm(dir,{recursive:true,force:true});
        if(!success&&target)await rm(target,{recursive:true,force:true});
      }finally{capturing=false;}
    };
    // On hold timeout, do not remove files until any in-flight copy has settled.
    // Respond immediately to the client; writers have already been released.
    if(!success&&job)void job.then(clean,clean).catch(()=>{capturing=false;});
    else await clean().catch(()=>{capturing=false;});
  }
}
const allowedErrors=new Set(['INVALID_REQUEST','PREPARE_TIMEOUT','ASSEMBLE_TIMEOUT','CHECKPOINT_BUSY','SESSION_OFFLINE','AUTH_WRITE_FAILED','SESSION_CHANGED','CHECKPOINT_TIMEOUT','CLIENT_GONE','ABORTED','PRIVATE_DIR_REQUIRED','SESSION_PATH_UNSUPPORTED','SESSION_TREE_CHANGED','SESSION_TREE_UNSUPPORTED','SESSION_FILE_UNSUPPORTED','CHECKPOINT_TOO_LARGE','CREDS_MISSING','CREDS_NOT_REGISTERED','PAIR_SOURCE_INVALID','PAIR_SESSION_LIMIT','PAIR_SPACE_LOW','PAIR_CLOCK_UNCERTAIN','PAIR_DB_TIMEOUT','PAIR_DB_BUSY','PAIR_DB_FAILED','PAIR_DB_PROTOCOL','PAIR_DB_SPAWN','COPY_INTEGRITY','COPY_FOREIGN_KEYS','COPY_SIZE','COPY_INVALID','SQLITE_EMPTY','SOURCE_CHANGED','SOURCE_SIZE_LIMIT','SOURCE_WAL_MISSING','SOURCE_WAL_LIMIT','SOURCE_PATH_INVALID','SOURCE_NOT_WAL','SOURCE_MISSING','SOURCE_NOT_SQLITE','PAIR_PRIVATE_DIR']);
async function serve(){
  await secureDir(conf);await secureDir(checkpointRoot);
  // Exclusive directory: do not consume requests from another process / old PID.
  await mkdir(mailbox,{mode:0o700});
  let busy=false;
  const poll=async()=>{
    if(busy)return;
    busy=true;
    try{
      const names=await readdir(mailbox);
      const requests=names.filter(x=>/^request-[0-9a-f-]{36}$/.test(x)).sort();
      for(const name of requests.slice(0,8)){
        const input=join(mailbox,name),id=name.slice(8);
        const reply=join(mailbox,'response-'+id),temp=reply+'.part';
        let result;
        try{
          const st=await lstat(input);
          assert(st.isFile()&&!st.isSymbolicLink()&&st.size===13&&(st.mode&0o077)===0,'INVALID_REQUEST');
          const command=await readFile(input,'utf8');
          assert(command==='CHECKPOINT 2\n'||command==='CHECKPOINT 3\n','INVALID_REQUEST');
          // Old requests can never trigger an auth capture.
          assert(Date.now()-st.mtimeMs>=-5000&&Date.now()-st.mtimeMs<30000,'INVALID_REQUEST');
          await rm(input);
          result=await capture({signal:new AbortController().signal,paired:command==='CHECKPOINT 3\n'});
        }catch(e){
          await rm(input,{force:true}).catch(()=>{});
          result={ok:false,error:allowedErrors.has(e?.code)?e.code:allowedErrors.has(e?.message)?e.message:'CHECKPOINT_FAILED'};
        }
        try{
          await writeFile(temp,JSON.stringify(result),{flag:'wx',mode:0o600});
          await rename(temp,reply);
          const expire=setTimeout(()=>void rm(reply,{force:true}).catch(()=>{}),60000);expire.unref();
        }catch{await rm(temp,{force:true}).catch(()=>{});}
      }
    }catch{}finally{busy=false;}
  };
  const timer=setInterval(()=>void poll(),500);timer.unref();
  process.once('exit',()=>{try{rmSync(mailbox,{recursive:true,force:true});}catch{}});
  console.log('SENTINEL CHECKPOINT V2: canal privado incremental preparado. V3 PAR SQLITE disponible (4L.1).');
}
function ensureServer(){
  if(!serverPromise)serverPromise=serve().catch(()=>{serverPromise=null;console.warn('SENTINEL CHECKPOINT: canal local no disponible.');});
}
export function invalidateCheckpointSession(){gate.invalidate();source=null;}
export async function loadCheckpointSession({sessionDir,load}){
  const gen=gate.begin();source=null;
  const auth=await load();
  let candidate=null;
  try{candidate=await authorizedSource(sessionDir);}
  catch{console.warn('SENTINEL CHECKPOINT: carpeta de sesión no autorizada.');}
  if(gate.status().generation!==gen)return gate.wrap(auth,gen);
  source=candidate;
  try{
    const wrapped=gate.wrap(auth,gen);
    if(source)ensureServer();
    return wrapped;
  }catch{
    // Preserve the bot's operation when the adapter changes, but never publish an unguarded checkpoint.
    source=null;gate.invalidate();
    console.warn('SENTINEL CHECKPOINT: API de autenticación incompatible.');
    return {...auth,checkpointConnection:()=>{}};
  }
}
