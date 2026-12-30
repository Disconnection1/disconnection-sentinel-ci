import {lstat,open} from 'node:fs/promises';
import {constants} from 'node:fs';
import {join} from 'node:path';
import {randomUUID} from 'node:crypto';
import {performance} from 'node:perf_hooks';
import {sourceAt,sameSource} from './source.mjs';
import {check,hash,signManifest,verifyManifest,encryptionKey} from './common.mjs';
import {checkDb,inventorySession} from './snapshot.mjs';
import {claimCheckpoint,assertProcess} from './checkpoint-client.mjs';
import {writeArchive,extractArchive,publishArchive} from './archive.mjs';

// The server v3 takes the SQLite backup INSIDE the auth gate, after
// reconciliation of the session and before an additional inventory check.
// No data_version check across long preparatory copying. Online backup
// handles concurrent SQLite writers; auth persisted files remain pinned.
export async function capturePair({home,source,identity,role,master,stage,signal,
  claim=claimCheckpoint,guardProcess=assertProcess,waitMs=265000}){
  check(Number.isSafeInteger(waitMs)&&waitMs>0&&waitMs<=265000,'PAIR_WINDOW_INVALID');
  const deadline=performance.now()+waitMs,ctl=AbortSignal.timeout(waitMs),combined=signal?AbortSignal.any([signal,ctl]):ctl;
  const guard=()=>{check(!combined.aborted&&performance.now()<=deadline,'PAIR_TIMEOUT');guardProcess(identity);check(sameSource(sourceAt(home),source),'SOURCE_CHANGED');};
  guard();const cap=await claim({home,identity,stage,signal:combined,deadline});guard();
  check(cap.sourceDev===String(source.dev)&&cap.sourceIno===String(source.ino),'SOURCE_CHANGED');
  check(cap.afterAt<=Date.now()+1000&&Date.now()-cap.afterAt<=120000,'PAIR_CLOCK_UNCERTAIN');
  const file=join(stage,'db/disconnection.db'),f=await open(file,constants.O_RDONLY|constants.O_NOFOLLOW|constants.O_NONBLOCK);
  let dbHash,dbBytes,b;
  try{
    const s=await f.stat();check(s.isFile()&&s.nlink===1&&(s.mode&0o077)===0&&s.uid===process.getuid()&&s.size===cap.dbBytes&&s.size<=16*1024**2,'COPY_INVALID');
    b=Buffer.alloc(s.size+1);let n=0;while(n<b.length){const r=await f.read(b,n,b.length-n,n);if(!r.bytesRead)break;n+=r.bytesRead;}
    check(n===s.size&&b[18]===1&&b[19]===1,'COPY_INVALID');dbBytes=n;dbHash=hash(b.subarray(0,n));
    const a=await f.stat(),p=await lstat(file);check(a.dev===s.dev&&a.ino===s.ino&&a.mtimeMs===s.mtimeMs&&a.ctimeMs===s.ctimeMs&&p.dev===s.dev&&p.ino===s.ino,'COPY_CHANGED');
    check(dbHash===cap.dbHash,'PAIR_DB_HASH');
  }finally{b?.fill(0);await f.close();}
  const dbTables=checkDb(file);check(dbTables===cap.dbTables,'PAIR_DB_TABLES');
  const auth=await inventorySession(join(stage,'session'));
  check(auth.files.length===cap.files&&auth.bytes===cap.bytes,'CHECKPOINT_COUNT_MISMATCH');
  check(!signal?.aborted,'PAIR_ABORTED');
  return signManifest(master,{format:2,kind:'full',session:'coordinated-v3-auth-gate',pairId:randomUUID(),node:role,
    startAt:cap.startAt,snapshotStartAt:cap.snapshotStartAt,snapshotEndAt:cap.snapshotEndAt,afterAt:cap.afterAt,windowMs:cap.windowMs,holdMs:cap.holdMs,dbMs:cap.dbMs,dbTables,dbHash,
    sessionFiles:auth.files.length,jsonFiles:auth.jsonFiles,auxFiles:auth.auxFiles,sessionBytes:auth.bytes,totalBytes:dbBytes+auth.bytes,
    files:[{path:'db/disconnection.db',bytes:dbBytes,sha256:dbHash},...auth.files]});
}
export async function verifyPair(file,master,output){
  const key=encryptionKey(master);
  try{
    const m=verifyManifest(master,await extractArchive(file,key,null));
    if(output){const n=verifyManifest(master,await extractArchive(file,key,output));check(n.pairId===m.pairId&&n.proof===m.proof,'PAIR_CHANGED');}
    return m;
  }finally{key.fill(0);}
}
export async function sealPair(stage,manifest,master,part,final,output,{signal}={}){
  const key=encryptionKey(master);
  try{
    verifyManifest(master,manifest);check(!signal?.aborted,'PAIR_ABORTED');
    await writeArchive(stage,manifest,key,part);
    const observed=await verifyPair(part,master,output);check(observed.proof===manifest.proof&&observed.pairId===manifest.pairId,'PAIR_CHANGED');
    check(!signal?.aborted,'PAIR_ABORTED');await publishArchive(part,final);return observed;
  }finally{key.fill(0);}
}
export function inspectEvidence(m,now=Date.now()){
  return {captureAgeUpperMs:now>=m.startAt?now-m.startAt:null,localPairVerified:true,
    authPersistedWindow:true,crossStoreAtomic:false,sessionUsabilityProven:false,remoteFreshnessProven:false,botStartAuthorized:false};
}
