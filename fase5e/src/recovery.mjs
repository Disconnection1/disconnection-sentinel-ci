import {readFile,writeFile,mkdir,rm} from 'node:fs/promises';
import {join} from 'node:path';
import {setTimeout as delay} from 'node:timers/promises';
import {check,hash,verifyManifest} from '../pair/src/common.mjs';
import {writeArchive,extractArchive} from '../pair/src/archive.mjs';
import {restoreVerified,signFrame} from '../pair/client/checkpoint.mjs';
import {full,newStream} from '../pair/client/frames.mjs';
import {archiveKey,databaseKey,signedDescriptor,verifyDescriptor,publicKey,digest,CHUNK,MAX,AGE} from './descriptor.mjs';
export const accept=r=>{check(r?.ok===true,r?.error??'REQUEST_REJECTED');return r;};
export async function preparePair({fixture,master,grant,remote,call}){
 // The exact same coordinated DB capture feeds the independently verifiable DB chain.
 const m=verifyManifest(master,await fixture.pair({role:grant.owner,master}));
 const raw=await readFile(join(fixture.stage,'db/disconnection.db'));
 const k=databaseKey(master),key=archiveKey(master),archive=join(fixture.home,'transport.dcl');
 try{
  const before=await remote.status(),stream=newStream(),b=full(raw,k,{stream,epoch:grant.epoch});
  check(hash(raw)===m.dbHash,'DB_HASH');
  const x=signFrame(k,b,{instance:grant.instance,epoch:grant.epoch,generation:(before.head?.generation??0)+1,stream,seq:0,parent:null,expectedHead:before.head?.id??null,capturedAt:m.afterAt});
  await remote.upload(x,b);
  const clock=await remote.status();const future=x.capturedAt-clock.serverNow;check(future<=3000,'HOST_CLOCK_OR_NETWORK');if(future>0)await delay(future+100);
  const verified=await restoreVerified({remote,key:k,expectedHead:x.id});
  check(verified.dbHash===m.dbHash&&verified.tables===m.dbTables&&verified.freshness==='claimed-fresh','DB_PAIR_MISMATCH');
  await writeArchive(fixture.stage,m,key,archive);
  const bytes=await readFile(archive);check(bytes.length<=MAX,'PAIR_LIMIT');
  const chunks=[];for(let i=0;i<bytes.length;i+=CHUNK){const b=bytes.subarray(i,i+CHUNK);chunks.push({id:digest(b),bytes:b.length});}
  const previous=accept(await call('status')).head;
  const d=signedDescriptor(master,{pairId:m.pairId,node:grant.owner,instance:grant.instance,epoch:grant.epoch,previous,dbHead:x.id,dbHash:m.dbHash,tables:m.dbTables,sessionFiles:m.sessionFiles,startAt:m.startAt,afterAt:m.afterAt,bytes:bytes.length,archiveHash:digest(bytes),chunks});
  const id=verifyDescriptor(d,publicKey(master));return {id,d,bytes};
 }finally{raw.fill(0);k.fill(0);key.fill(0);}
}
export async function restorePair({master,grant,remote,call,dir,onRestore}){
 const {head,dbHead,maxAgeMs=AGE,emergency=false}=grant.recovery??{};check(emergency===false&&maxAgeMs===AGE,'RECOVERY_POLICY');check(head&&dbHead,'RECOVERY_REQUIRED');
 const auth={instance:grant.instance,epoch:grant.epoch,head};
 const d=accept(await call('descriptor',auth)).descriptor;
 check(verifyDescriptor(d,publicKey(master))===head&&d.dbHead===dbHead&&d.epoch===grant.epoch-1,'RECOVERY_PIN');
 const dbKey=databaseKey(master),key=archiveKey(master);
 await mkdir(dir,{mode:0o700});const path=join(dir,'download.dcl');
 try{
  const chunks=[];for(const [index,c] of d.chunks.entries()){const b=accept(await call('chunk',{...auth,index})).bytes;check(Buffer.isBuffer(b)&&b.length===c.bytes&&digest(b)===c.id,'CHUNK_HASH');chunks.push(b);}
  const b=Buffer.concat(chunks);check(b.length===d.bytes&&digest(b)===d.archiveHash,'ARCHIVE_HASH');
  await writeFile(path,b,{flag:'wx',mode:0o600});
  const output=join(dir,'isolated');await mkdir(output,{mode:0o700});
  const m=verifyManifest(master,await extractArchive(path,key,output));
  check(m.pairId===d.pairId&&m.node===d.node&&m.dbHash===d.dbHash&&m.dbTables===d.tables&&m.sessionFiles===d.sessionFiles&&m.startAt===d.startAt&&m.afterAt===d.afterAt,'PAIR_MANIFEST_MISMATCH');
  const db=await restoreVerified({remote,key:dbKey,expectedHead:dbHead});
  const recovered=await readFile(join(output,'db/disconnection.db'));
  try{check(db.dbHash===d.dbHash&&hash(recovered)===db.dbHash&&db.tables===d.tables&&db.epoch===d.epoch&&db.captureAgeMs>=0&&db.captureAgeMs<=maxAgeMs,'DB_PAIR_MISMATCH');}finally{recovered.fill(0);}
  if(onRestore)await onRestore(output,m);
  accept(await call('ready',{...auth,dbHead,dbHash:db.dbHash,archiveHash:d.archiveHash}));
  return {dbHash:db.dbHash,tables:db.tables,sessionFiles:m.sessionFiles,bytes:d.bytes,head,captureAgeMs:db.captureAgeMs,emergency,botStartAuthorized:false};
 }finally{dbKey.fill(0);key.fill(0);await rm(dir,{recursive:true,force:true});}
}
