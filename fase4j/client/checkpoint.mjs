import {proofStatement,validAttestation} from '../coordinator/src/maintenance-policy.mjs';
import {createHash,createPrivateKey,createPublicKey,hkdfSync,sign,verify} from 'node:crypto';
import {frameId,apply} from './frames.mjs';
import {inspect} from './snapshot.mjs';
import {PROTOCOL,LIMITS,hash,int,validFrame,statement,metaFields} from '../coordinator/src/policy.mjs';
const assert=(v,c)=>{if(!v)throw Error(c);};
export function keyId(key){assert(Buffer.isBuffer(key)&&key.length===32,'KEY_INVALID');return createHash('sha256').update('DISCONNECTION_SENTINEL_4H_KEY_ID\0').update(key).digest('hex');}
function signingKey(key){
  keyId(key);
  const seed=Buffer.from(hkdfSync('sha256',key,Buffer.from(PROTOCOL),Buffer.from('checkpoint-ed25519-v1'),32));
  const der=Buffer.concat([Buffer.from('302e020100300506032b657004220420','hex'),seed]);
  try{return createPrivateKey({key:der,format:'der',type:'pkcs8'});}finally{seed.fill(0);der.fill(0);}
}
export function publicKeyHex(key){
  const der=createPublicKey(signingKey(key)).export({format:'der',type:'spki'});
  assert(der.length===44&&der.subarray(0,12).toString('hex')==='302a300506032b6570032100','PUBLIC_KEY_INVALID');
  return der.subarray(12).toString('hex');
}
function signature(key,x){return sign(null,Buffer.from(statement(x)),signingKey(key)).toString('hex');}
export function signFrame(key,frame,meta){
  assert(Buffer.isBuffer(frame)&&frame.length<=LIMITS.frame,'FRAME_LIMIT');
  const x={...meta,id:frameId(frame),bytes:frame.length,kind:'db-only',keyId:keyId(key),proof:'0'.repeat(128)};
  assert(validFrame(x),'FRAME_INVALID');x.proof=signature(key,x);return x;
}
function bare(x){return Object.fromEntries(metaFields.map(k=>[k,x?.[k]]));}
export function verifyStatement(key,value){
  const x=bare(value);assert(validFrame(x)&&x.keyId===keyId(key),'CHECKPOINT_INVALID');
  assert(verify(null,Buffer.from(statement(x)),createPublicKey(signingKey(key)),Buffer.from(x.proof,'hex')),'CHECKPOINT_AUTH');return x;
}
const same=(a,b)=>metaFields.every(k=>a?.[k]===b?.[k]);
export async function restoreVerified({remote,key,expectedHead,target='current'}){
  assert(hash(expectedHead)&&['current','previous'].includes(target),'HEAD_INVALID');
  const pick=r=>target==='current'?r.head:r.previousHead;
  const before=await remote.status(),pin=pick(before);
  assert(pin?.id===expectedHead&&int(before.serverNow),'HEAD_CHANGED');
  const m=await remote.manifest(expectedHead);
  assert(m.head?.id===expectedHead&&same(m.head,pin)&&m.current===(target==='current')&&Array.isArray(m.frames)&&m.frames.length===pin.seq+1&&m.frames.length<=LIMITS.sequence+1,'MANIFEST_INVALID');
  let state=null,total=0,last=null;
  try{
    for(const [i,v] of m.frames.entries()){
      const x=verifyStatement(key,v);
      assert(x.seq===i&&x.generation===pin.generation&&x.epoch===pin.epoch&&x.stream===pin.stream&&x.parent===(last?.id??null)&&(!last||x.expectedHead===last.id&&x.capturedAt>=last.capturedAt),'CHAIN_MISMATCH');
      total+=x.bytes;assert(total<=LIMITS.chain,'CHAIN_BUDGET');
      const b=await remote.get(x.id,x.bytes);assert(Buffer.isBuffer(b)&&b.length===x.bytes&&frameId(b)===x.id,'FRAME_HASH');
      const result=apply(state,b,key,{stream:pin.stream,epoch:pin.epoch,baseId:m.frames[0].id});
      assert(!result.duplicate&&result.state.meta.seq===i,'CHAIN_MISMATCH');state?.db.fill(0);state=result.state;last=x;
    }
    assert(state?.id===expectedHead&&same(last,pin),'HEAD_MISMATCH');
    const info=await inspect(state.db,db=>{
      const r=db.prepare('PRAGMA integrity_check(1)').all();assert(r.length===1&&r[0].integrity_check==='ok','SQLITE_INTEGRITY');
      assert(!db.prepare('PRAGMA foreign_key_check').get(),'SQLITE_FOREIGN_KEYS');return true;
    });
    const after=await remote.status();assert(same(pick(after),pin)&&int(after.serverNow)&&after.serverNow>=before.serverNow,'HEAD_CHANGED');
    const age=after.serverNow-last.capturedAt;
    // This is authenticated writer metadata, not a hardware-attested capture
    // clock or proof of a matching WhatsApp session. Never authorizes bot start.
    const freshness=target==='current'&&age>=0&&age<=LIMITS.freshAge?'claimed-fresh':'not-fresh';
    return {head:state.id,generation:last.generation,epoch:last.epoch,tables:info.tables,dbHash:state.meta.target,bytes:state.db.length,captureAgeMs:age,checkedAt:after.serverNow,freshness,botStartAuthorized:false,sessionIncluded:false};
  }finally{state?.db.fill(0);}
}

// Explicit caller adapter must prove queue drained and paused. 4J invokes
// this only against synthetic queues; real durable queue integration remains pending.
export async function attestMaintenance({remote,key,node,job,assertQuiescent}){
  assert(typeof assertQuiescent==='function'&&await assertQuiescent()===true,'QUEUE_NOT_QUIESCENT');
  assert(job?.serverLocked===true,'GC_NOT_ACTIVE');
  const current=await restoreVerified({remote,key,expectedHead:job.head,target:'current'});
  const previous=await restoreVerified({remote,key,expectedHead:job.previous,target:'previous'});
  assert(await assertQuiescent()===true,'QUEUE_NOT_QUIESCENT');
  const x={job:job.job,node,head:job.head,previous:job.previous,currentHash:current.dbHash,previousHash:previous.dbHash,checkedAt:Math.min(current.checkedAt,previous.checkedAt),pending:0,paused:true,keyId:keyId(key),proof:'0'.repeat(128)};
  assert(validAttestation(x),'ATTESTATION_INVALID');
  x.proof=sign(null,Buffer.from(proofStatement(x)),signingKey(key)).toString('hex');return x;
}
