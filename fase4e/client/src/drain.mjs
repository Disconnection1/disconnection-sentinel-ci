import {frameId} from './frames.mjs';
import {requireOk} from './journal.mjs';
// Each retry reserves its backoff before any simulated remote operation.
// On an ambiguous outcome retry the same ciphertext, never regenerate it.
export async function drainOnce(q,remote,authority,{now=Date.now(),hook=()=>{}}={}){
  const c=q.claim(now);if(c.status!=='ready')return c;
  await hook('claimed',c);
  await remote.put(authority,c);await hook('uploaded',c);
  const b=await remote.get(c.id);
  requireOk(Buffer.isBuffer(b)&&frameId(b)===c.id&&b.equals(c.body),'READBACK_FAILED');
  await hook('verified',c);
  const r=await remote.publish(authority,c);
  await hook('published',c);
  requireOk(r?.id===c.id&&r?.seq===c.seq,'RECEIPT_MISMATCH');
  q.acknowledge(r,phase=>{if(phase==='beforeCommit')hook('beforeAckCommit',c);});
  await hook('acknowledged',c);
  return {status:'confirmed',seq:c.seq,id:c.id,attempts:c.attempts};
}
