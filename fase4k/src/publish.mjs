// Dependency-injected adapter for synthetic tests only. No fetch, endpoint,
// credentials, acquire, rebase, retry loop or production activation.
import {verifyStatement,attestMaintenance} from '../client/checkpoint.mjs';
import {frameId} from '../client/frames.mjs';
import {PROTOCOL,LIMITS,int} from '../coordinator/src/policy.mjs';
import {sameMeta} from './queue.mjs';
import {check} from './source.mjs';
export async function publishOne(q,remote,key,{beforeAck}={}){
  const c=q.config;
  check(c.mode==='synthetic','STAGE_NOT_PUBLISHABLE');
  check(!q.status().paused,'QUEUE_PAUSED');
  const p=q.pending();if(!p)return {status:'idle'};
  // Renewal proves exact instance, role and epoch; status alone omits instance.
  // No lease is acquired by this adapter. The coordinator rechecks on PUT.
  const l=await remote.lease('renew',{instance:c.instance,epoch:c.epoch});
  check(l?.ok===true&&l.granted===true&&l.owner===c.node&&l.instance===c.instance&&l.epoch===c.epoch&&l.protocol===PROTOCOL&&int(l.serverNow)&&l.expiresAt-l.serverNow>=15000,'LEASE_NOT_OWNED');
  const s=await remote.status();
  check(s?.ok===true&&s.protocol===PROTOCOL&&int(s.serverNow)&&s.serverNow>=l.serverNow&&l.expiresAt-s.serverNow>=15000,'CLOCK_UNCERTAIN');
  const h=s.head===null?null:verifyStatement(key,s.head);
  if(h?.id===p.id){
    check(sameMeta(h,p.x)&&p.attempts>0,'HEAD_CHANGED');
    const b=await remote.get(h.id,h.bytes);
    try{check(Buffer.isBuffer(b)&&b.length===h.bytes&&frameId(b)===h.id,'FRAME_HASH');}finally{b?.fill?.(0);}
    const after=await remote.status();check(sameMeta(after.head,h)&&after.serverNow>=s.serverNow,'HEAD_CHANGED');
    beforeAck?.();q.acknowledge({head:h,storageVerified:true});return {status:'reconciled',bytes:p.bytes};
  }
  check((h?.id??null)===p.x.expectedHead,'HEAD_CHANGED');
  if(h)check(sameMeta(h,q.confirmed()),'HEAD_CHANGED');
  check(p.x.capturedAt<=s.serverNow+LIMITS.earlySkew&&s.serverNow-p.x.capturedAt<=LIMITS.maxCaptureAge&&(!h||p.x.capturedAt>=h.capturedAt),'CAPTURE_TIME');
  const claim=q.claim(p.x,s.serverNow);
  if(claim.status!=='ready')return claim;
  try{
    const receipt=await remote.upload(claim.x,claim.body);
    check(receipt?.ok===true&&receipt.storageVerified===true&&sameMeta(verifyStatement(key,receipt.head),claim.x),'RECEIPT_MISMATCH');
    beforeAck?.();q.acknowledge(receipt);
    return {status:'published',bytes:p.bytes};
  }finally{claim.body.fill(0);}
}
export async function maintenanceEvidence(q,remote,key,job){
  check(q.config.mode==='synthetic','STAGE_NOT_PUBLISHABLE');
  return attestMaintenance({remote,key,node:q.config.node,job,assertQuiescent:()=>q.assertQuiescent()});
}
