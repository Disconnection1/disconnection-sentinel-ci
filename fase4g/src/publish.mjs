// The 4G delivery deliberately cannot publish a queue containing real data.
// This function uses the same transport contract as the isolated 4E pilot,
// but the only runnable caller supplies a synthetic in-process transport.
import {check} from './source.mjs';
import {LIMITS} from './queue.mjs';
const fields=['epoch','generation','stream','seq','id','parent','expectedHead','bytes'];
const same=(h,x)=>!!h&&fields.every(k=>h[k]===x[k]);
export function limitedTransport(transport,max=80){
  check(typeof transport==='function'&&Number.isSafeInteger(max)&&max>0&&max<=80,'HTTP_LIMIT');
  let calls=0;
  return {transport:(...args)=>{check(calls<max,'HTTP_LIMIT');calls++;return transport(...args);},count:()=>calls};
}
export async function publishOne(q,remote,{now=Date.now(),hook=()=>{}}={}){
  // This is an explicit safety boundary, not a substitute for future deployment review.
  check(q.config.mode==='synthetic','REAL_UPLOAD_NOT_ENABLED');
  const p=q.pending();
  if(!p)return {status:'idle'};
  if(p.due>now)return {status:'backoff'};
  if(p.attempts>=LIMITS.attempts)throw Error('ATTEMPTS_EXHAUSTED');
  const a=q.config;
  const renew=async()=>{
    const r=await remote.lease('renew',{instance:a.instance,epoch:a.epoch});
    check(r.granted===true&&r.instance===a.instance&&r.epoch===a.epoch&&r.owner==='oracle','LEASE_NOT_OWNED');
  };
  const x={instance:a.instance,epoch:a.epoch,generation:a.generation,stream:a.stream,seq:p.seq,id:p.id,parent:p.parent,expectedHead:p.seq===0?a.expectedHead:p.parent,bytes:p.bytes};
  await renew();
  const h=(await remote.status()).head;
  check(h===null||typeof h?.id==='string','HEAD_INVALID');
  check(same(h,x)||(h?.id??null)===x.expectedHead,'HEAD_CHANGED');
  // Count the attempt durably before any write/readback. A lost receipt is
  // recovered from the same bytes; it is never a new ciphertext or sequence.
  const frame=q.claim(now);check(frame.status==='ready'&&frame.id===x.id,'QUEUE_RACE');
  try{
    await hook('claimed');
    if(!same(h,x)){
      await remote.upload(x,frame.body);
      await hook('uploaded');
    }else await hook('alreadyPublished');
    const b=await remote.get(x.id,x.bytes);
    try{check(b.equals(frame.body),'READBACK_FAILED');}finally{b.fill(0);}
    await hook('verified');
    check(same((await remote.status()).head,x),'HEAD_CHANGED');
    await renew();
    q.acknowledge(x);
    await hook('acknowledged');
    return {status:'confirmed',seq:x.seq};
  }finally{frame.body.fill(0);}
}
