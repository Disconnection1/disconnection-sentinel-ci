// Pure synchronous state transitions. Every mutation runs inside ONE DO SQL
// transaction. No R2 I/O or asynchronous verification inside the transaction.
import {initial,transition} from './lease.mjs';
import {check,role,uuid,pub,int,fields,hash,AGE,BUDGET,hex} from './protocol.mjs';
const slots={primary:'oracle',standby:'termux',replacement:'oracle'};
export const newState=()=>({lease:initial(),fence:null,lastStop:null,ready:false,running:null,roster:{},probes:{},retired:[],handoff:null,db:null,head:null,pairs:{},objects:{},now:0,counts:{rpc:0,puts:0,gets:0,objects:0,bytes:0}});
export const reply=body=>({ok:true,botStartAuthorized:false,...body});
const owner=(s,n,x,t)=>s.lease.node===n&&s.lease.instance===x.instance&&s.lease.epoch===x.epoch&&t<s.lease.expiresAt&&s.fence?.instance===x.instance;
const writer=(s,n,x,t)=>owner(s,n,x,t)&&s.ready&&s.running===x.instance&&!s.handoff;
const andFresh=(d,t)=>d.afterAt<=t&&t-d.startAt<=AGE;
const match=(s,d)=>s.db?.id===d.dbHead&&s.db.epoch===d.epoch&&s.db.instance===d.instance;
const exact=(a,b)=>JSON.stringify(a)===JSON.stringify(b);
const row=(s,id)=>Object.hasOwn(s.objects,id)?s.objects[id]:null;
function enroll(s,n,x){
 check(fields(x,['slot','instance','publicKey'])&&Object.hasOwn(slots,x.slot)&&slots[x.slot]===n&&uuid(x.instance)&&pub(x.publicKey),'ENROLLMENT_INVALID');
 const r=s.roster[x.slot];if(r){check(exact(r,x),'ENROLLMENT_LOCKED');return reply({duplicate:true});}
 check(s.lease.epoch===0&&!Object.values(s.roster).some(v=>v.instance===x.instance||v.publicKey===x.publicKey),'ENROLLMENT_LOCKED');
 s.roster[x.slot]=x;return reply({});
}
const registered=(s,n,i)=>Object.values(s.roster).find(v=>v.instance===i&&slots[v.slot]===n);
function reserveObject(s,id,bytes,kind,head,instance){
 const o=row(s,id);
 if(o){check(o.bytes===bytes&&o.kind===kind&&o.head===head&&o.instance===instance,'OBJECT_CONFLICT');return o;}
 check(s.counts.objects+1<=BUDGET.objects&&s.counts.bytes+bytes<=BUDGET.bytes,'STORAGE_BUDGET');
 s.counts.objects++;s.counts.bytes+=bytes;return s.objects[id]={id,bytes,kind,head,instance,confirmed:false,attempts:0};
}
export function mutate(s,n,a,x,t,proof=null){
 check(role(n)&&int(t)&&t>=s.now,'CLOCK_OR_ROLE');s.now=t;
 if(a==='status'){check(fields(x,[]),'FIELDS');return reply({owner:s.lease.node&&t<s.lease.expiresAt?s.lease.node:null,epoch:s.lease.epoch,expiresAt:s.lease.node&&t<s.lease.expiresAt?s.lease.expiresAt:null,serverNow:t,stopRequired:!!s.fence,head:s.head,dbHead:s.db?.id??null,ready:s.ready,running:s.running,roster:Object.fromEntries(Object.entries(s.roster).map(([slot,v])=>[slot,v.instance])),probe:s.probes[s.lease.epoch]??null,transfer:s.handoff?{to:s.handoff.to,target:s.handoff.target,stopped:s.handoff.stopped}:null,counts:s.counts,limits:BUDGET,available:BUDGET.rpc-s.counts.rpc});}
 if(a==='enroll')return enroll(s,n,x);
 if(a==='probe-denied'){
  const r=registered(s,n,x.instance);
  check(fields(x,['instance','epoch'])&&r&&x.epoch===s.lease.epoch&&s.fence&&s.ready&&s.running===s.lease.instance&&s.lease.node!==n&&t<s.lease.expiresAt&&!s.handoff,'PROBE_INVALID');
  check((x.epoch===1&&r.slot==='standby')||(x.epoch===2&&r.slot==='replacement'),'PROBE_INVALID');
  const p=s.probes[x.epoch];check(!p||p===x.instance,'PROBE_CONFLICT');s.probes[x.epoch]=x.instance;return reply({denied:true,epoch:x.epoch});
 }
 if(['acquire','renew','stopped'].includes(a)){
  const e=registered(s,n,x.instance);check(e,'INSTANCE_NOT_ENROLLED');
  if(a==='stopped'){
   check(proof?.kind==='stop'&&proof.key===e.publicKey&&x.role===n,'STOP_PROOF_INVALID');
   if(s.lastStop?.id===proof.id)return reply({stopped:true,epoch:x.epoch,duplicate:true});
   check(s.fence?.epoch===x.epoch&&s.fence.instance===x.instance&&s.fence.challenge===x.challenge&&s.fence.role===n,'STOP_BINDING_MISMATCH');
   s.lease={...s.lease,node:null,instance:null,expiresAt:0,updatedAt:t};s.fence=null;s.lastStop={id:proof.id,epoch:x.epoch};
   s.ready=false;s.running=null;s.retired.push(x.instance);
   if(s.handoff?.epoch===x.epoch&&s.handoff.fromInstance===x.instance)s.handoff.stopped=true;
   return reply({stopped:true,epoch:x.epoch,duplicate:false});
  }
  check(!s.retired.includes(x.instance),'INSTANCE_RETIRED');
  const live=s.lease.node&&t<s.lease.expiresAt;
  if(s.fence)check(live&&s.fence.role===n&&s.fence.instance===x.instance,'PREVIOUS_STOP_UNPROVEN');
  if(a==='acquire'&&!s.fence){
   check(Object.keys(s.roster).length===3,'ENROLLMENT_INCOMPLETE');
   if(s.lease.epoch===0)check(e.slot==='primary','PRIMARY_NOT_INITIALIZED');
   else{
    const h=s.handoff,d=s.pairs[s.head]?.d;
    check(h?.stopped&&h.target===x.instance&&h.to===n&&h.epoch===s.lastStop?.epoch&&h.head===s.head,'HANDOFF_REQUIRED');
    check(d&&match(s,d)&&andFresh(d,t),'RECOVERY_STALE');
   }
  }
  const r=transition(s.lease,n,a,x,t);check(r.status===200,r.body.error??'LEASE_DENIED');
  if(r.next){s.lease=r.next;if(a==='acquire'){s.fence={role:n,instance:x.instance,epoch:r.next.epoch,challenge:hex(crypto.getRandomValues(new Uint8Array(32)))};s.ready=r.next.epoch===1;s.running=null;}}
  check(s.fence,'FENCE_STATE');
  const out=reply({...r.body,challenge:s.fence.challenge});
  if(a==='acquire'&&!s.ready){check(s.handoff?.target===x.instance&&s.handoff.stopped,'HANDOFF_REQUIRED');out.recovery={head:s.head,dbHead:s.db.id,maxAgeMs:AGE,emergency:false};}
  return out;
 }
 if(a==='mark-running'){
  check(fields(x,['instance','epoch'])&&owner(s,n,x,t)&&s.ready&&!s.handoff,'RUNNING_NOT_READY');
  s.running=x.instance;return reply({running:true});
 }
 if(a==='db-status')return reply({head:s.db,previousHead:null,serverNow:t});
 if(a==='db-manifest'){check(fields(x,['headId'])&&s.db?.id===x.headId,'HEAD_CHANGED');return reply({head:s.db,current:true,frames:[s.db]});}
 const pinned=()=>{check(owner(s,n,x,t)&&s.handoff?.stopped&&s.handoff.target===x.instance&&s.handoff.head===x.head&&s.head===x.head,'RECOVERY_NOT_PINNED');const p=s.pairs[x.head];check(p?.confirmed&&match(s,p.d)&&andFresh(p.d,t),'RECOVERY_STALE');return p.d;};
 if(a==='descriptor')return reply({descriptor:pinned()});
 if(a==='ready'){const d=pinned();check(x.dbHead===d.dbHead&&x.dbHash===d.dbHash&&x.archiveHash===d.archiveHash,'RECOVERY_MISMATCH');s.ready=true;s.handoff=null;return reply({});}
 if(a==='db-read'){
  check(owner(s,n,x,t)&&s.db?.id===x.id&&(s.ready||s.handoff?.dbHead===x.id),'DB_READ_DENIED');
  const o=row(s,x.id);check(o?.confirmed&&o.kind==='db','OBJECT_NOT_CONFIRMED');
  check(++s.counts.gets<=BUDGET.gets,'READ_BUDGET');return reply({id:o.id,bytes:o.bytes});
 }
 if(a==='pair-read'){const d=pinned(),c=d.chunks[x.index];check(int(x.index)&&c&&row(s,c.id)?.confirmed,'CHUNK_INVALID');check(++s.counts.gets<=BUDGET.gets,'READ_BUDGET');return reply({id:c.id,bytes:c.bytes});}
 check(writer(s,n,x,t),'WRITER_FROZEN');
 if(a==='db-plan'||a==='db-ack'){
  const f=x.frame;check(proof?.kind==='frame'&&f.instance===x.instance&&f.epoch===x.epoch,'FRAME_BINDING');
  const existing=row(s,f.id),same=s.db?.id===f.id&&existing?.confirmed&&exact(s.db,f);
  if(!same)check(f.expectedHead===(s.db?.id??null)&&f.generation===(s.db?.generation??0)+1&&f.capturedAt<=t+5000&&t-f.capturedAt<=AGE,'DB_HEAD_CHANGED');
  if(a==='db-plan'){
   const o=reserveObject(s,f.id,f.bytes,'db',f.id,x.instance);
   check(!o.frame||exact(o.frame,f),'FRAME_CONFLICT');o.frame=f;
   check(o.attempts<4&&s.counts.puts<BUDGET.puts,'WRITE_BUDGET');o.attempts++;s.counts.puts++;
   return reply({id:o.id,bytes:o.bytes,duplicate:!!same});
  }
  check(existing&&existing.bytes===f.bytes&&existing.instance===x.instance&&existing.kind==='db'&&exact(existing.frame,f),'OBJECT_NOT_RESERVED');
  existing.confirmed=true;s.db=f;return reply({duplicate:!!same});
 }
 if(a==='reserve'){
  const d=x.descriptor,id=proof?.id;
  check(proof?.kind==='descriptor'&&hash(id)&&d.instance===x.instance&&d.epoch===x.epoch&&d.node===n&&d.previous===s.head&&match(s,d)&&andFresh(d,t),'PAIR_BINDING');
  const p=s.pairs[id];if(p){check(exact(p.d,d),'PAIR_CONFLICT');return reply({id,duplicate:true});}
  check(Object.keys(s.pairs).length<BUDGET.pairs,'PAIR_BUDGET');
  for(const c of d.chunks)reserveObject(s,c.id,c.bytes,'pair',id,x.instance);
  s.pairs[id]={d,confirmed:false};return reply({id});
 }
 if(a==='pair-plan'||a==='pair-ack'||a==='commit'){
  const p=s.pairs[x.head];check(p&&p.d.instance===x.instance&&p.d.epoch===x.epoch&&p.d.node===n&&match(s,p.d)&&andFresh(p.d,t),'PAIR_BINDING');
  const d=p.d;check(p.confirmed?s.head===x.head:d.previous===s.head,'PAIR_HEAD_CHANGED');
  if(a==='commit'){check(d.chunks.every(c=>row(s,c.id)?.confirmed),'CHUNK_MISSING');const duplicate=p.confirmed;p.confirmed=true;s.head=x.head;return reply({duplicate});}
  const c=d.chunks[x.index];check(int(x.index)&&c,'CHUNK_INVALID');const o=row(s,c.id);
  check(o&&o.head===x.head&&o.instance===x.instance&&o.bytes===c.bytes,'OBJECT_NOT_RESERVED');
  if(a==='pair-plan'){check(o.attempts<4&&s.counts.puts<BUDGET.puts,'WRITE_BUDGET');o.attempts++;s.counts.puts++;return reply({id:o.id,bytes:o.bytes,duplicate:o.confirmed});}
  o.confirmed=true;return reply({});
 }
 if(a==='handoff'){
  const p=s.pairs[x.head],target=registered(s,x.to,x.target);
  check(p?.confirmed&&s.head===x.head&&p.d.instance===x.instance&&match(s,p.d)&&andFresh(p.d,t)&&target&&x.to!==n&&!s.retired.includes(x.target),'HANDOFF_INVALID');
  check(s.probes[x.epoch]===x.target,'PROBE_REQUIRED');
  check(Object.values(s.objects).every(o=>o.confirmed),'OBJECT_PENDING');
  s.handoff={head:s.head,dbHead:s.db.id,epoch:x.epoch,fromInstance:x.instance,to:x.to,target:x.target,stopped:false};return reply({});
 }
 throw Error('ACTION_INVALID');
}
export const pinFor=(s,n,i)=>registered(s,n,i)?.publicKey??null;
