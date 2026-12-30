import {fields,hash,uuid,int} from './policy.mjs';
import {GC,validAttestation,validOwner} from './maintenance-policy.mjs';
const one=(s,q,...v)=>s.exec(q,...v).toArray()[0]??null;
const many=(s,q,...v)=>s.exec(q,...v).toArray();
const ok=b=>({status:200,body:{ok:true,...b}});
const fail=(status,error)=>({status,body:{ok:false,error}});
export function initMaintenance(sql){
  sql.exec('CREATE TABLE IF NOT EXISTS retired(generation INTEGER PRIMARY KEY,retiredAt INTEGER NOT NULL)');
  sql.exec('CREATE TABLE IF NOT EXISTS upload_tickets(ticket TEXT PRIMARY KEY,frame TEXT NOT NULL,node TEXT NOT NULL,openedAt INTEGER NOT NULL)');
  sql.exec('CREATE INDEX IF NOT EXISTS tickets_frame ON upload_tickets(frame)');
  sql.exec('CREATE TABLE IF NOT EXISTS tombstones(id TEXT PRIMARY KEY,generation INTEGER NOT NULL,bytes INTEGER NOT NULL,removedAt INTEGER NOT NULL)');
  sql.exec('CREATE TABLE IF NOT EXISTS gc_job(id INTEGER PRIMARY KEY CHECK(id=1),job TEXT UNIQUE NOT NULL,head TEXT NOT NULL,previous TEXT NOT NULL,generation INTEGER NOT NULL,phase TEXT NOT NULL,openedAt INTEGER NOT NULL,armedEpoch INTEGER,armedNode TEXT,armedInstance TEXT)');
  sql.exec('CREATE TABLE IF NOT EXISTS gc_items(id TEXT PRIMARY KEY,bytes INTEGER NOT NULL,generation INTEGER NOT NULL,seq INTEGER NOT NULL,claimed INTEGER NOT NULL DEFAULT 0,done INTEGER NOT NULL DEFAULT 0)');
  sql.exec('CREATE TABLE IF NOT EXISTS gc_proofs(node TEXT PRIMARY KEY,body TEXT NOT NULL)');
  sql.exec('CREATE TABLE IF NOT EXISTS gc_quota(id INTEGER PRIMARY KEY CHECK(id=1),clock INTEGER NOT NULL,day INTEGER NOT NULL,month TEXT NOT NULL,dayRpc INTEGER NOT NULL,monthRpc INTEGER NOT NULL,heads INTEGER NOT NULL)');
}
export const gcClock=s=>one(s,'SELECT clock FROM gc_quota WHERE id=1')?.clock??0;
export const maintenanceActive=s=>Boolean(one(s,"SELECT job FROM gc_job WHERE id=1 AND phase IN ('collecting','armed')"));
export const hasTombstone=(s,id)=>Boolean(one(s,'SELECT id FROM tombstones WHERE id=?',id));
export function normalPolicy(p){
  return {...p,dataDay:p.dataDay-Math.min(GC.dayRpc,Math.floor(p.dataDay*.05)),dataMonth:p.dataMonth-Math.min(GC.monthRpc,Math.floor(p.dataMonth*.05)),monthB:p.monthB-Math.min(GC.monthHeads,Math.floor(p.monthB*.05))};
}
export function chargeGc(sql,action,now,p,leaseClock){
  const old=one(sql,'SELECT * FROM gc_quota WHERE id=1'),dataClock=one(sql,'SELECT clock FROM quota WHERE id=1')?.clock??0;
  if(!int(now)||now>4102444800000||now<Math.max(old?.clock??0,dataClock,leaseClock))return fail(503,'CLOCK_UNCERTAIN');
  const day=Math.floor(now/86400000),month=new Date(now).toISOString().slice(0,7);
  const dayRpc=(old?.day===day?old.dayRpc:0)+1,monthRpc=(old?.month===month?old.monthRpc:0)+1,heads=(old?.month===month?old.heads:0)+(action==='gc-claim'?2:0);
  if(dayRpc>Math.min(GC.dayRpc,Math.floor(p.dataDay*.05))||monthRpc>Math.min(GC.monthRpc,Math.floor(p.dataMonth*.05))||heads>Math.min(GC.monthHeads,Math.floor(p.monthB*.05)))return fail(429,'GC_BUDGET');
  sql.exec('INSERT INTO gc_quota VALUES(1,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET clock=excluded.clock,day=excluded.day,month=excluded.month,dayRpc=excluded.dayRpc,monthRpc=excluded.monthRpc,heads=excluded.heads',now,day,month,dayRpc,monthRpc,heads);
  return null;
}
export function retire(sql,generation,now){
  if(generation>=3)sql.exec('INSERT OR IGNORE INTO retired VALUES(?,?)',generation-2,now);
}
export function recordTicket(sql,ticket,id,node,now){
  if(!uuid(ticket)||one(sql,'SELECT ticket FROM upload_tickets WHERE ticket=?',ticket)||one(sql,'SELECT count(*) n FROM upload_tickets').n>=GC.maxTickets)return false;
  sql.exec('INSERT INTO upload_tickets VALUES(?,?,?,?)',ticket,id,node,now);return true;
}
export function closeTicket(sql,ticket,id,node){
  const r=one(sql,'SELECT * FROM upload_tickets WHERE ticket=?',ticket);
  if(!r||r.frame!==id||r.node!==node)return false;
  sql.exec('DELETE FROM upload_tickets WHERE ticket=?',ticket);return true;
}
const job=s=>one(s,'SELECT * FROM gc_job WHERE id=1');
function view(s,j){
  return j?{job:j.job,head:j.head,previous:j.previous,generation:j.generation,phase:j.phase,items:many(s,'SELECT id,bytes,generation,seq,claimed,done FROM gc_items ORDER BY seq'),attested:many(s,'SELECT node FROM gc_proofs ORDER BY node').map(r=>r.node),serverLocked:j.phase==='collecting'||j.phase==='armed',gcQuota:one(s,'SELECT * FROM gc_quota WHERE id=1')}:null;
}
function own(l,node,x,now){return l.node===node&&l.instance===x.instance&&l.epoch===x.epoch&&l.expiresAt>now;}
function pinned(j,h,previous){return j&&h?.id===j.head&&previous?.id===j.previous;}
function proofs(s,j,now){
  const rows=many(s,'SELECT body FROM gc_proofs ORDER BY node');
  if(rows.length!==2)return false;
  const a=JSON.parse(rows[0].body),b=JSON.parse(rows[1].body);
  return [a,b].every(x=>validAttestation(x)&&x.job===j.job&&x.head===j.head&&x.previous===j.previous&&x.checkedAt>=j.openedAt&&x.checkedAt<=now&&now-x.checkedAt<=GC.proofMs)&&a.node!==b.node&&a.currentHash===b.currentHash&&a.previousHash===b.previousHash;
}
// Build one complete retired generation. Never collect partial/legacy history,
// unknown reservations, anything referenced by a pending reservation, or
// any generation containing an unsettled Worker PUT ticket.
export function nextGeneration(sql,h,previous,now,manifest){
  if(!h||!previous||previous.generation!==h.generation-1||!manifest(h)||!manifest(previous))return null;
  const rows=many(sql,'SELECT * FROM frames ORDER BY generation,seq'),byId=new Map(rows.map(r=>[r.id,r])),protectedGen=new Set([h.generation,previous.generation]);
  for(const row of rows)if(row.confirmed!==1){
    protectedGen.add(row.generation);
    const x=JSON.parse(row.meta);
    for(const id of [x.parent,x.expectedHead]){const target=byId.get(id);if(target)protectedGen.add(target.generation);}
  }
  for(const t of many(sql,'SELECT frame FROM upload_tickets')){const r=byId.get(t.frame);if(!r)return null;protectedGen.add(r.generation);}
  for(const r of many(sql,'SELECT * FROM retired WHERE generation<? AND retiredAt<=? ORDER BY generation',previous.generation,now-GC.graceMs)){
    if(protectedGen.has(r.generation))continue;
    const all=rows.filter(x=>x.generation===r.generation);
    if(!all.length||all.some(x=>x.confirmed!==1)||all.length>GC.maxItems)continue;
    const last={...JSON.parse(all.at(-1).meta),committedAt:all.at(-1).committedAt};
    const m=manifest(last);
    if(m&&m.frames.length===all.length)return {generation:r.generation,rows:all};
  }
  return null;
}
// Called inside coordinator transaction. No I/O here, only durable claims.
export function maintenanceCommand(sql,node,action,x,now,{lease,h,previous,manifest,keyId}){
  const j=job(sql);
  if(action==='gc-status'){
    if(!fields(x,[]))return fail(400,'INVALID_FIELDS');
    return ok({maintenance:view(sql,j),tombstones:one(sql,'SELECT count(*) n FROM tombstones').n,openTickets:one(sql,'SELECT count(*) n FROM upload_tickets').n});
  }
  if(action==='gc-open'){
    if(!fields(x,['job','instance','epoch','head','previous'])||!validOwner({job:x.job,instance:x.instance,epoch:x.epoch})||!hash(x.head)||!hash(x.previous))return fail(400,'INVALID_FIELDS');
    if(!own(lease,node,x,now))return fail(409,'LEASE_NOT_OWNED');
    if(j?.job===x.job)return ok({maintenance:view(sql,j)});
    if(maintenanceActive(sql))return fail(409,'GC_ACTIVE');
    if(h?.id!==x.head||previous?.id!==x.previous)return fail(409,'HEAD_CHANGED');
    const plan=nextGeneration(sql,h,previous,now,manifest);if(!plan)return fail(409,'NO_SAFE_GENERATION');
    if(one(sql,'SELECT count(*) n FROM tombstones').n+plan.rows.length>GC.maxTombstones)return fail(507,'TOMBSTONE_LIMIT');
    sql.exec('DELETE FROM gc_items');sql.exec('DELETE FROM gc_proofs');sql.exec('DELETE FROM gc_job');
    sql.exec("INSERT INTO gc_job VALUES(1,?,?,?,?, 'collecting',?,NULL,NULL,NULL)",x.job,x.head,x.previous,plan.generation,now);
    for(const r of plan.rows)sql.exec('INSERT INTO gc_items(id,bytes,generation,seq) VALUES(?,?,?,?)',r.id,r.bytes,r.generation,r.seq);
    return ok({maintenance:view(sql,job(sql))});
  }
  if(action==='gc-attest'){
    if(!validAttestation(x)||x.node!==node||x.keyId!==keyId)return fail(400,'ATTESTATION_INVALID');
    if(!maintenanceActive(sql)||j.job!==x.job||!pinned(j,h,previous)||x.head!==j.head||x.previous!==j.previous)return fail(409,'GC_HEAD_CHANGED');
    if(x.checkedAt<j.openedAt||x.checkedAt>now||now-x.checkedAt>GC.proofMs)return fail(409,'ATTESTATION_EXPIRED');
    const old=one(sql,'SELECT body FROM gc_proofs WHERE node=?',node);
    if(old&&JSON.parse(old.body).checkedAt>x.checkedAt)return fail(409,'ATTESTATION_OLD');
    sql.exec('INSERT INTO gc_proofs VALUES(?,?) ON CONFLICT(node) DO UPDATE SET body=excluded.body',node,JSON.stringify(x));
    return ok({maintenance:view(sql,j)});
  }
  const ack=action==='gc-ack',v=ack?{job:x?.job,instance:x?.instance,epoch:x?.epoch}:x;
  if(!validOwner(v)||ack&&(!fields(x,['job','instance','epoch','id'])||!hash(x.id)))return fail(400,'INVALID_FIELDS');
  if(!own(lease,node,v,now))return fail(409,'LEASE_NOT_OWNED');
  if(!j||j.job!==v.job)return fail(409,'GC_JOB_CHANGED');
  if(!pinned(j,h,previous))return fail(409,'GC_HEAD_CHANGED');
  if(action==='gc-abort'){
    if(j.phase==='aborted')return ok({maintenance:view(sql,j)});
    if(!maintenanceActive(sql)||one(sql,'SELECT id FROM gc_items WHERE claimed=1 LIMIT 1'))return fail(409,'GC_ALREADY_CLAIMED');
    sql.exec("UPDATE gc_job SET phase='aborted' WHERE id=1");return ok({maintenance:view(sql,job(sql))});
  }
  if(action==='gc-close'){
    if(j.phase==='complete')return ok({maintenance:view(sql,j)});
    if(!maintenanceActive(sql)||one(sql,'SELECT id FROM gc_items WHERE done=0 LIMIT 1'))return fail(409,'GC_PENDING');
    sql.exec('DELETE FROM retired WHERE generation=?',j.generation);sql.exec("UPDATE gc_job SET phase='complete' WHERE id=1");return ok({maintenance:view(sql,job(sql))});
  }
  if(!maintenanceActive(sql))return fail(409,'GC_NOT_ACTIVE');
  if(action==='gc-arm'){
    if(!proofs(sql,j,now))return fail(409,'RESTORE_PROOFS_REQUIRED');
    sql.exec("UPDATE gc_job SET phase='armed',armedEpoch=?,armedNode=?,armedInstance=? WHERE id=1",x.epoch,node,x.instance);
    return ok({maintenance:view(sql,job(sql))});
  }
  if(j.phase!=='armed'||j.armedEpoch!==v.epoch||j.armedNode!==node||j.armedInstance!==v.instance)return fail(409,'GC_REARM_REQUIRED');
  if(action==='gc-claim'){
    if(!proofs(sql,j,now))return fail(409,'RESTORE_PROOFS_REQUIRED');
    const row=one(sql,'SELECT * FROM gc_items WHERE done=0 ORDER BY seq LIMIT 1');
    if(!row)return ok({complete:true});
    const f=one(sql,'SELECT * FROM frames WHERE id=?',row.id);
    if(!f||f.confirmed!==1||f.generation!==j.generation||f.generation>=previous.generation||f.bytes!==row.bytes||one(sql,'SELECT ticket FROM upload_tickets WHERE frame=? LIMIT 1',row.id))return fail(409,'GC_CANDIDATE_CHANGED');
    sql.exec('UPDATE gc_items SET claimed=1 WHERE id=?',row.id);
    return ok({id:row.id,bytes:row.bytes,generation:row.generation});
  }
  if(action==='gc-ack'){
    const row=one(sql,'SELECT * FROM gc_items WHERE id=?',x.id);
    if(!row?.claimed)return fail(409,'GC_NOT_CLAIMED');
    if(row.done===1)return ok({duplicate:true,releasedBytes:0});
    const f=one(sql,'SELECT * FROM frames WHERE id=?',x.id);
    if(!f||f.confirmed!==1||f.generation!==row.generation||f.generation>=previous.generation||f.bytes!==row.bytes||one(sql,'SELECT ticket FROM upload_tickets WHERE frame=? LIMIT 1',x.id))return fail(409,'GC_CANDIDATE_CHANGED');
    // A tombstone prevents reuse by any later reservation even after bytes freed.
    sql.exec('INSERT INTO tombstones VALUES(?,?,?,?)',x.id,row.generation,row.bytes,now);
    sql.exec('DELETE FROM frames WHERE id=?',x.id);
    sql.exec('UPDATE gc_items SET done=1 WHERE id=?',x.id);
    return ok({duplicate:false,releasedBytes:row.bytes});
  }
  return fail(400,'INVALID_ACTION');
}
