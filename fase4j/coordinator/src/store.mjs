import {initMaintenance,maintenanceActive,hasTombstone,recordTicket,closeTicket,retire,maintenanceCommand,normalPolicy,chargeGc,gcClock,nextGeneration} from './maintenance.mjs';
import {isGc} from './maintenance-policy.mjs';
import {initial,transition} from './lease.mjs';
import {LIMITS,PROTOCOL,hash,int,uuid,fields,metadata,validFrame} from './policy.mjs';
const ok=body=>({status:200,body:{ok:true,...body}});
const fail=(status,error)=>({status,body:{ok:false,error}});
const one=(sql,q,...a)=>sql.exec(q,...a).toArray()[0]??null;
const many=(sql,q,...a)=>sql.exec(q,...a).toArray();
const unpack=r=>r?{...JSON.parse(r.meta),committedAt:r.committedAt}:null;
const head=sql=>unpack(one(sql,'SELECT * FROM frames WHERE confirmed=1 ORDER BY generation DESC, seq DESC LIMIT 1'));
const prev=(sql,h)=>h?unpack(one(sql,'SELECT * FROM frames WHERE confirmed=1 AND generation=? ORDER BY seq DESC LIMIT 1',h.generation-1)):null;
const live=(l,node,x,now)=>l.node===node&&l.instance===x.instance&&l.epoch===x.epoch&&l.expiresAt>now;
export function init(sql){
  sql.exec('CREATE TABLE IF NOT EXISTS lease(id INTEGER PRIMARY KEY CHECK(id=1),node TEXT,instance TEXT,epoch INTEGER NOT NULL,expiresAt INTEGER NOT NULL,updatedAt INTEGER NOT NULL)');
  sql.exec('CREATE TABLE IF NOT EXISTS quota(id INTEGER PRIMARY KEY CHECK(id=1),clock INTEGER NOT NULL,day INTEGER NOT NULL,month TEXT NOT NULL,cday INTEGER NOT NULL,dday INTEGER NOT NULL,cmonth INTEGER NOT NULL,dmonth INTEGER NOT NULL,sday INTEGER NOT NULL,smonth INTEGER NOT NULL,a INTEGER NOT NULL,b INTEGER NOT NULL)');
  // Keep a full durable catalog including reservations whose PUT had an ambiguous outcome.
  sql.exec('CREATE TABLE IF NOT EXISTS frames(id TEXT PRIMARY KEY,node TEXT NOT NULL,generation INTEGER NOT NULL,seq INTEGER NOT NULL,stream TEXT NOT NULL,bytes INTEGER NOT NULL,meta TEXT NOT NULL,reservedAt INTEGER NOT NULL,confirmed INTEGER NOT NULL DEFAULT 0,committedAt INTEGER)');
  sql.exec('CREATE INDEX IF NOT EXISTS confirmed_head ON frames(confirmed,generation,seq)');
  sql.exec('CREATE TABLE IF NOT EXISTS streams(stream TEXT PRIMARY KEY,generation INTEGER NOT NULL UNIQUE)');
  initMaintenance(sql);
}
function lease(sql){return one(sql,'SELECT node,instance,epoch,expiresAt,updatedAt FROM lease WHERE id=1')??initial();}
function charge(sql,action,now,p){
  const s=one(sql,'SELECT * FROM quota WHERE id=1');
  if(!int(now)||now>4102444800000||now<Math.max(s?.clock??0,gcClock(sql))||now<lease(sql).updatedAt)return fail(503,'CLOCK_UNCERTAIN');
  const day=Math.floor(now/86400000),month=new Date(now).toISOString().slice(0,7);
  const control=['status','acquire','renew','release'].includes(action);
  const q={cday:(s?.day===day?s.cday:0)+(control?1:0),dday:(s?.day===day?s.dday:0)+(control?0:1),cmonth:(s?.month===month?s.cmonth:0)+(control?1:0),dmonth:(s?.month===month?s.dmonth:0)+(control?0:1),sday:(s?.day===day?s.sday:0)+(action==='status'?1:0),smonth:(s?.month===month?s.smonth:0)+(action==='status'?1:0),a:(s?.month===month?s.a:0)+(action==='reserve'?1:0),b:(s?.month===month?s.b:0)+(action==='reserve'?2:action==='read'?1:0)};
  if(q.cday>p.controlDay||q.dday>p.dataDay||q.cmonth>p.controlMonth||q.dmonth>p.dataMonth||q.sday>p.statusDay||q.smonth>p.statusMonth||q.a>p.monthA||q.b>p.monthB)return fail(429,'BUDGET_EXHAUSTED');
  sql.exec('INSERT INTO quota VALUES(1,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET clock=excluded.clock,day=excluded.day,month=excluded.month,cday=excluded.cday,dday=excluded.dday,cmonth=excluded.cmonth,dmonth=excluded.dmonth,sday=excluded.sday,smonth=excluded.smonth,a=excluded.a,b=excluded.b',now,day,month,q.cday,q.dday,q.cmonth,q.dmonth,q.sday,q.smonth,q.a,q.b);
  return null;
}
function counts(sql){return one(sql,'SELECT count(*) objects,coalesce(sum(bytes),0) bytes FROM frames');}
function manifest(sql,h){
  if(!h)return null;
  const frames=many(sql,'SELECT * FROM frames WHERE confirmed=1 AND generation=? ORDER BY seq',h.generation).map(unpack);
  if(frames.length!==h.seq+1||frames.some((f,i)=>f.seq!==i||f.parent!==(i?frames[i-1].id:null)||f.stream!==h.stream||f.epoch!==h.epoch||f.keyId!==h.keyId||i>0&&(f.expectedHead!==frames[i-1].id||f.capturedAt<frames[i-1].capturedAt)))return null;
  return {head:h,frames};
}
function checkFrame(sql,node,x,now,p,keyId){
  if(!validFrame(x,p)||x.keyId!==keyId)return fail(400,'FRAME_INVALID');
  if(hasTombstone(sql,x.id))return fail(409,'FRAME_RETIRED');
  if(!live(lease(sql),node,x,now))return fail(409,'LEASE_NOT_OWNED');
  const h=head(sql),old=one(sql,'SELECT * FROM frames WHERE id=?',x.id);
  if(old&&(old.node!==node||metadata(JSON.parse(old.meta))!==metadata(x)))return fail(409,'RESERVATION_CONFLICT');
  if(h?.id===x.id&&old?.confirmed===1)return ok({duplicate:true});
  if(old?.confirmed===1)return fail(409,'HISTORIC_FRAME');
  if(x.capturedAt>now+p.earlySkew||now-x.capturedAt>p.maxCaptureAge||h&&x.capturedAt<h.capturedAt)return fail(409,'CAPTURE_TIME');
  if(x.expectedHead!==(h?.id??null))return fail(409,'HEAD_CHANGED');
  if(x.seq===0){
    if(x.generation!==(h?h.generation+1:1)||x.parent!==null||one(sql,'SELECT * FROM streams WHERE stream=?',x.stream))return fail(409,'BASE_ORDER');
    // New epoch must begin with a new stream; same epoch may compact to a new base.
  }else{
    if(!h||x.epoch!==h.epoch||x.generation!==h.generation||x.stream!==h.stream||x.seq!==h.seq+1||x.parent!==h.id)return fail(409,'CHAIN_ORDER');
    const n=one(sql,'SELECT coalesce(sum(bytes),0) bytes FROM frames WHERE confirmed=1 AND generation=?',x.generation);
    if(n.bytes+x.bytes>p.chain)return fail(507,'CHAIN_BUDGET');
  }
  return ok({duplicate:false});
}
const controlled=new Set(['status','acquire','renew','release']);
const publicData=new Set(['replica-status','replica-manifest','replica-budget','retention-preview','gc-status','gc-open','gc-attest','gc-arm','gc-close','gc-abort']);
const internalData=new Set(['reserve','confirm','read','finish','gc-claim','gc-ack']);
export function execute(storage,node,action,input,now,{enabled=false,internal=false,keyId,policy=LIMITS}={}){
  if(!['oracle','termux'].includes(node)||!(internal?internalData.has(action):controlled.has(action)||publicData.has(action)))return fail(400,'INVALID_ACTION');
  if(!hash(keyId))return fail(503,'KEY_ID_REQUIRED');
  if(!enabled){
    // Deployment candidate gives status of configuration only; not a writable lease.
    if(!internal&&action==='status'&&fields(input,[]))return ok({protocol:PROTOCOL,enabled:false,owner:null,epoch:null,serverNow:now});
    return fail(503,'PRODUCTION_LOCKED');
  }
  const sql=storage.sql,p=policy;
  // Charge commits independently of operation success or thrown transaction.
  const charged=storage.transactionSync(()=>isGc(action)?chargeGc(sql,action,now,p,lease(sql).updatedAt):charge(sql,action,now,normalPolicy(p)));if(charged)return charged;
  return storage.transactionSync(()=>{
    const l=lease(sql),h=head(sql);
    if(isGc(action))return maintenanceCommand(sql,node,action,input,now,{lease:l,h,previous:prev(sql,h),manifest:x=>manifest(sql,x),keyId});
    if(controlled.has(action)){
      const r=transition(l,node,action,input,now);
      if(r.next){const n=r.next;sql.exec('INSERT INTO lease VALUES(1,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET node=excluded.node,instance=excluded.instance,epoch=excluded.epoch,expiresAt=excluded.expiresAt,updatedAt=excluded.updatedAt',n.node,n.instance,n.epoch,n.expiresAt,n.updatedAt);}
      return {status:r.status,body:{...r.body,scope:'replica-only',botStartAuthorized:false,protocol:PROTOCOL}};
    }
    if(action==='replica-budget'){
      if(!fields(input,[]))return fail(400,'INVALID_FIELDS');
      return ok({limits:p,storage:counts(sql),quota:one(sql,'SELECT * FROM quota WHERE id=1'),gcQuota:one(sql,'SELECT * FROM gc_quota WHERE id=1'),protocol:PROTOCOL});
    }
    if(action==='replica-status'){
      if(!fields(input,[]))return fail(400,'INVALID_FIELDS');
      return ok({head:h,previousHead:prev(sql,h),serverNow:now,protocol:PROTOCOL,botStartAuthorized:false,captureProofVerified:false});
    }
    if(action==='replica-manifest'){
      if(!fields(input,['headId'])||!hash(input.headId))return fail(400,'INVALID_FIELDS');
      const chosen=h?.id===input.headId?h:prev(sql,h);
      if(!chosen||chosen.id!==input.headId)return fail(409,'HEAD_CHANGED');
      const m=manifest(sql,chosen);return m?ok({...m,serverNow:now,current:h.id===chosen.id}):fail(503,'MANIFEST_INCONSISTENT');
    }
    if(action==='retention-preview'){
      // Only advisory. No DELETE, no capacity reclaimed, no claim that
      // the current and previous chains have actually been restored.
      if(!fields(input,['headId'])||!hash(input.headId))return fail(400,'INVALID_FIELDS');
      const previous=prev(sql,h);
      if(h?.id!==input.headId||!previous||!manifest(sql,h)||!manifest(sql,previous))return fail(409,'RETENTION_UNSAFE');
      const plan=nextGeneration(sql,h,previous,now,x=>manifest(sql,x));
      const rows=(plan?.rows??[]).map(r=>({id:r.id,bytes:r.bytes,generation:r.generation}));
      // Same conservative eligibility as the durable plan; no deletion.
      return ok({advisoryOnly:true,deleteEnabled:false,needsRestoreProofs:true,headId:h.id,previousId:previous.id,keep:[previous.generation,h.generation],candidates:rows,bytes:rows.reduce((n,r)=>n+r.bytes,0)});
    }
    if(action==='read'){
      if(!fields(input,['id'])||!hash(input.id))return fail(400,'INVALID_FIELDS');
      const a=one(sql,'SELECT id,bytes,generation,confirmed FROM frames WHERE id=?',input.id);
      if(!a?.confirmed||!h||a.generation<h.generation-1)return fail(404,'OBJECT_NOT_CONFIRMED');
      return ok({id:a.id,bytes:a.bytes});
    }
    if(action==='finish'){
      if(!fields(input,['ticket','id'])||!uuid(input.ticket)||!hash(input.id))return fail(400,'INVALID_FIELDS');
      return closeTicket(sql,input.ticket,input.id,node)?ok({closed:true}):fail(409,'TICKET_INVALID');
    }
    if(!fields(input,['frame','ticket'])||!uuid(input.ticket)||!validFrame(input.frame,p))return fail(400,'FRAME_INVALID');
    const x=input.frame;
    // Confirmation means R2 I/O has resolved; close the exact ticket even
    // when the lease or maintenance fence prevents commit. No timeout clears
    // an ambiguous ticket. The R2 route cannot confirm without a ticket.
    if(action==='confirm'&&!closeTicket(sql,input.ticket,x.id,node))return fail(409,'TICKET_INVALID');
    if(maintenanceActive(sql))return fail(409,'MAINTENANCE_ACTIVE');
    const verdict=checkFrame(sql,node,x,now,p,keyId);if(verdict.status!==200)return verdict;
    const old=one(sql,'SELECT * FROM frames WHERE id=?',x.id);
    if(action==='reserve'){
      if(!old){
        const n=counts(sql);if(n.objects>=p.objects||n.bytes+x.bytes>p.storage)return fail(507,'STORAGE_BUDGET');
        sql.exec('INSERT INTO frames(id,node,generation,seq,stream,bytes,meta,reservedAt) VALUES(?,?,?,?,?,?,?,?)',x.id,node,x.generation,x.seq,x.stream,x.bytes,JSON.stringify(x),now);
      }
      if(!recordTicket(sql,input.ticket,x.id,node,now))return fail(409,'TICKET_INVALID');
      return ok({reserved:true,duplicate:verdict.body.duplicate});
    }
    if(!old)return fail(409,'RESERVATION_REQUIRED');
    if(verdict.body.duplicate)return ok({head:h,duplicate:true,storageVerified:true});
    // CAS, reservation, lease and commit checked synchronously in one transaction.
    if(x.seq===0){sql.exec('INSERT INTO streams VALUES(?,?)',x.stream,x.generation);retire(sql,x.generation,now);}
    sql.exec('UPDATE frames SET confirmed=1,committedAt=? WHERE id=?',now,x.id);
    return ok({head:{...x,committedAt:now},duplicate:false,storageVerified:true});
  });
}
