import {randomBytes,randomUUID} from 'node:crypto';
import {join} from 'node:path';
import {setTimeout as sleep} from 'node:timers/promises';
import {fixture,transaction} from './fixture.mjs';
import {capture,temp} from './snapshot.mjs';
import {newStream,frameId,full,delta} from './frames.mjs';
import {queue,requireOk} from './journal.mjs';
import {drainRemote,restoreRemote} from './r2-client.mjs';
import {PILOT_LIMITS} from '../../coordinator/src/pilot-policy.mjs';
const check=(v,code)=>requireOk(v,code);
async function expectError(fn,code){
  try{await fn();}catch(e){check(e.message===code,'UNEXPECTED_REMOTE_RESULT');return;}
  throw Error('EXPECTED_REJECTION_MISSING');
}
function checkBudget(b){
  for(const k of ['maxBytes','maxObjects','maxAttempts','maxReads','maxFrameBytes','maxRpc'])check(b[k]===PILOT_LIMITS[k],'PILOT_POLICY_MISMATCH');
}
export async function runPilot({oracle,termux,report=()=>{},wait=sleep}){
  // Synthetic only: no arbitrary DB path, no existing file reads, no WhatsApp connection.
  const before=await oracle.budget();checkBudget(before);
  const initial=await oracle.lease('status'),head0=await termux.status();
  check(initial.owner===null&&initial.epoch===0&&head0.head===null&&before.objects===0&&before.attempts===0&&before.reads===0&&before.rpcRemaining>=100,'PILOT_ALREADY_USED');
  report('POLÍTICA Y PILOTO NUEVO: OK');
  return temp(async dir=>{
    const path=join(dir,'synthetic.db'),db=fixture(path),key=randomBytes(32);
    let q=null,current=null;
    const release=async()=>{
      if(!current)return;
      const c=current;
      const r=await c.remote.lease('release',{instance:c.instance,epoch:c.epoch});
      check(r.released===true&&r.owner===null,'RELEASE_FAILED');current=null;
    };
    const hold=async(remote,instance)=>{
      const g=await remote.lease('acquire',{instance});
      check(g.granted===true&&g.instance===instance&&Number.isSafeInteger(g.epoch)&&g.epoch>0,'LEASE_INVALID');
      current={remote,instance,epoch:g.epoch};return g;
    };
    try{
      // All bytes are produced inside the temporary synthetic fixture.
      const oa=randomUUID(),tb=randomUUID();
      await expectError(()=>termux.lease('acquire',{instance:tb}),'PRIMARY_NOT_INITIALIZED');
      const g=await hold(oracle,oa);
      await expectError(()=>termux.lease('acquire',{instance:tb}),'LEASE_HELD');
      const a={stream:newStream(),epoch:g.epoch,instance:oa,generation:1,expectedHead:null};
      const first=full(await capture(path),key,a);a.baseId=frameId(first);
      const qp=join(dir,'queue.db'),open=opts=>queue(qp,key,a,opts);
      q=await open({create:true});await q.enqueue(first);
      transaction(db);
      const last=await capture(path),second=delta(await q.latest(),last,key);
      check(second&&first.length<=PILOT_LIMITS.maxFrameBytes&&second.length<=PILOT_LIMITS.maxFrameBytes,'SYNTHETIC_LIMIT');
      await q.enqueue(second);
      report('Base cifrada: '+first.length+' B · cambio: '+second.length+' B');
      await expectError(()=>drainRemote(q,oracle,a,{hook:p=>{if(p==='published')throw Error('SIMULATED_LOST_RECEIPT');}}),'SIMULATED_LOST_RECEIPT');
      q.close();q=null;q=await open();check(q.status().pending===2,'QUEUE_LOST');
      await wait(1200);
      check((await drainRemote(q,oracle,a)).status==='confirmed','RETRY_FAILED');
      check((await drainRemote(q,oracle,a)).status==='confirmed','DELTA_FAILED');
      check(q.status().pending===0,'PENDING_QUEUE');
      const h=await oracle.status(),restored=await restoreRemote(termux,key,h.head.id);
      check(restored.db.equals(last),'RESTORE_MISMATCH');
      report('R2: reintento exacto, cola recuperada, SQLite y SHA-256 OK');
      q.close();q=null;
      await release();
      const t=await hold(termux,tb);
      check(t.epoch===g.epoch+1,'EPOCH_MISMATCH');
      const old={instance:oa,epoch:g.epoch,generation:1,stream:a.stream,seq:0,id:a.baseId,parent:null,expectedHead:null,bytes:first.length};
      await expectError(()=>oracle.upload(old,first),'LEASE_NOT_OWNED');
      const a2={instance:tb,epoch:t.epoch,generation:2,stream:newStream(),expectedHead:h.head.id};
      const newBase=full(last,key,a2);a2.baseId=frameId(newBase);
      check(newBase.length<=PILOT_LIMITS.maxFrameBytes,'SYNTHETIC_LIMIT');
      q=await queue(join(dir,'queue2.db'),key,a2,{create:true});await q.enqueue(newBase);
      check((await drainRemote(q,termux,a2)).status==='confirmed','REBASE_FAILED');
      const after=await termux.status();
      check(after.previousHead?.id===h.head.id&&after.head.id===a2.baseId,'PREVIOUS_HEAD_MISMATCH');
      check((await restoreRemote(oracle,key,after.head.id)).db.equals(last),'RESTORE_AFTER_TRANSFER');
      report('TRANSFERENCIA: Oracle anterior bloqueado · Termux confirma base nueva');
      await release();
      const budget=await oracle.budget();checkBudget(budget);
      check(budget.objects===3&&budget.bytes===first.length+second.length+newBase.length&&budget.attempts===4,'PILOT_BUDGET_MISMATCH');
      check((await oracle.lease('status')).owner===null,'OWNER_REMAINS');
      report('R2: '+budget.objects+' objetos · '+budget.bytes+' B reservados · '+budget.attempts+' intentos · '+budget.reads+' lecturas');
      return budget;
    }finally{
      try{q?.close();}finally{try{db.close();}finally{
        // Best effort only; if the response was lost or quota exceeded, the
        // synthetic lease expires naturally. No bot was ever started.
        if(current)try{await release();}catch{report('Permiso no liberado explícitamente; vence por sí solo.');}
      }}
    }
  });
}
