// Lab coordinator. Pure 2B/4J lease transitions are reused unchanged.
// The extra durable fence is deliberately stricter than a lease expiry.
// No deployment entrypoint; this module never talks to the real Worker.
import {randomBytes} from 'node:crypto';
import {DatabaseSync} from 'node:sqlite';
import {join,basename} from 'node:path';
import {lstatSync,realpathSync,openSync,closeSync,constants} from 'node:fs';
import {initial,transition,LEASE_MS} from './lease-v2.mjs';
import {check,roleOk,uuid,int,fields,safeCode} from './common.mjs';
import {verifyStop} from './stop-proof.mjs';
const response=(state,error)=>({ok:false,error,owner:state.lease.node,epoch:state.lease.epoch});
export const newState=()=>({version:1,lease:initial(),unresolved:null,lastStop:null,lastNow:0});
function view(s,now){
  const live=s.lease.node&&s.lease.expiresAt>now;
  return {ok:true,owner:live?s.lease.node:null,epoch:s.lease.epoch,expiresAt:live?s.lease.expiresAt:null,serverNow:now,stopRequired:s.unresolved!==null,blockedRole:s.unresolved?.role??null,botStartAuthorized:false};
}
export function decide(s,role,action,input,now,pins,leaseMs=LEASE_MS){
  check(roleOk(role)&&['status','acquire','renew','stopped'].includes(action),'REQUEST_INVALID');
  check(int(now)&&now>=s.lastNow&&now<=Number.MAX_SAFE_INTEGER-LEASE_MS,'CLOCK_UNCERTAIN');
  check(int(leaseMs)&&leaseMs>=1000&&leaseMs<=LEASE_MS,'LEASE_CONFIG');
  s={...s,lastNow:now};
  const no=error=>({state:s,body:response(s,error)});
  const yes=body=>({state:s,body});
  if(action==='status'){check(fields(input,[]),'REQUEST_INVALID');return yes(view(s,now));}
  if(action==='stopped'){
    const proof=input;
    let id;try{id=verifyStop(proof,pins[role]);}catch(e){return no(safeCode(e));}
    if(proof.role!==role)return no('STOP_ROLE_MISMATCH');
    if(s.lastStop?.id===id)return yes({ok:true,stopped:true,duplicate:true,epoch:s.lastStop.epoch,botStartAuthorized:false});
    const f=s.unresolved;
    if(!f||proof.role!==f.role||proof.instance!==f.instance||proof.epoch!==f.epoch||proof.challenge!==f.challenge)return no('STOP_BINDING_MISMATCH');
    // Only the exact old reservation can be cleared. Even after expiry.
    s={...s,lease:{...s.lease,node:null,instance:null,expiresAt:0,updatedAt:now},unresolved:null,lastStop:{id,epoch:proof.epoch}};
    return yes({ok:true,stopped:true,duplicate:false,epoch:proof.epoch,botStartAuthorized:false});
  }
  check(fields(input,action==='acquire'?['instance']:['instance','epoch'])&&uuid(input.instance),'REQUEST_INVALID');
  if(action==='renew')check(int(input.epoch)&&input.epoch>0,'REQUEST_INVALID');
  const f=s.unresolved,live=s.lease.node&&s.lease.expiresAt>now;
  const own=!!f&&f.role===role&&f.instance===input.instance;
  if(f&&(!live||!own))return no('PREVIOUS_STOP_UNPROVEN');
  if(action==='renew'&&(!own||!live||input.epoch!==f.epoch))return no('LEASE_NOT_OWNED');
  const r=transition(s.lease,role,action,input,now);
  if(r.status!==200)return no(r.body.error);
  if(r.next){
    const n={...r.next,expiresAt:now+leaseMs};
    let pending=f;
    if(action==='acquire')pending={role,instance:input.instance,epoch:n.epoch,challenge:randomBytes(32).toString('hex')};
    s={...s,lease:n,unresolved:pending};
  }
  check(!!s.unresolved,'FENCE_STATE_INVALID');
  return yes({...r.body,expiresAt:s.lease.expiresAt,challenge:s.unresolved.challenge,botStartAuthorized:false});
}
// Exact synthetic directory only. DB transactions commit the fence and lease
// together, so coordinator restart cannot forget the unresolved predecessor.
export function openLab(root,{pins,leaseMs=LEASE_MS,clock=Date.now}){
  check(realpathSync(root)===root&&basename(root).startsWith('sentinel5a-'),'LAB_PATH');
  const st=lstatSync(root);check(st.isDirectory()&&!st.isSymbolicLink()&&(st.mode&0o077)===0&&st.uid===process.getuid(),'LAB_PATH');
  check(typeof pins?.oracle==='string'&&typeof pins?.termux==='string'&&pins.oracle!==pins.termux,'LAB_PINS');
  const file=join(root,'control.sqlite');
  const config=JSON.stringify({pins,leaseMs});
  try{closeSync(openSync(file,constants.O_WRONLY|constants.O_CREAT|constants.O_EXCL|constants.O_NOFOLLOW,0o600));}catch(e){if(e.code!=='EEXIST')throw e;}
  const fs=lstatSync(file);check(fs.isFile()&&!fs.isSymbolicLink()&&fs.nlink===1&&fs.uid===process.getuid()&&(fs.mode&0o077)===0,'LAB_PATH');
  const db=new DatabaseSync(file);try{
    db.exec('PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; CREATE TABLE IF NOT EXISTS controller(id INTEGER PRIMARY KEY CHECK(id=1),config TEXT NOT NULL,state TEXT NOT NULL)');
    db.prepare('INSERT OR IGNORE INTO controller VALUES(1,?,?)').run(config,JSON.stringify(newState()));
    check(db.prepare('SELECT config FROM controller WHERE id=1').get().config===config,'LAB_CONFIG_CHANGED');
  }catch(e){db.close();throw e;}
  return {command(role,action,input={}){
    db.exec('BEGIN IMMEDIATE');
    try{const s=JSON.parse(db.prepare('SELECT state FROM controller WHERE id=1').get().state);
      const r=decide(s,role,action,input,clock(),pins,leaseMs);db.prepare('UPDATE controller SET state=? WHERE id=1').run(JSON.stringify(r.state));db.exec('COMMIT');return r.body;
    }catch(e){db.exec('ROLLBACK');throw e;}
  },close(){db.close();}};
}
