import {forkLab} from './lab-process.mjs';
import {randomUUID} from 'node:crypto';
import {mkdtempSync,realpathSync,chmodSync,rmSync,readFileSync,lstatSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {check,bootMs,LAB,safeCode} from './common.mjs';
import {createFence} from './fence.mjs';
import {openLab} from './control.mjs';
export function labRoot(){
  const root=realpathSync(mkdtempSync(join(tmpdir(),'sentinel5a-')));chmodSync(root,0o700);return root;
}
export async function launchWatchdog(root,role,instance=randomUUID()){
  const launch=forkLab('watchdog',[root,role,instance],root),child=launch.child;
  let exit=false,failure=null;const msgs=[],waiters=new Set();
  function settle(w,m,e){clearTimeout(w.timer);waiters.delete(w);if(e)w.reject(e);else w.resolve(m);}
  function receive(m){msgs.push(m);if(m?.type==='error'){failure=Error(safeCode({message:m.code}));for(const w of [...waiters])if(w.type!=='proof')settle(w,null,failure);}for(const w of [...waiters])if(w.type===m.type&&w.match(m))settle(w,m);}
  child.on('message',receive);
  const ended=new Promise(resolve=>{const done=()=>{if(exit)return;exit=true;for(const w of [...waiters])settle(w,null,failure??Error(launch.stderrCode()??'WATCHDOG_CLOSED'));resolve();};child.once('exit',done);child.once('close',done);});
  child.on('error',()=>{failure=Error('WATCHDOG_SPAWN');for(const w of [...waiters])settle(w,null,failure);});
  function wait(type,ms=7000,match=()=>true){
    const m=msgs.find(x=>x.type===type&&match(x));if(m)return Promise.resolve(m);
    if(exit||failure)return Promise.reject(failure??Error('WATCHDOG_CLOSED'));
    return new Promise((resolve,reject)=>{const w={type,match,resolve,reject};w.timer=setTimeout(()=>settle(w,null,Error('WATCHDOG_WAIT_TIMEOUT')),ms);waiters.add(w);});
  }
  function send(message){check(!exit&&child.connected,'WATCHDOG_CLOSED');return new Promise((res,rej)=>child.send(message,e=>e?rej(Error('WATCHDOG_IPC')):res()));}
  const proofPath=join(root,'stop-'+role+'-'+instance+'.json');
  function proof(){const s=lstatSync(proofPath);check(s.isFile()&&!s.isSymbolicLink()&&(s.mode&0o077)===0&&s.size<2048,'STOP_FILE_INVALID');return JSON.parse(readFileSync(proofPath,'utf8'));}
  async function close(){
    if(!exit){
      // These signals address ONLY our own dummy watchdog, never an external PID.
      try{child.kill('SIGCONT');}catch{}
      try{if(child.connected)await send({type:'stop'});}catch{}
      let timeout;try{await Promise.race([ended,new Promise((_,rej)=>timeout=setTimeout(()=>rej(Error('WATCHDOG_CLOSE_TIMEOUT')),7000))]);}
      catch{try{child.kill('SIGKILL');}catch{}await ended;}finally{clearTimeout(timeout);}
    }
  }
  try{const h=await wait('hello');return {role,instance,publicKey:h.publicKey,send,wait,proof,ended,close,
    interrupt(){if(child.connected)child.disconnect();},suspend(){check(child.kill('SIGSTOP'),'LAB_SIGNAL');},resume(){check(child.kill('SIGCONT'),'LAB_SIGNAL');},
    crash(){check(child.kill('SIGKILL'),'LAB_SIGNAL');},get exited(){return exit;},get messages(){return [...msgs];}};}
  catch(e){await close();throw e;}
}
// Only synthetic transport. The RPC deadline includes the complete response.
// A timed out acquire may have succeeded remotely: never assume otherwise.
export async function timedRpc(request,action,input,ms=LAB.maxRtt){
  const sent=bootMs(),ctl=new AbortController();let timer;
  try{
    const result=await Promise.race([Promise.resolve().then(()=>request(action,input,ctl.signal)),new Promise((_,rej)=>{timer=setTimeout(()=>{ctl.abort();rej(Error('RPC_TIMEOUT'));},ms);})]);
    const received=bootMs();check(received>=sent&&received-sent<=ms,'RPC_LATENCY');return {grant:result,sent,received};
  }finally{clearTimeout(timer);}
}
export function makeSupervisor({watchdog,request,policy=LAB,prepare=async()=>{}}){
  const f=createFence({role:watchdog.role,instance:watchdog.instance,policy});
  let busy=false,stopping=false,armed=false,interval=null,reason=null;
  async function stop(why='STOP_REQUESTED'){
    if(stopping)return;stopping=true;reason=why;clearInterval(interval);f.halt(why);
    try{await watchdog.send({type:'stop'});}catch{}
    // Never issue stopped or release based on a successful send/kill.
  }
  async function start(){
    check(!busy&&!armed&&!stopping,'SUPERVISOR_STATE');busy=true;
    try{
      const p=await timedRpc(request,'acquire',{instance:watchdog.instance},policy.maxRtt);
      check(!stopping&&f.grant(p.grant,p.sent,p.received),'ACQUIRE_REJECTED');
      await prepare(p.grant);
      // A restore can take longer than the RPC window. Re-read the exact
      // reservation, never extend it or use an old timestamp for watchdog IPC.
      const q=await timedRpc(request,'acquire',{instance:watchdog.instance},policy.maxRtt);
      check(q.grant.ok===true&&['owner','instance','epoch','challenge','expiresAt'].every(k=>q.grant[k]===p.grant[k]),'RESERVATION_CHANGED');
      check(!stopping&&f.activateDummy(bootMs()),'START_WINDOW_CLOSED');
      await watchdog.send({type:'start',grant:q.grant,sent:q.sent});
      await watchdog.wait('running',Math.max(3000,policy.maxRtt*3));
      check(!stopping&&f.alive(bootMs()),'START_WINDOW_CLOSED');armed=true;
      return true;
    }catch(e){await stop(safeCode(e));throw e;}finally{busy=false;}
  }
  async function renew(){
    if(stopping||busy||!armed)return false;
    busy=true;try{
      const n=bootMs(),info=f.info(n);check(info.state==='active','LOCAL_DEADLINE');
      const p=await timedRpc(request,'renew',{instance:watchdog.instance,epoch:info.epoch},policy.maxRtt);
      check(!stopping&&f.grant(p.grant,p.sent,p.received,true),'RENEW_REJECTED');
      const tag=randomUUID();await watchdog.send({type:'renew',grant:p.grant,sent:p.sent,tag});
      await watchdog.wait('renewed',policy.maxRtt,x=>x.tag===tag);
      check(!stopping&&f.alive(bootMs()),'LOCAL_DEADLINE');return true;
    }catch(e){await stop(safeCode(e));return false;}finally{busy=false;}
  }
  function monitor(){
    check(armed&&!stopping&&!interval,'SUPERVISOR_STATE');
    interval=setInterval(()=>{try{if(watchdog.exited||!f.alive(bootMs()))void stop('LOCAL_DEADLINE');else if(f.info(bootMs()).renewDue)void renew();}catch{void stop('BOOT_CLOCK_UNCERTAIN');}},100);
    interval.unref?.();
  }
  async function confirm(){
    // Only a durable, signed proof generated after observed child exit can
    // clear the remote fence. Verify with the coordinator's pinned key.
    let timer;try{await Promise.race([watchdog.ended,new Promise((_,rej)=>timer=setTimeout(()=>rej(Error('STOP_UNCONFIRMED')),7000))]);}finally{clearTimeout(timer);}
    const proof=watchdog.proof();const r=await timedRpc(request,'stopped',proof,policy.maxRtt);
    check(r.grant.ok===true&&r.grant.stopped===true&&r.grant.epoch===proof.epoch,'STOP_NOT_ACCEPTED');return r.grant;
  }
  return {start,renew,monitor,stop,confirm,get reason(){return reason;},get productionStartAuthorized(){return false;}};
}
export async function setupLab({leaseMs=5000,clock=Date.now}={}){
  const root=labRoot();let oracle,termux,coordinator;
  try{
    oracle=await launchWatchdog(root,'oracle');termux=await launchWatchdog(root,'termux');
    const pins={oracle:oracle.publicKey,termux:termux.publicKey};
    const options={pins,leaseMs,clock};coordinator=openLab(root,options);
    return {root,oracle,termux,pins,command:(...a)=>coordinator.command(...a),
      reopen(){coordinator.close();coordinator=openLab(root,options);},
      async close(){await Promise.all([oracle.close(),termux.close()]);coordinator.close();rmSync(root,{recursive:true,force:true});}};
  }catch(e){await oracle?.close();await termux?.close();coordinator?.close();rmSync(root,{recursive:true,force:true});throw e;}
}
