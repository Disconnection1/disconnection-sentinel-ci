// A separate process owns exactly one synthetic child. NO arbitrary command,
// real PID, PM2, production bot, session, network, or Oracle credentials.
import {forkLab} from './lab-process.mjs';
import {generateKeyPairSync,randomUUID} from 'node:crypto';
import {realpathSync,lstatSync,openSync,writeFileSync,fsyncSync,closeSync,renameSync} from 'node:fs';
import {join,basename} from 'node:path';
import {bootMs,check,roleOk,uuid,int,LAB,safeCode} from './common.mjs';
import {createFence} from './fence.mjs';
import {signStop} from './stop-proof.mjs';
const [root,role,instance,...extra]=process.argv.slice(2);
check(!extra.length&&roleOk(role)&&uuid(instance)&&process.send&&realpathSync(root)===root&&basename(root).startsWith('sentinel5a-'),'LAB_CONFIG');
const st=lstatSync(root);check(st.isDirectory()&&!st.isSymbolicLink()&&(st.mode&0o077)===0&&st.uid===process.getuid(),'LAB_PATH');
const keys=generateKeyPairSync('ed25519'),fence=createFence({role,instance,policy:LAB});
let child=null,pid=null,binding=null,stopping=false,finished=false,ready=false,hello=false,pending=null,dummyReason=null;
const tell=m=>{if(process.connected)try{process.send(m,()=>{});}catch{}};
function persist(proof){
  const p=join(root,'stop-'+role+'-'+instance+'.json'),tmp=p+'.part';
  const fd=openSync(tmp,'wx',0o600);try{writeFileSync(fd,JSON.stringify(proof));fsyncSync(fd);}finally{closeSync(fd);}
  renameSync(tmp,p);const d=openSync(root,'r');try{fsyncSync(d);}finally{closeSync(d);}
}
function finish(){
  if(finished)return;finished=true;clearInterval(timer);
  // Only reached after the owned child exit event, or before any spawn.
  if(binding){try{const proof=signStop(keys.privateKey,binding,pid);persist(proof);tell({type:'proof',proof});}
    catch(e){tell({type:'error',code:safeCode(e)});}}
  // The dummy has already exited and proof is durable. Exit explicitly
  // even if an IPC stream is stuck after the controller disconnects.
  if(!process.connected){process.exit(0);return;}
  const forced=setTimeout(()=>process.exit(0),500);
  try{process.send({type:'ended'},()=>{clearTimeout(forced);process.exit(0);});}catch{clearTimeout(forced);process.exit(0);}
}
function stop(reason){
  if(stopping)return;stopping=true;fence.halt(reason);tell({type:'stopping',reason});
  if(!child){finish();return;}
  // The OS-owned ChildProcess handle is the only kill target. Never an
  // external PID or PID from a message. Wait for actual exit, not kill().
  try{child.kill('SIGKILL');}catch{tell({type:'error',code:'DUMMY_KILL_UNCONFIRMED'});}
}
function arm(kind,tag){
  const n=bootMs();if(!fence.alive(n)||!child||pending)return stop('DUMMY_ARM_INVALID');
  const deadline=fence.info(n).deadline;
  pending={kind,tag,deadline};
  child.send({type:'deadline',deadline,tag},err=>{if(err)stop('DUMMY_IPC');});
}
function onDummy(x){
  if(stopping||finished)return;
  try{
    if(x?.type==='dummy-hello'){
      const n=bootMs();
      if(hello||ready||!int(x.bootAt)||x.bootAt>n||n-x.bootAt>LAB.maxRtt)return stop('DUMMY_HELLO_INVALID');
      hello=true;tell({type:'dummy-hello'});
      arm('start',randomUUID());return;
    }
    if(x?.type==='dummy-ready'){
      const n=bootMs();
      if(!hello||!pending||!uuid(x.tag)||x.tag!==pending.tag||x.deadline!==pending.deadline||
         !fence.alive(n)||n>=x.deadline)return stop('DUMMY_ACK_INVALID');
      const p=pending;pending=null;
      if(p.kind==='start'){if(ready)return stop('DUMMY_ACK_INVALID');ready=true;tell({type:'running',pid});}
      else{if(!ready)return stop('DUMMY_ACK_INVALID');tell({type:'renewed',tag:p.tag});}
      return;
    }
    if(x?.type==='dummy-stop'){
      const reason=safeCode({message:x.reason});
      dummyReason=reason;
      tell({type:'dummy-stop',reason});
      if(!ready)tell({type:'error',code:reason});
      // Child has disabled work; wait for actual exit. The watchdog still
      // enforces its independent local deadline and can kill if necessary.
      return;
    }
    stop('DUMMY_PROTOCOL_INVALID');
  }catch(e){stop(safeCode(e));}
}
function packet(m){
  if(stopping||finished)return;
  try{
    if(m?.type==='stop'){stop('REQUESTED');return;}
    if(m?.type==='start'){
      if(binding||!fence.grant(m.grant,m.sent,bootMs()))return stop('LEASE_REJECTED');
      binding=m.grant;
      if(!fence.activateDummy(bootMs()))return stop('LEASE_EXPIRED');
      const launch=forkLab('dummy',[],root);child=launch.child;pid=child.pid??null;
      child.once('error',()=>{tell({type:'error',code:'DUMMY_SPAWN'});if(!pid){child=null;finish();}else stop('DUMMY_ERROR');});
      child.once('exit',(code,signal)=>{
        child=null;
        tell({type:'dummy-exit',code,signal,reason:dummyReason??launch.stderrCode()??'DUMMY_EXIT'});
        if(!ready&&!stopping)tell({type:'error',code:dummyReason??launch.stderrCode()??'DUMMY_EXIT_BEFORE_READY'});
        finish();
      });
      child.on('message',onDummy);
      return;
    }
    if(m?.type==='renew'){
      if(!uuid(m.tag)||!binding||!child||!ready||pending||!fence.grant(m.grant,m.sent,bootMs(),true))return stop('RENEW_REJECTED');
      arm('renew',m.tag);return;
    }
    stop('MESSAGE_INVALID');
  }catch(e){const code=safeCode(e);tell({type:'error',code});stop(code);}
}
const timer=setInterval(()=>{try{if(binding&&!fence.alive(bootMs()))stop('LOCAL_DEADLINE');}catch{stop('BOOT_CLOCK_UNCERTAIN');}},50);
process.on('message',packet);
process.on('disconnect',()=>stop('SUPERVISOR_LOST'));
process.on('SIGTERM',()=>stop('SIGNAL'));
process.on('SIGINT',()=>stop('SIGNAL'));
tell({type:'hello',publicKey:keys.publicKey.export({type:'spki',format:'der'}).toString('hex')});
