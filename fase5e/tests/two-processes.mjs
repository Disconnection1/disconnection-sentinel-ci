import {fork} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {nodeConfig} from '../src/private5e.mjs';
import {check} from '../supervision/src/common.mjs';
import {childEnv} from '../supervision/src/lab-process.mjs';
import {tmpdir} from 'node:os';
import {setTimeout as sleep} from 'node:timers/promises';
export async function runTwo({url,credentials,report=()=>{},large=false}){
 const children=[];
 function start(role){
  const child=fork(fileURLToPath(new URL('./role-runner.mjs',import.meta.url)),[],{env:childEnv(tmpdir()),execArgv:[],stdio:['ignore','ignore','pipe','ipc']});
  children.push(child);child.stderr.resume();
  const result=new Promise((resolve,reject)=>{
   let received=null;
   child.on('message',m=>{if(m.event)report(m.event);else if(m.error)received=Error(m.error);else if(m.result)received=m.result;});
   child.once('error',()=>reject(Error('ROLE_SPAWN')));
   child.once('exit',(code)=>{if(code===0&&received&&!(received instanceof Error))resolve(received);else reject(received instanceof Error?received:Error('ROLE_EXIT'));});
  });
  child.send({config:nodeConfig(url,role,credentials,{local:true}),large});
  return result;
 }
 let timer;
 try{
  const result=await Promise.race([Promise.all([start('termux'),start('oracle')]),new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error('ROLE_TRIAL_TIMEOUT')),120000);})]);
  check(children[0].pid!==children[1].pid&&result.every(r=>r.rows===2&&r.status.epoch===3&&r.botStartAuthorized===false),'ROLE_RESULT');
  return result;
 }finally{clearTimeout(timer);for(const c of children){if(c.exitCode===null&&c.signalCode===null)c.kill('SIGTERM');}if(children.some(c=>c.exitCode===null&&c.signalCode===null)){await sleep(1000);for(const c of children)if(c.exitCode===null&&c.signalCode===null)c.kill('SIGKILL');}}
}
