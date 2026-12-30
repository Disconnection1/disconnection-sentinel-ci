import {mkdir,writeFile,cp,rm} from 'node:fs/promises';
import {join} from 'node:path';
import {randomBytes} from 'node:crypto';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {setTimeout as sleep} from 'node:timers/promises';
import {synthetic} from './source-fixture.mjs';
import {sourceAt} from '../src/source.mjs';
import {createRun} from '../src/private-run.mjs';
import {capture} from '../src/capture.mjs';
import {capturePair,sealPair} from '../src/pair.mjs';
import {processIdentity,claimCheckpoint} from '../src/checkpoint-client.mjs';
import {hash} from '../src/common.mjs';
import {childEnv} from '../../supervision/src/lab-process.mjs';
export async function lab({large=false,realMailbox=false,sessionCount=2,payloadBytes=0,auxCount=0,legacy=false,recoveredDir=null}={}){
  if(recoveredDir&&!realMailbox)throw Error('RECOVERED_FIXTURE_REQUIRES_GATE');
  const s=synthetic({large,recoveredDir}),home=s.home,stage=join(home,'stage'),restore=join(home,'restore'),project=join(home,'DISCONNECTION'),key=randomBytes(32),source=sourceAt(home);
  let run,child;
  try{
    await mkdir(restore,{mode:0o700});run=createRun(home);
    const credentials=JSON.stringify({registered:true,noiseKey:{synthetic:true},signedIdentityKey:{synthetic:true}});
    let identity={pid:'123',root:project,start:'fake'};
    if(realMailbox){
      const modules=join(project,'src/sentinel'),sess=join(project,'session');
      await mkdir(modules,{recursive:true});await mkdir(sess,{mode:0o700});
      await cp(new URL(legacy?'../fixture-runtime/':'../bot-src/',import.meta.url),modules,{recursive:true});
      if(recoveredDir){await cp(join(recoveredDir,'session'),sess,{recursive:true});}
      else {await writeFile(join(sess,'creds.json'),credentials,{mode:0o600});
      for(let i=0;i<sessionCount-1;i++)await writeFile(join(sess,'key-'+i+'.json'),JSON.stringify({synthetic:i,...(payloadBytes?{payload:randomBytes(payloadBytes).toString('base64')}:{})}),{mode:0o600});
      for(let i=0;i<auxCount;i++)await writeFile(join(sess,'aux-'+i+'.bin'),i===0?Buffer.alloc(0):randomBytes(1024),{mode:0o600});
      }
      const runner=join(project,'run.mjs');
      await writeFile(runner,"import {loadCheckpointSession} from './src/sentinel/checkpointRuntime.mjs';\nconst a=await loadCheckpointSession({sessionDir:'session',load:async()=>({state:{creds:{registered:true},keys:{get(){},set(){}}},saveCreds(){}})});a.checkpointConnection(true);setInterval(()=>{},1000);");
      child=spawn(process.execPath,[runner],{cwd:project,env:{...childEnv(home),HOME:home},stdio:'ignore'});
      await once(child,'spawn');identity=processIdentity(child.pid,project);
      const channel=join(home,'.config/disconnection-sentinel/auth-'+child.pid);
      for(let i=0;i<100;i++){
        try{const {lstat}=await import('node:fs/promises');if((await lstat(channel)).isDirectory())break;}catch{}
        if(child.exitCode!==null||i===99)throw Error('FIXTURE_MAILBOX_MISSING');await sleep(30);
      }
    }
    const fakeClaim=async({stage:dest})=>{
      const p=join(dest,'session');await mkdir(p,{mode:0o700,recursive:true});await mkdir(join(dest,'db'),{mode:0o700});
      const files=[['creds.json',credentials],...Array.from({length:sessionCount-1},(_,i)=>['key-'+i+'.json',JSON.stringify({synthetic:i})]),...Array.from({length:auxCount},(_,i)=>['aux-'+i+'.bin',i===0?Buffer.alloc(0):Buffer.from([0,2,255])])];
      for(const [name,body] of files)await writeFile(join(p,name),body,{mode:0o600});
      const startAt=Date.now(),data=await capture(home,run.dir,source),afterAt=Date.now();
      await writeFile(join(dest,'db/disconnection.db'),data.bytes,{mode:0o600});
      const result={files:files.length,bytes:files.reduce((n,[,v])=>n+Buffer.byteLength(v),0),holdMs:afterAt-startAt,windowMs:afterAt-startAt,dbMs:afterAt-startAt,startAt,snapshotStartAt:startAt,snapshotEndAt:afterAt,afterAt,dbHash:hash(data.bytes),dbBytes:data.bytes.length,dbTables:2,sourceDev:String(source.dev),sourceIno:String(source.ino)};
      data.bytes.fill(0);return result;
    };
    const claim=realMailbox?claimCheckpoint:fakeClaim;
    const base={home,source,identity,role:'termux',master:key,stage,claim,...(realMailbox?{}:{guardProcess:()=>{}})};
    return {s,home,stage,restore,key,source,project,identity,child,claim,base,closeCapture:()=>run.close(),part:join(home,'pair.dcl.part'),final:join(home,'pair.dcl'),
      async pair(overrides={}){return capturePair({...base,...overrides});},
      async seal(m,overrides={}){return sealPair(stage,m,key,this.part,this.final,restore,overrides);},
      async close(){key.fill(0);if(child&&child.exitCode===null){child.kill();await once(child,'exit');}run.close();s.close();}};
  }catch(e){if(child&&child.exitCode===null){child.kill();await once(child,'exit');}run?.close();key.fill(0);s.close();throw e;}
}
