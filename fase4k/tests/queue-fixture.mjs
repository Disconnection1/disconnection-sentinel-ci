import {mkdirSync,readFileSync,writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {randomBytes} from 'node:crypto';
import {synthetic} from './source-fixture.mjs';
import {sourceAt} from '../src/source.mjs';
import {newConfig,openQueue,stageKey} from '../src/queue.mjs';
import {createRun} from '../src/private-run.mjs';
import {capture} from '../src/capture.mjs';
import {fixture,instance} from './fixture.mjs';
export async function lab({mode='synthetic',large=false}={}){
  const f=fixture(),s=synthetic({large}),source=sourceAt(s.home),dir=join(s.home,'queue');
  mkdirSync(dir,{mode:0o700});
  const remote=f.remote('oracle'),owner=instance(),grant=await remote.lease('acquire',{instance:owner});
  const key=mode==='stage'?stageKey(f.aes):Buffer.from(f.aes);
  const config=newConfig(source,key,{mode,node:'oracle',instance:owner,epoch:grant.epoch});
  let q=openQueue(dir,{source,mode,key,config,create:true});
  return {f,s,source,dir,key,config,remote,get q(){return q;},
    reopen(){q.close();q=openQueue(dir,{source,mode,key});return q;},
    async raw(){const run=createRun(s.home);try{return (await capture(s.home,run.dir,source)).bytes;}finally{run.close();}},
    async append(){const b=await this.raw();try{return q.append(b,f.now());}finally{b.fill(0);}},
    close(){q.close();key.fill(0);s.close();f.close();}
  };
}
