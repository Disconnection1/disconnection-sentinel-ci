// Internal test subprocess. All input is synthetic and passed over stdin.
import {readFileSync} from 'node:fs';
import {join} from 'node:path';
import {queue} from '../../src/journal.mjs';
import {fakeRemote} from '../../src/fake-remote.mjs';
import {drainOnce} from '../../src/drain.mjs';
const input=JSON.parse(readFileSync(0,'utf8'));
const {root,authority,phase,action,now}=input,key=Buffer.from(input.key,'hex');
const kill=stage=>{if(stage===phase)process.kill(process.pid,'SIGKILL');};
const q=await queue(join(root,'queue.db'),key,authority);
try{
  if(action==='enqueue')await q.enqueue(Buffer.from(input.frame,'base64'),kill);
  else{
    const remote=fakeRemote(join(root,'remote.db'),authority);
    try{await drainOnce(q,remote,authority,{now,hook:kill});}finally{remote.close();}
  }
}finally{q.close();}
process.exitCode=99; // expected kill did not run
