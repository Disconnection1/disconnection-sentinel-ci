import {spawn} from 'node:child_process';
import {readFileSync,lstatSync} from 'node:fs';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {sourceAt,sameSource,check,MAX_DB} from './source.mjs';
import {removeSnapshots} from './private-run.mjs';
const defaultWorker=fileURLToPath(new URL('./capture-worker.mjs',import.meta.url));
const validCode=x=>typeof x==='string'&&/^[A-Z0-9_]{1,50}$/.test(x);
// External watchdog so even a blocked native SQLite backup does not hold a reader
// indefinitely. Only the child process we spawned is ever signalled.
export async function capture(home,dir,expected,{signal,timeoutMs=4000,worker=defaultWorker}={}){
  if(signal?.aborted)throw Error('CAPTURE_ABORT');
  const now=sourceAt(home);check(sameSource(now,expected),'SOURCE_CHANGED');
  removeSnapshots(dir);
  let unsafe=false;
  try{
    const result=await new Promise((resolve,reject)=>{
      const env={HOME:home,TMPDIR:dir,PATH:process.env.PATH??''};
      if(process.env.LD_LIBRARY_PATH)env.LD_LIBRARY_PATH=process.env.LD_LIBRARY_PATH;
      const child=spawn(process.execPath,[worker,home,dir,String(expected.dev),String(expected.ino)],{cwd:dir,env,stdio:['ignore','pipe','ignore']});
      let chunks=[],size=0,reason=null,done=false,hard=null,timer=null;
      const finish=(fn,v)=>{if(done)return;done=true;clearTimeout(timer);clearTimeout(hard);signal?.removeEventListener('abort',abort);fn(v);};
      function stop(code){
        if(reason||done)return;
        reason=code;
        try{child.kill('SIGKILL');}catch{}
        hard=setTimeout(()=>{unsafe=true;finish(reject,Error('CAPTURE_STOP_UNCONFIRMED'));},1000);
      }
      const abort=()=>stop('CAPTURE_ABORT');
      timer=setTimeout(()=>stop('CAPTURE_TIMEOUT'),timeoutMs);
      signal?.addEventListener('abort',abort,{once:true});
      if(signal?.aborted)abort();
      child.stdout.on('data',b=>{if((size+=b.length)>2048)stop('CAPTURE_OUTPUT_LIMIT');else chunks.push(b);});
      child.on('error',()=>finish(reject,Error('CAPTURE_SPAWN')));
      child.on('close',(code)=>{
        if(reason)return finish(reject,Error(reason));
        let value;try{value=JSON.parse(Buffer.concat(chunks).toString('utf8'));}catch{return finish(reject,Error('CAPTURE_PROTOCOL'));}
        if(code!==0||!value.ok)return finish(reject,Error(validCode(value.error)?value.error:'CAPTURE_FAILED'));
        finish(resolve,value);
      });
    });
    check(sameSource(sourceAt(home),expected),'SOURCE_CHANGED');
    const file=join(dir,'snapshot.db'),st=lstatSync(file);
    check(st.isFile()&&!st.isSymbolicLink()&&(st.mode&0o077)===0&&st.size===result.bytes&&st.size<=MAX_DB,'COPY_INVALID');
    const fields=['bytes','pageSize','pageCount','walBytes','captureMs','verifyMs','cpuMs','rssKiB'];
    check(fields.every(k=>Number.isSafeInteger(result[k])&&result[k]>=0)&&result.pageCount*result.pageSize===result.bytes,'CAPTURE_PROTOCOL');
    return {bytes:readFileSync(file),...Object.fromEntries(fields.filter(k=>k!=='bytes').map(k=>[k,result[k]])),size:result.bytes};
  }finally{if(!unsafe)removeSnapshots(dir);}
}
