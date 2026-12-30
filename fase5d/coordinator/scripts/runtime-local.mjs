// CI only: real workerd, local SQLite Durable Object and emulated R2 storage.
// No Cloudflare account or remote binding.
import {mkdtemp,cp,writeFile,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join,dirname} from 'node:path';
import {fileURLToPath} from 'node:url';
import {spawn} from 'node:child_process';
import {createServer} from 'node:net';
import {once} from 'node:events';
import {setTimeout as delay} from 'node:timers/promises';
import {newKeys} from '../../src/private5d.mjs';
import {api} from '../../src/remote5d.mjs';
import {campaign} from '../../src/campaign5d.mjs';
import {PROTOCOL} from '../src/protocol.mjs';
const here=dirname(fileURLToPath(import.meta.url)),root=await mkdtemp(join(tmpdir(),'sentinel-5d-runtime-'));
const c=newKeys(),master=Buffer.from(c.master,'hex');
let child,exited,logs='';
try{
 const s=createServer();s.listen(0,'127.0.0.1');await once(s,'listening');const port=s.address().port;await new Promise(r=>s.close(r));const url='http://127.0.0.1:'+port;
 await cp(join(here,'../src'),join(root,'src'),{recursive:true});
 const cfg={name:'sentinel-5d-local-test',main:'src/local-index.mjs',compatibility_date:'2026-12-30',workers_dev:false,preview_urls:false,vars:{PILOT_MODE:'synthetic'},durable_objects:{bindings:[{name:'SENTINEL',class_name:'Sentinel5d'}]},migrations:[{tag:'5d-v1',new_sqlite_classes:['Sentinel5d']}],r2_buckets:[{binding:'REPLICA_R2',bucket_name:'sentinel-5d-local-test',remote:false}]};
 await writeFile(join(root,'wrangler.json'),JSON.stringify(cfg),{mode:0o600});
 await writeFile(join(root,'.dev.vars'),"PILOT_KEYS='"+JSON.stringify(c.keys)+"'\n",{mode:0o600});
 const env=Object.fromEntries(Object.entries(process.env).filter(([k])=>!/^CLOUDFLARE_|^CF_|^WRANGLER_/.test(k)));
 child=spawn(process.execPath,[join(here,'../node_modules/wrangler/bin/wrangler.js'),'dev','--config',join(root,'wrangler.json'),'--local','--ip','127.0.0.1','--port',String(port),'--persist-to',join(root,'state')],{cwd:root,env:{...env,CI:'true',WRANGLER_SEND_METRICS:'false'},stdio:['ignore','pipe','pipe']});
 let done=false;exited=new Promise(r=>{child.once('close',()=>{done=true;r();});child.once('error',()=>{done=true;r();});});
 for(const stream of [child.stdout,child.stderr])stream.on('data',b=>{logs=(logs+b.toString()).slice(-12000);});
 let ready=false;
 for(let i=0;i<120&&!done;i++){try{const res=await fetch(url+'/health',{signal:AbortSignal.timeout(1000)});const v=await res.json();if(res.ok&&v.protocol===PROTOCOL&&v.botStartAuthorized===false){ready=true;break;}}catch{}await delay(250);}
 if(!ready)throw Error('WORKERD_START_FAILED');
 const result=await campaign({api:api({url,keys:c.keys,local:true}),master,report:console.log});
 if(result.rows!==2||result.status.epoch!==3||result.botStartAuthorized!==false)throw Error('RUNTIME_ASSERTION');
 console.log('SENTINEL 5D · WORKERD LOCAL OK · R2 LOCAL · SIN DESPLIEGUE');
}catch(e){
 console.error('SENTINEL 5D RUNTIME ERROR:',/^[A-Z0-9_]{1,80}$/.test(e.message)?e.message:'RUNTIME_FAILURE');
 // Redact every generated secret and private key before diagnostics.
 for(const secret of [c.master,...Object.values(c.keys)])logs=logs.replaceAll(secret,'[REDACTED]');
 console.error(logs.slice(-5000));process.exitCode=1;
}finally{
 master.fill(0);
 if(child&&child.exitCode===null){child.kill('SIGTERM');await Promise.race([exited,delay(3000)]);if(child.exitCode===null){child.kill('SIGKILL');await exited;}}
 await rm(root,{recursive:true,force:true});
}
