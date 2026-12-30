import {DatabaseSync} from 'node:sqlite';
import {mkdtempSync,rmSync} from 'node:fs';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {createHash} from 'node:crypto';
import {makeEngine} from '../coordinator/src/engine.mjs';
import {makeHandler} from '../coordinator/src/http.mjs';
import {newKeys} from '../src/private5e.mjs';
import {api} from '../src/remote5e.mjs';
import {PREFIX} from '../coordinator/src/protocol.mjs';
const h=b=>createHash('sha256').update(b).digest('hex');
export function fixture({clock=Date.now}={}){
 const root=mkdtempSync(join(tmpdir(),'sentinel5e-')),path=join(root,'do.db');
 const c=newKeys(),master=Buffer.from(c.master,'hex'),raw=JSON.stringify(c.keys);
 let db,engine;
 function reopen(){db?.close();db=new DatabaseSync(path);const storage={sql:{exec(q,...a){const s=db.prepare(q);return q.startsWith('SELECT')?{toArray:()=>s.all(...a)}:(s.run(...a),{toArray:()=>[]});}},transactionSync(fn){db.exec('BEGIN IMMEDIATE');try{const r=fn();db.exec('COMMIT');return r;}catch(e){db.exec('ROLLBACK');throw e;}}};engine=makeEngine(storage,raw,clock);}
 reopen();
 const objects=new Map(),calls={put:0,get:0,head:0};
 function meta(b){return {size:b.length,checksums:{sha256:Uint8Array.from(Buffer.from(h(b),'hex')).buffer}};}
 const bucket={async head(k){calls.head++;return objects.has(k)?meta(objects.get(k)):null;},async put(k,stream,opt){calls.put++;if(objects.has(k))return null;const b=Buffer.from(await new Response(stream).arrayBuffer());if(h(b)!==opt.sha256)throw Error('CHECKSUM');objects.set(k,b);return meta(b);},async get(k){calls.get++;if(!objects.has(k))return null;const b=objects.get(k);return {...meta(b),body:new Response(b).body};}};
 const env={PILOT_MODE:'synthetic',PILOT_KEYS:raw,SENTINEL:{getByName(){return {invoke:(...x)=>engine.invoke(...x)};}},REPLICA_R2:bucket};
 const route=makeHandler({local:true}),url='http://127.0.0.1:8787';
 const transport=(url,opts)=>route(new Request(url,{...opts}),env),client=api({url,keys:c.keys,local:true,transport});
 return {client,master,credentials:c,keys:c.keys,objects,calls,env,reopen,route,transport,url,close(){master.fill(0);db.close();rmSync(root,{recursive:true,force:true});},row:()=>JSON.parse(db.prepare('SELECT state FROM campaign').get().state),corrupt:id=>objects.set(PREFIX+id,Buffer.alloc(10))};
}
