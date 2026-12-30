import {validFrame,statement as frameStatement} from './db-policy.mjs';
export const PROTOCOL='sentinel-5d-pilot-v1',PREFIX='dc-sentinel-5d-pilot-v1/',SUFFIX='.workers.dev';
export const BUDGET=Object.freeze({bytes:40*1024**2,objects:16,puts:32,gets:64,rpc:384,pairs:2});
export const CHUNK=4*1024**2,AGE=120000;
export const hash=x=>typeof x==='string'&&/^[a-f0-9]{64}$/.test(x);
export const uuid=x=>typeof x==='string'&&/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(x);
export const int=x=>Number.isSafeInteger(x)&&x>=0;
export const role=x=>x==='oracle'||x==='termux';
export const fields=(x,k)=>!!x&&typeof x==='object'&&!Array.isArray(x)&&Object.keys(x).length===k.length&&k.every(a=>Object.hasOwn(x,a));
export const check=(x,c)=>{if(!x)throw Error(c);};
export const decode=x=>Uint8Array.from(x.match(/../g)??[],v=>parseInt(v,16));
export const hex=x=>Array.from(new Uint8Array(x),v=>v.toString(16).padStart(2,'0')).join('');
export const encode=x=>new TextEncoder().encode(x);
export const digest=async x=>hex(await crypto.subtle.digest('SHA-256',typeof x==='string'?encode(x):x));
export const pub=x=>typeof x==='string'&&/^302a300506032b6570032100[a-f0-9]{64}$/.test(x);
const sig=x=>typeof x==='string'&&/^[a-f0-9]{128}$/.test(x);
async function signature(key,proof,statement,spki=true){
 check((spki?pub(key):hash(key))&&sig(proof),'SIGNATURE_INVALID');
 const k=await crypto.subtle.importKey(spki?'spki':'raw',decode(key),'Ed25519',false,['verify']);
 check(await crypto.subtle.verify('Ed25519',k,decode(proof),encode(statement)),'SIGNATURE_INVALID');
}
const descKeys=['pairId','node','instance','epoch','previous','dbHead','dbHash','tables','sessionFiles','startAt','afterAt','bytes','archiveHash','chunks'];
export async function descriptorId(d,key){
 check(fields(d,[...descKeys,'proof'])&&uuid(d.pairId)&&role(d.node)&&uuid(d.instance)&&int(d.epoch)&&d.epoch>0&&(d.previous===null||hash(d.previous))&&hash(d.dbHead)&&hash(d.dbHash)&&int(d.tables)&&d.tables>0&&d.tables<=100&&int(d.sessionFiles)&&d.sessionFiles>0&&d.sessionFiles<=100&&int(d.startAt)&&int(d.afterAt)&&d.afterAt>=d.startAt&&d.afterAt-d.startAt<=8000&&int(d.bytes)&&d.bytes>0&&d.bytes<=16*1024**2&&hash(d.archiveHash)&&Array.isArray(d.chunks)&&d.chunks.length===Math.ceil(d.bytes/CHUNK)&&sig(d.proof),'DESCRIPTOR_INVALID');
 check(d.chunks.every((c,i)=>fields(c,['id','bytes'])&&hash(c.id)&&c.bytes===Math.min(CHUNK,d.bytes-i*CHUNK))&&new Set(d.chunks.map(c=>c.id)).size===d.chunks.length,'CHUNK_INVALID');
 const body=JSON.stringify(['5B-PAIR',...descKeys.map(k=>k==='chunks'?d.chunks.map(c=>[c.id,c.bytes]):d[k])]);
 await signature(key,d.proof,body);return digest(body);
}
export async function verifyFrame(f,config){
 check(validFrame(f)&&f.keyId===config.dbKeyId&&f.seq===0&&f.parent===null&&f.bytes<=10*1024**2,'FRAME_INVALID');
 await signature(config.dbPub,f.proof,frameStatement(f),false);return true;
}
const stopKeys=['version','role','instance','epoch','challenge','result','pid'];
export async function stopId(x,key){
 check(fields(x,[...stopKeys,'signature'])&&x.version===1&&role(x.role)&&uuid(x.instance)&&int(x.epoch)&&x.epoch>0&&hash(x.challenge)&&((x.result==='exited'&&int(x.pid)&&x.pid>0)||(x.result==='never-started'&&x.pid===null))&&sig(x.signature),'STOP_PROOF_INVALID');
 const body=JSON.stringify(['sentinel-5a-dummy-stop-v1',...stopKeys.map(k=>x[k])]);
 await signature(key,x.signature,body);return digest(body+x.signature);
}
export function configOf(raw){
 let c;try{c=JSON.parse(raw);}catch{throw Error('PILOT_CONFIG');}
 check(fields(c,['oracle','termux','dbKeyId','dbPub','pairPub'])&&[c.oracle,c.termux,c.dbKeyId,c.dbPub].every(hash)&&c.oracle!==c.termux&&pub(c.pairPub),'PILOT_CONFIG');
 return c;
}
export async function authenticate(header,node,c){
 if(!role(node)||!/^Bearer [a-f0-9]{64}$/.test(header??''))return false;
 const a=await crypto.subtle.digest('SHA-256',encode(header.slice(7))),b=await crypto.subtle.digest('SHA-256',encode(c[node]));
 if(typeof crypto.subtle.timingSafeEqual==='function')return crypto.subtle.timingSafeEqual(a,b);
 // Node local fixture only; fixed length compare with no early return.
 const aa=new Uint8Array(a),bb=new Uint8Array(b);let o=0;for(let i=0;i<aa.length;i++)o|=aa[i]^bb[i];return o===0;
}
