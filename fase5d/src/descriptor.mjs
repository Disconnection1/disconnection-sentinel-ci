import {createHash,createPrivateKey,createPublicKey,hkdfSync,sign,verify} from 'node:crypto';
import {check,fields,hash,uuid,int,roleOk} from '../supervision/src/common.mjs';
export const CHUNK=4*1024**2, MAX=64*1024**2, BUDGET=256*1024**2, AGE=120000;
export const digest=b=>createHash('sha256').update(b).digest('hex');
const derive=(master,label)=>Buffer.from(hkdfSync('sha256',master,'DISCONNECTION-SENTINEL-5B-LAB',label,32));
export const archiveKey=k=>derive(k,'pair-transport-only');
export const databaseKey=k=>derive(k,'db-replica-only');
function privateKey(master){
 const seed=derive(master,'descriptor-signing'),der=Buffer.concat([Buffer.from('302e020100300506032b657004220420','hex'),seed]);
 try{return createPrivateKey({key:der,format:'der',type:'pkcs8'});}finally{seed.fill(0);der.fill(0);}
}
export const publicKey=k=>createPublicKey(privateKey(k)).export({format:'der',type:'spki'}).toString('hex');
const keys=['pairId','node','instance','epoch','previous','dbHead','dbHash','tables','sessionFiles','startAt','afterAt','bytes','archiveHash','chunks'];
const statement=x=>Buffer.from(JSON.stringify(['5B-PAIR',...keys.map(k=>k==='chunks'?x.chunks.map(c=>[c.id,c.bytes]):x[k])]));
export function verifyDescriptor(x,pub){
 check(fields(x,[...keys,'proof'])&&uuid(x.pairId)&&roleOk(x.node)&&uuid(x.instance)&&int(x.epoch)&&x.epoch>0&&(x.previous===null||hash(x.previous))&&hash(x.dbHead)&&hash(x.dbHash)&&int(x.tables)&&x.tables>0&&int(x.sessionFiles)&&x.sessionFiles>0&&x.sessionFiles<=30000&&int(x.startAt)&&int(x.afterAt)&&x.afterAt>=x.startAt&&x.afterAt-x.startAt<=8000&&int(x.bytes)&&x.bytes>0&&x.bytes<=MAX&&hash(x.archiveHash)&&Array.isArray(x.chunks)&&x.chunks.length===Math.ceil(x.bytes/CHUNK)&&typeof x.proof==='string'&&/^[a-f0-9]{128}$/.test(x.proof),'DESCRIPTOR_INVALID');
 check(x.chunks.every((c,i)=>fields(c,['id','bytes'])&&hash(c.id)&&c.bytes===Math.min(CHUNK,x.bytes-i*CHUNK))&&new Set(x.chunks.map(c=>c.id)).size===x.chunks.length,'CHUNKS_INVALID');
 check(verify(null,statement(x),createPublicKey({key:Buffer.from(pub,'hex'),format:'der',type:'spki'}),Buffer.from(x.proof,'hex')),'DESCRIPTOR_AUTH');
 return digest(statement(x));
}
export function signedDescriptor(master,x){const d={...x,proof:sign(null,statement(x),privateKey(master)).toString('hex')};verifyDescriptor(d,publicKey(master));return d;}
export function fresh(d,now){return d.startAt<=d.afterAt&&d.afterAt<=now&&now-d.startAt<=AGE;}
