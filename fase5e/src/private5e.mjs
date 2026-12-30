import {randomBytes} from 'node:crypto';
import {mkdirSync,lstatSync,readFileSync,writeFileSync,renameSync,openSync,fsyncSync,closeSync,constants,realpathSync,existsSync,rmdirSync} from 'node:fs';
import {join} from 'node:path';
import {check,roleOk} from '../supervision/src/common.mjs';
import {publicKey,databaseKey} from './descriptor.mjs';
import {keyId,publicKeyHex} from '../pair/client/checkpoint.mjs';
import {origin5e} from './remote5e.mjs';
const file=dir=>join(dir,'config.json');
const hex=x=>typeof x==='string'&&/^[a-f0-9]{64}$/.test(x);
export function newKeys(){
 const master=randomBytes(32),db=databaseKey(master);
 try{return {master:master.toString('hex'),keys:{oracle:randomBytes(32).toString('hex'),termux:randomBytes(32).toString('hex'),dbKeyId:keyId(db),dbPub:publicKeyHex(db),pairPub:publicKey(master)}};}
 finally{master.fill(0);db.fill(0);}
}
export function nodeConfig(url,role,c,{local=false}={}){
 check(roleOk(role)&&hex(c.master)&&hex(c.keys?.[role]),'CONFIG_INVALID');
 const master=Buffer.from(c.master,'hex'),db=databaseKey(master);
 try{return {version:1,url:origin5e(url,{local}),role,token:c.keys[role],master:c.master,dbKeyId:keyId(db),dbPub:publicKeyHex(db),pairPub:publicKey(master)};}
 finally{master.fill(0);db.fill(0);}
}
function privatePath(p,dir=false){
 const s=lstatSync(p);check(!s.isSymbolicLink()&&s.uid===process.getuid()&&(s.mode&0o077)===0&&(dir?s.isDirectory():s.isFile()&&s.nlink===1&&s.size<=16384),'PRIVATE_PATH');
}
export function readPrivate(p){privatePath(p);const fd=openSync(p,constants.O_RDONLY|constants.O_NOFOLLOW);try{return JSON.parse(readFileSync(fd,'utf8'));}finally{closeSync(fd);}}
export function writePrivate(p,x,exclusive=true){
 const tmp=exclusive?p:p+'.'+randomBytes(8).toString('hex')+'.part';
 writeFileSync(tmp,JSON.stringify(x),{flag:'wx',mode:0o600,flush:true});
 if(!exclusive)renameSync(tmp,p);
 const d=openSync(join(p,'..'),constants.O_RDONLY|constants.O_DIRECTORY);try{fsyncSync(d);}finally{closeSync(d);}
}
export function validateNode(c,{local=false}={}){
 check(c&&Object.keys(c).length===8&&c.version===1&&roleOk(c.role)&&hex(c.token)&&hex(c.master),'CONFIG_INVALID');
 const d=nodeConfig(c.url,c.role,{master:c.master,keys:{[c.role]:c.token}},{local});
 check(['dbKeyId','dbPub','pairPub'].every(k=>c[k]===d[k]),'CONFIG_KEY_MISMATCH');return d;
}
function init(dir){mkdirSync(dir,{mode:0o700});privatePath(dir,true);check(realpathSync(dir)===dir,'PRIVATE_PATH');}
export function configure(dir,url){
 const c=newKeys();origin5e(url);init(dir);
 // Provisioning envelope is local to the administrator, not the nodes.
 writePrivate(file(dir),nodeConfig(url,'termux',c));
 writePrivate(join(dir,'oracle-config.json'),nodeConfig(url,'oracle',c));
 writePrivate(join(dir,'worker-secret.json'),c.keys);
 writePrivate(join(dir,'count.json'),{http:0});
}
export function importOracle(dir,source){
 const c=validateNode(readPrivate(source));check(c.role==='oracle','ROLE_INVALID');
 init(dir);writePrivate(file(dir),c);writePrivate(join(dir,'count.json'),{http:0});
}
export function load(dir){privatePath(dir,true);check(realpathSync(dir)===dir,'PRIVATE_PATH');return validateNode(readPrivate(file(dir)));}
export function workerSecret(dir){privatePath(dir,true);check(load(dir).role==='termux','ROLE_INVALID');return readPrivate(join(dir,'worker-secret.json'));}
export function oracleFile(dir){privatePath(dir,true);const p=join(dir,'oracle-config.json');check(validateNode(readPrivate(p)).role==='oracle','ROLE_INVALID');return p;}
export function lock(dir){
 const p=join(dir,'lock');mkdirSync(p,{mode:0o700});return ()=>rmdirSync(p);
}
export function charge(dir){
 const p=join(dir,'count.json'),x=readPrivate(p);check(Number.isSafeInteger(x.http)&&x.http>=0&&x.http<240,'CLIENT_BUDGET');writePrivate(p,{http:x.http+1},false);
}
export function begin(dir){
 const p=join(dir,'attempt.json');check(!existsSync(p),'CAMPAIGN_ALREADY_ATTEMPTED');writePrivate(p,{state:'attempted',at:Date.now()});
}
export function finish(dir){writePrivate(join(dir,'attempt.json'),{state:'complete',at:Date.now()},false);}
