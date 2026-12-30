import {randomBytes} from 'node:crypto';
import {mkdirSync,lstatSync,readFileSync,writeFileSync,renameSync,openSync,fsyncSync,closeSync,constants,realpathSync,existsSync,rmdirSync} from 'node:fs';
import {join} from 'node:path';
import {check} from '../supervision/src/common.mjs';
import {publicKey,databaseKey} from './descriptor.mjs';
import {keyId,publicKeyHex} from '../pair/client/checkpoint.mjs';
import {origin5d} from './remote5d.mjs';
const file=dir=>join(dir,'config.json');
export function newKeys(){
 const master=randomBytes(32),db=databaseKey(master);
 try{return {master:master.toString('hex'),keys:{oracle:randomBytes(32).toString('hex'),termux:randomBytes(32).toString('hex'),dbKeyId:keyId(db),dbPub:publicKeyHex(db),pairPub:publicKey(master)}};}
 finally{master.fill(0);db.fill(0);}
}
function privatePath(p,dir=false){
 const s=lstatSync(p);check(!s.isSymbolicLink()&&s.uid===process.getuid()&&(s.mode&0o077)===0&&(dir?s.isDirectory():s.isFile()&&s.nlink===1),'PRIVATE_PATH');
}
function read(p){privatePath(p);const fd=openSync(p,constants.O_RDONLY|constants.O_NOFOLLOW);try{return JSON.parse(readFileSync(fd,'utf8'));}finally{closeSync(fd);}}
function write(p,x,exclusive=false){
 const tmp=exclusive?p:p+'.'+randomBytes(8).toString('hex')+'.part';
 writeFileSync(tmp,JSON.stringify(x),{flag:'wx',mode:0o600,flush:true});
 if(!exclusive)renameSync(tmp,p);
 const d=openSync(join(p,'..'),constants.O_RDONLY|constants.O_DIRECTORY);try{fsyncSync(d);}finally{closeSync(d);}
}
export function configure(dir,url){
 url=origin5d(url);mkdirSync(dir,{mode:0o700});privatePath(dir,true);
 write(file(dir),{url,...newKeys()},true);write(join(dir,'count.json'),{http:0},true);
}
export function load(dir){privatePath(dir,true);check(realpathSync(dir)===dir,'PRIVATE_PATH');const c=read(file(dir));origin5d(c.url);check(/^[a-f0-9]{64}$/.test(c.master),'CONFIG');return c;}
export function lock(dir){
 const p=join(dir,'lock');mkdirSync(p,{mode:0o700});return ()=>rmdirSync(p);
}
export function charge(dir){
 const p=join(dir,'count.json'),x=read(p);check(Number.isSafeInteger(x.http)&&x.http>=0&&x.http<180,'CLIENT_BUDGET');
 write(p,{http:x.http+1});
}
export function begin(dir){
 const p=join(dir,'attempt.json');check(!existsSync(p),'CAMPAIGN_ALREADY_ATTEMPTED');write(p,{state:'attempted',at:Date.now()},true);
}
export function finish(dir){write(join(dir,'attempt.json'),{state:'complete',at:Date.now()});}
