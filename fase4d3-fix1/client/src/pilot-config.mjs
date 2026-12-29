import {randomBytes} from 'node:crypto';
import {mkdirSync,lstatSync,openSync,closeSync,readFileSync,writeFileSync} from 'node:fs';
import {dirname} from 'node:path';
import {isPilotOrigin,PILOT_PROTOCOL} from '../../coordinator/src/pilot-policy.mjs';
const isKey=x=>typeof x==='string'&&/^[a-f0-9]{64}$/.test(x);
function verify(x){
  if(x?.protocol!==PILOT_PROTOCOL||!isPilotOrigin(x.origin)||!isKey(x.oracle)||!isKey(x.termux)||x.oracle===x.termux)throw Error('PILOT_CONFIG_INVALID');
  return x;
}
function privateFile(path){
  const s=lstatSync(path);
  if(!s.isFile()||s.isSymbolicLink()||s.size>4096||(s.mode&0o077)!==0)throw Error('PILOT_PERMISSIONS');
}
export function configure(path,origin){
  if(!isPilotOrigin(origin))throw Error('PILOT_HOST_REQUIRED');
  mkdirSync(dirname(path),{recursive:true,mode:0o700});
  const d=lstatSync(dirname(path));
  if(!d.isDirectory()||d.isSymbolicLink()||(d.mode&0o077)!==0)throw Error('PILOT_PERMISSIONS');
  const config=verify({protocol:PILOT_PROTOCOL,origin:new URL(origin).origin,oracle:randomBytes(32).toString('hex'),termux:randomBytes(32).toString('hex')});
  let fd;try{fd=openSync(path,'wx',0o600);writeFileSync(fd,JSON.stringify(config));}finally{if(fd!==undefined)closeSync(fd);}
  privateFile(path);return true;
}
export function loadConfig(path){
  const d=lstatSync(dirname(path));
  if(!d.isDirectory()||d.isSymbolicLink()||(d.mode&0o077)!==0)throw Error('PILOT_PERMISSIONS');
  privateFile(path);return verify(JSON.parse(readFileSync(path,'utf8')));
}
