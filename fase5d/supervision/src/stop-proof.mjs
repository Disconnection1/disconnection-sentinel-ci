// LAB ONLY. Pinned public keys belong to independent synthetic watchdogs.
// A signature is not cloud-provider proof, and cannot prove absence of a
// manually launched real bot. No production keys or network credentials.
import {createPublicKey,sign,verify,createHash} from 'node:crypto';
import {check,roleOk,uuid,hash,int,fields} from './common.mjs';
const keys=['version','role','instance','epoch','challenge','result','pid'];
const statement=x=>Buffer.from(JSON.stringify(['sentinel-5a-dummy-stop-v1',...keys.map(k=>x[k])]));
function valid(x){return fields(x,[...keys,'signature'])&&x.version===1&&roleOk(x.role)&&uuid(x.instance)&&int(x.epoch)&&x.epoch>0&&hash(x.challenge)&&
 ((x.result==='exited'&&int(x.pid)&&x.pid>0)||(x.result==='never-started'&&x.pid===null))&&typeof x.signature==='string'&&/^[a-f0-9]{128}$/.test(x.signature);}
export function signStop(privateKey,binding,pid){
  const x={version:1,role:binding.owner,instance:binding.instance,epoch:binding.epoch,challenge:binding.challenge,result:pid===null?'never-started':'exited',pid,signature:'0'.repeat(128)};
  check(valid(x),'STOP_PROOF_INVALID');x.signature=sign(null,statement(x),privateKey).toString('hex');return x;
}
export function verifyStop(x,pinned){
  check(valid(x)&&typeof pinned==='string'&&/^[a-f0-9]{88}$/.test(pinned),'STOP_PROOF_INVALID');
  try{const k=createPublicKey({key:Buffer.from(pinned,'hex'),format:'der',type:'spki'});check(k.asymmetricKeyType==='ed25519'&&verify(null,statement(x),k,Buffer.from(x.signature,'hex')),'STOP_SIGNATURE_INVALID');}
  catch{throw Error('STOP_SIGNATURE_INVALID');}
  return createHash('sha256').update(statement(x)).update(x.signature).digest('hex');
}
