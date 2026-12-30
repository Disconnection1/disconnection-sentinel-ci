import {randomBytes,createCipheriv,createDecipheriv,createHash,scrypt as scryptCb,timingSafeEqual} from 'node:crypto';
import {promisify} from 'node:util';
import {openSync,readSync,writeFileSync,fsyncSync,closeSync,fstatSync,lstatSync,mkdirSync,realpathSync,constants} from 'node:fs';
import {join,resolve,dirname} from 'node:path';
const scrypt=promisify(scryptCb);
export const assert=(ok,code)=>{if(!ok)throw Error(code);};
export const roleOk=r=>r==='oracle'||r==='termux';
const MAGIC=Buffer.from('DCSH01'),HEADER=34,LEN=82;
const KEYMAGIC=Buffer.from('DCHK01'), KEYLEN=39;
export const keyId=k=>createHash('sha256').update('DISCONNECTION_SENTINEL_4H_KEY_ID\0').update(k).digest('hex');
function secureDir(p,create=false){
  if(create)try{mkdirSync(p,{mode:0o700});}catch(e){if(e.code!=='EEXIST')throw e;}
  const s=lstatSync(p);assert(s.isDirectory()&&!s.isSymbolicLink()&&(s.mode&0o077)===0&&s.uid===process.getuid(),'PRIVATE_DIRECTORY_REQUIRED');return p;
}
export function rootFor(home,create=false){
  const h=realpathSync(home);
  return secureDir(join(h,'.sentinel-production-4h'),create);
}
function syncDir(p){let fd;try{fd=openSync(p,constants.O_RDONLY|constants.O_DIRECTORY);fsyncSync(fd);}finally{if(fd!==undefined)closeSync(fd);}}
function newFile(p,b,{privateFile=true}={}){
  let fd;
  try{
    fd=openSync(p,constants.O_WRONLY|constants.O_CREAT|constants.O_EXCL|constants.O_NOFOLLOW,0o600);
    if(privateFile){const s=fstatSync(fd);assert(s.isFile()&&(s.mode&0o077)===0&&s.uid===process.getuid()&&s.nlink===1,'PRIVATE_FILE_REQUIRED');}
    writeFileSync(fd,b);fsyncSync(fd);
  }finally{if(fd!==undefined)closeSync(fd);}
  // Android shared Downloads may not support directory fsync. For the
  // private key this is a hard requirement; exported envelopes must be read back.
  if(privateFile)syncDir(dirname(p));
}
function boundedFile(p,len,privateFile){
  const fd=openSync(p,constants.O_RDONLY|constants.O_NOFOLLOW|constants.O_NONBLOCK);
  try{
    const s=fstatSync(fd);
    assert(s.isFile()&&s.size===len&&(!privateFile||((s.mode&0o077)===0&&s.uid===process.getuid()&&s.nlink===1)),'KEY_FILE_INVALID');
    const b=Buffer.alloc(len);let i=0;while(i<len){const n=readSync(fd,b,i,len-i,null);assert(n>0,'KEY_FILE_INVALID');i+=n;}
    assert(readSync(fd,Buffer.alloc(1),0,1,null)===0,'KEY_FILE_INVALID');return b;
  }finally{closeSync(fd);}
}
function record(root,role,key){
  secureDir(root);assert(roleOk(role)&&Buffer.isBuffer(key)&&key.length===32,'KEY_INVALID');
  const bytes=Buffer.concat([KEYMAGIC,Buffer.from([role==='oracle'?1:2]),key]);
  try{newFile(join(root,'identity.key'),bytes);}finally{bytes.fill(0);}
}
export function load(root){
  secureDir(root);const b=boundedFile(join(root,'identity.key'),KEYLEN,true);
  try{assert(b.subarray(0,6).equals(KEYMAGIC)&&[1,2].includes(b[6]),'KEY_FILE_INVALID');
    return {role:b[6]===1?'oracle':'termux',key:Buffer.from(b.subarray(7))};
  }finally{b.fill(0);}
}
export function initialize(root,role){
  // Primary key creation only once. Standby must import the same key.
  assert(role==='oracle'||role==='termux','ROLE_INVALID');
  const key=randomBytes(32);try{record(root,role,key);return keyId(key);}finally{key.fill(0);}
}
async function derive(pass,salt){
  assert(typeof pass==='string'&&pass.length>=20&&Buffer.byteLength(pass)<=1024&&!/[\r\n\0]/.test(pass),'PASSPHRASE_INVALID');
  return scrypt(pass,salt,32,{N:65536,r:8,p:1,maxmem:96*1024**2});
}
export async function seal(key,pass){
  assert(Buffer.isBuffer(key)&&key.length===32,'KEY_INVALID');
  const salt=randomBytes(16),nonce=randomBytes(12),head=Buffer.concat([MAGIC,salt,nonce]),d=await derive(pass,salt);
  try{const c=createCipheriv('aes-256-gcm',d,nonce);c.setAAD(head);return Buffer.concat([head,c.update(key),c.final(),c.getAuthTag()]);}finally{d.fill(0);}
}
export async function unseal(b,pass){
  assert(Buffer.isBuffer(b)&&b.length===LEN&&b.subarray(0,6).equals(MAGIC),'ENVELOPE_INVALID');
  const d=await derive(pass,b.subarray(6,22));
  try{const c=createDecipheriv('aes-256-gcm',d,b.subarray(22,34));c.setAAD(b.subarray(0,HEADER));c.setAuthTag(b.subarray(-16));return Buffer.concat([c.update(b.subarray(HEADER,-16)),c.final()]);}
  catch{throw Error('ENVELOPE_AUTH');}finally{d.fill(0);}
}
const envelopePath=p=>{assert(typeof p==='string'&&p.endsWith('.dck'),'ENVELOPE_PATH');return resolve(p);};
export async function exportKey(root,path,pass){
  const {key}=load(root);try{const b=await seal(key,pass),p=envelopePath(path);newFile(p,b,{privateFile:false});
    const readback=await unseal(boundedFile(p,LEN,false),pass);try{assert(timingSafeEqual(key,readback),'ENVELOPE_MISMATCH');}finally{readback.fill(0);}
  }finally{key.fill(0);}
}
export async function verifyKey(root,path,pass){
  const k=await unseal(boundedFile(envelopePath(path),LEN,false),pass);
  try{const current=load(root);try{assert(timingSafeEqual(k,current.key),'ENVELOPE_MISMATCH');return keyId(k);}finally{current.key.fill(0);}}finally{k.fill(0);}
}
export async function importKey(root,role,path,pass,expectedId){
  assert(roleOk(role)&&/^[a-f0-9]{64}$/.test(expectedId??''),'IMPORT_ID_REQUIRED');
  const k=await unseal(boundedFile(envelopePath(path),LEN,false),pass);
  try{assert(keyId(k)===expectedId,'ENVELOPE_MISMATCH');record(root,role,k);return expectedId;}finally{k.fill(0);}
}
