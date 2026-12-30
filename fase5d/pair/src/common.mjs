import {createHash,createPrivateKey,createPublicKey,hkdfSync,sign,verify} from 'node:crypto';
import {keyId} from '../client/custody.mjs';
export const MiB=1024**2,MAX_FILES=30001,MAX_SESSION=128*MiB,MAX_FILE=16*MiB,MAX_TOTAL=144*MiB,MAX_MANIFEST=8*MiB,MAX_WINDOW=8000;
export const check=(x,code='CHECK_FAILED')=>{if(!x)throw Error(code);};
export const digest=()=>createHash('sha256');
export const hash=b=>digest().update(b).digest('hex');
const isHash=s=>typeof s==='string'&&/^[0-9a-f]{64}$/.test(s);
const uuid=s=>typeof s==='string'&&/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(s);
const int=n=>Number.isSafeInteger(n)&&n>=0;
const fields=(x,keys)=>!!x&&typeof x==='object'&&!Array.isArray(x)&&Object.keys(x).length===keys.length&&keys.every(k=>Object.hasOwn(x,k));
const meta=['format','kind','session','pairId','node','identity','startAt','snapshotStartAt','snapshotEndAt','afterAt','windowMs','holdMs','dbMs','dbTables','dbHash','sessionFiles','jsonFiles','auxFiles','sessionBytes','totalBytes','files'];
export function validPath(p){
  return p==='db/disconnection.db'||typeof p==='string'&&p.length<=1024&&!/[\\\x00-\x1f\x7f]/.test(p)&&p.startsWith('session/')&&p.split('/').every(x=>x&&x!=='.'&&x!=='..')&&p.split('/').length<=8;
}
export function derive(master,context){
  check(Buffer.isBuffer(master)&&master.length===32,'KEY_INVALID');
  return Buffer.from(hkdfSync('sha256',master,Buffer.from('sentinel-4l1-local-stage-v1'),Buffer.from(context),32));
}
export const encryptionKey=master=>derive(master,'pair-archive-aes-gcm-DO-NOT-PUBLISH');
function privateKey(master){
  const b=derive(master,'pair-manifest-ed25519-DO-NOT-PUBLISH'),der=Buffer.concat([Buffer.from('302e020100300506032b657004220420','hex'),b]);
  try{return createPrivateKey({key:der,format:'der',type:'pkcs8'});}finally{b.fill(0);der.fill(0);}
}
const statement=m=>Buffer.from(JSON.stringify(['sentinel-4l1-local-pair-v1',...meta.map(k=>m[k])]));
// No caller-controlled fields or directory prefixes outside DB and session.
export function validateManifest(m){
  check(fields(m,[...meta,'proof'])&&m.format===2&&m.kind==='full'&&m.session==='coordinated-v3-auth-gate'&&uuid(m.pairId)&&['oracle','termux'].includes(m.node)&&isHash(m.identity),'MANIFEST_INVALID');
  check([m.startAt,m.snapshotStartAt,m.snapshotEndAt,m.afterAt,m.windowMs,m.holdMs,m.dbMs,m.dbTables].every(int)&&
    m.startAt<=m.snapshotStartAt&&m.snapshotStartAt<=m.snapshotEndAt&&m.snapshotEndAt<=m.afterAt&&m.afterAt-m.startAt<=MAX_WINDOW+2000&&
    m.windowMs<=MAX_WINDOW&&Math.abs((m.afterAt-m.startAt)-m.windowMs)<=2000&&m.holdMs<=8000&&m.windowMs<=m.holdMs+100&&m.dbMs<=3000&&m.dbMs<=m.windowMs&&Math.abs(m.snapshotEndAt-m.snapshotStartAt-m.dbMs)<=1000&&m.dbTables>0&&isHash(m.dbHash),'PAIR_WINDOW_INVALID');
  check(typeof m.proof==='string'&&/^[0-9a-f]{128}$/.test(m.proof)&&Array.isArray(m.files)&&m.files.length>=2&&m.files.length<=MAX_FILES,'MANIFEST_INVALID');
  const seen=new Set();let total=0,sessionFiles=0,jsonFiles=0,auxFiles=0,sessionBytes=0,db=null,last='';
  for(const f of m.files){
    check(fields(f,['path','bytes','sha256'])&&validPath(f.path)&&f.path>last&&!seen.has(f.path)&&int(f.bytes)&&(!f.path.endsWith('.json')||f.bytes>0)&&f.bytes<=MAX_FILE&&isHash(f.sha256),'MANIFEST_FILE_INVALID');
    last=f.path;seen.add(f.path);total+=f.bytes;
    if(f.path==='db/disconnection.db')db=f;
    else{sessionFiles++;if(f.path.endsWith('.json'))jsonFiles++;else auxFiles++;sessionBytes+=f.bytes;}
    check(total<=MAX_TOTAL&&sessionBytes<=MAX_SESSION,'PAIR_LIMIT');
  }
  for(const p of seen){const parts=p.split('/');for(let i=1;i<parts.length;i++)check(!seen.has(parts.slice(0,i).join('/')),'MANIFEST_COLLISION');}
  check(db&&db.sha256===m.dbHash&&db.bytes>=512&&seen.has('session/creds.json')&&m.sessionFiles===sessionFiles&&m.jsonFiles===jsonFiles&&m.auxFiles===auxFiles&&m.sessionBytes===sessionBytes&&m.totalBytes===total,'PAIR_MISMATCH');
  return m;
}
export function signManifest(master,m){
  const v={...m,identity:keyId(master),proof:'0'.repeat(128)};validateManifest(v);
  v.proof=sign(null,statement(v),privateKey(master)).toString('hex');return v;
}
export function verifyManifest(master,m){
  validateManifest(m);check(m.identity===keyId(master),'PAIR_IDENTITY');
  check(verify(null,statement(m),createPublicKey(privateKey(master)),Buffer.from(m.proof,'hex')),'PAIR_SIGNATURE');return m;
}
