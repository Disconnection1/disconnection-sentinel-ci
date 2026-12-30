export const PROTOCOL='sentinel-4i-v1';
export const OBJECT_NAME='disconnection-replica-4i-v1';
export const PREFIX='dc-replica4i-v1/';
export const LIMITS=Object.freeze({storage:512*1024**2,objects:512,frame:10*1024**2,chain:64*1024**2,sequence:48,controlDay:4000,statusDay:800,dataDay:8000,controlMonth:120000,statusMonth:24000,dataMonth:240000,monthA:60000,monthB:180000,maxCaptureAge:86400000,earlySkew:5000,freshAge:120000,retentionAge:86400000});
export const hash=x=>typeof x==='string'&&/^[a-f0-9]{64}$/.test(x);
export const stream=x=>typeof x==='string'&&/^[a-f0-9]{32}$/.test(x);
export const uuid=x=>typeof x==='string'&&/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(x);
export const pos=x=>Number.isSafeInteger(x)&&x>0;
export const int=x=>Number.isSafeInteger(x)&&x>=0;
export const fields=(x,ks)=>!!x&&typeof x==='object'&&!Array.isArray(x)&&Object.keys(x).length===ks.length&&ks.every(k=>Object.hasOwn(x,k));
export const metaFields=['instance','epoch','generation','stream','seq','id','parent','expectedHead','bytes','capturedAt','kind','keyId','proof'];
export const signatureFields=['instance','epoch','generation','stream','seq','id','parent','expectedHead','bytes','capturedAt','kind','keyId'];
export const metadata=(x)=>JSON.stringify(metaFields.map(k=>x[k]));
export const statement=x=>JSON.stringify([PROTOCOL,...signatureFields.map(k=>x[k])]);
export function validFrame(x,p=LIMITS){
  return fields(x,metaFields)&&uuid(x.instance)&&pos(x.epoch)&&pos(x.generation)&&stream(x.stream)&&int(x.seq)&&x.seq<=p.sequence&&hash(x.id)&&(x.parent===null||hash(x.parent))&&(x.expectedHead===null||hash(x.expectedHead))&&x.id!==x.parent&&x.id!==x.expectedHead&&pos(x.bytes)&&x.bytes<=p.frame&&int(x.capturedAt)&&x.kind==='db-only'&&hash(x.keyId)&&typeof x.proof==='string'&&/^[a-f0-9]{128}$/.test(x.proof)&&(x.seq===0?x.parent===null:hash(x.parent)&&x.expectedHead===x.parent);
}
export const configured=e=>e?.REPLICA_PROTOCOL===PROTOCOL&&hash(e?.ORACLE_TOKEN)&&hash(e?.TERMUX_TOKEN)&&e.ORACLE_TOKEN!==e.TERMUX_TOKEN&&hash(e?.REPLICA_KEY_ID)&&hash(e?.REPLICA_VERIFY_KEY)&&Boolean(e.SENTINEL)&&Boolean(e.REPLICA_R2);
export function originOk(url){
  try{const u=new URL(url);return u.protocol==='https:'&&/^disconnection-sentinel-replica\.[a-z0-9-]+\.workers\.dev$/.test(u.hostname)&&u.port===''&&!u.username&&!u.password&&!u.search&&!u.hash&&u.pathname==='/';}catch{return false;}
}
