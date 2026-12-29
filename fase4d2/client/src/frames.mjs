import {createHash,createCipheriv,createDecipheriv,randomBytes} from 'node:crypto';
import {gzipSync,gunzipSync} from 'node:zlib';

export const LIMIT=32*1024*1024;
export const MAX_CHAIN=48;
const MAX_PLAIN=LIMIT+512*1024, MAX_CIPHER=MAX_PLAIN+128*1024;
const MAGIC=Buffer.from('DCIL01'), HEAD=MAGIC.length+12, TAG=16;
const SQL=Buffer.from('SQLite format 3\0');
export const frameId=b=>createHash('sha256').update(b).digest('hex');
const hash=frameId;
const assert=(condition,message)=>{if(!condition)throw Error(message);};
const isHash=x=>typeof x==='string'&&/^[0-9a-f]{64}$/.test(x);
const isStream=x=>typeof x==='string'&&/^[0-9a-f]{32}$/.test(x);
const isEpoch=x=>Number.isSafeInteger(x)&&x>0;
function keyCheck(key){assert(Buffer.isBuffer(key)&&key.length===32,'KEY_INVALID');}
function databaseShape(b){
  assert(Buffer.isBuffer(b)&&b.length>=512&&b.length<=LIMIT&&b.subarray(0,16).equals(SQL),'DB_INVALID');
  const raw=b.readUInt16BE(16),page=raw===1?65536:raw;
  assert(page>=512&&page<=65536&&(page&(page-1))===0&&b.length%page===0,'DB_PAGE_INVALID');
  assert(b[18]===1&&b[19]===1,'DB_NOT_STANDALONE');
  return {page,pages:b.length/page};
}
function validMeta(m){
  assert(m&&typeof m==='object'&&!Array.isArray(m),'META_INVALID');
  const keys=['v','kind','stream','epoch','seq','parent','base','target','size','page','changed'];
  assert(Object.keys(m).length===keys.length&&keys.every(k=>Object.hasOwn(m,k)),'META_FIELDS');
  assert(m.v===1&&['full','delta'].includes(m.kind)&&isStream(m.stream)&&isEpoch(m.epoch)&&Number.isSafeInteger(m.seq)&&m.seq>=0&&m.seq<=MAX_CHAIN,'META_ID');
  assert(isHash(m.target)&&Number.isSafeInteger(m.size)&&m.size>=512&&m.size<=LIMIT,'META_SIZE');
  assert(Number.isSafeInteger(m.page)&&m.page>=512&&m.page<=65536&&(m.page&(m.page-1))===0&&m.size%m.page===0,'META_PAGE');
  assert(Number.isSafeInteger(m.changed)&&m.changed>=0&&m.changed<=m.size/m.page,'META_CHANGED');
  if(m.kind==='full')assert(m.seq===0&&m.parent===null&&m.base===null&&m.changed===m.size/m.page,'META_FULL');
  else assert(m.seq>0&&isHash(m.parent)&&isHash(m.base)&&m.base!==m.target,'META_DELTA');
}
function digestState(s){
  assert(s&&isHash(s.id)&&isHash(s.baseId)&&s.meta&&Buffer.isBuffer(s.db),'STATE_INVALID');
  validMeta(s.meta);
  assert(databaseShape(s.db).page===s.meta.page,'STATE_PAGE');
  assert(s.db.length===s.meta.size&&hash(s.db)===s.meta.target,'STATE_CORRUPT');
}
function seal(key,meta,body){
  keyCheck(key);validMeta(meta);
  const m=Buffer.from(JSON.stringify(meta)),n=Buffer.alloc(4);n.writeUInt32BE(m.length);
  const zipped=gzipSync(Buffer.concat([n,m,body]),{level:3});
  const h=Buffer.concat([MAGIC,randomBytes(12)]);
  const c=createCipheriv('aes-256-gcm',key,h.subarray(MAGIC.length),{authTagLength:TAG});
  c.setAAD(h);
  return Buffer.concat([h,c.update(zipped),c.final(),c.getAuthTag()]);
}
function unseal(key,frame){
  keyCheck(key);
  assert(Buffer.isBuffer(frame)&&frame.length>=HEAD+TAG+1&&frame.length<=MAX_CIPHER&&frame.subarray(0,MAGIC.length).equals(MAGIC),'FRAME_INVALID');
  let zip;
  try{
    const d=createDecipheriv('aes-256-gcm',key,frame.subarray(MAGIC.length,HEAD),{authTagLength:TAG});
    d.setAAD(frame.subarray(0,HEAD));d.setAuthTag(frame.subarray(-TAG));
    zip=Buffer.concat([d.update(frame.subarray(HEAD,-TAG)),d.final()]);
  }catch{throw Error('AUTH_FAILED');}
  let plain;
  try{plain=gunzipSync(zip,{maxOutputLength:MAX_PLAIN});}catch{throw Error('DECOMPRESS_FAILED');}
  assert(plain.length>=4,'PAYLOAD_INVALID');
  const n=plain.readUInt32BE(0);assert(n>0&&n<=2048&&4+n<=plain.length,'META_LENGTH');
  let meta;try{meta=JSON.parse(plain.subarray(4,4+n).toString('utf8'));}catch{throw Error('META_JSON');}
  validMeta(meta);
  const body=plain.subarray(4+n);
  assert(body.length===(meta.kind==='full'?meta.size:meta.changed*(4+meta.page)),'PAYLOAD_SIZE');
  return {meta,body,id:hash(frame)};
}
export function newStream(){return randomBytes(16).toString('hex');}
export function full(db,key,{stream,epoch}){
  const {page,pages}=databaseShape(db);
  return seal(key,{v:1,kind:'full',stream,epoch,seq:0,parent:null,base:null,target:hash(db),size:db.length,page,changed:pages},db);
}
export function delta(previous,db,key){
  digestState(previous);const {page,pages}=databaseShape(db);
  const m=previous.meta, target=hash(db);
  if(target===m.target)return null;
  assert(m.seq<MAX_CHAIN,'NEW_BASE_REQUIRED');
  assert(page===m.page,'NEW_BASE_REQUIRED');
  const old=previous.db, changed=[];
  for(let i=0;i<pages;i++){
    const start=i*page,end=start+page,b=db.subarray(start,end);
    if(end>old.length||!b.equals(old.subarray(start,end))){
      const n=Buffer.alloc(4);n.writeUInt32BE(i);changed.push(n,b);
    }
  }
  return seal(key,{v:1,kind:'delta',stream:m.stream,epoch:m.epoch,seq:m.seq+1,parent:previous.id,base:m.target,target,size:db.length,page,changed:changed.length/2},Buffer.concat(changed));
}
// No state mutation. A caller must validate the returned DB as SQLite and commit
// the new state only afterwards. Initial stream/epoch come from trusted setup,
// not the received record. A new base requires a separate explicit action.
export function apply(previous,frame,key,{stream,epoch,baseId}){
  assert(isStream(stream)&&isEpoch(epoch)&&isHash(baseId),'AUTHORITY_INVALID');
  const {meta:m,body,id}=unseal(key,frame);
  assert(m.stream===stream&&m.epoch===epoch,'AUTHORITY_MISMATCH');
  if(previous){
    digestState(previous);
    assert(previous.meta.stream===stream&&previous.meta.epoch===epoch&&previous.baseId===baseId,'STATE_AUTHORITY');
    if(id===previous.id)return {state:previous,duplicate:true};
    assert(m.kind==='delta'&&m.seq===previous.meta.seq+1&&m.parent===previous.id&&m.base===previous.meta.target,'CHAIN_MISMATCH');
    assert(m.page===previous.meta.page,'PAGE_MISMATCH');
  }else {assert(m.kind==='full','BASE_REQUIRED');assert(id===baseId,'BASE_ID_MISMATCH');}
  let db;
  if(m.kind==='full')db=Buffer.from(body);
  else {
    db=Buffer.alloc(m.size);previous.db.copy(db,0,0,Math.min(previous.db.length,db.length));
    let last=-1;
    for(let p=0;p<body.length;p+=4+m.page){
      const i=body.readUInt32BE(p);assert(i>last&&i<m.size/m.page,'PAGE_INDEX');
      body.copy(db,i*m.page,p+4,p+4+m.page);last=i;
    }
  }
  const shape=databaseShape(db);
  assert(shape.page===m.page&&hash(db)===m.target,'TARGET_HASH');
  return {state:{id,baseId,meta:m,db},duplicate:false};
}
