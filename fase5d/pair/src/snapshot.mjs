import {constants} from 'node:fs';
import {open,lstat,readdir} from 'node:fs/promises';
import {DatabaseSync} from 'node:sqlite';
import {join} from 'node:path';
import {check,hash,MAX_FILES,MAX_FILE,MAX_SESSION,validPath} from './common.mjs';
function same(a,b){return a.dev===b.dev&&a.ino===b.ino&&a.size===b.size&&a.mtimeNs===b.mtimeNs&&a.ctimeNs===b.ctimeNs;}
function priv(s,dir){check(!s.isSymbolicLink()&&(dir?s.isDirectory():s.isFile()&&s.nlink===1n)&&(s.mode&0o077n)===0n&&s.uid===BigInt(process.getuid()),'PRIVATE_PATH_REQUIRED');}
async function readEntry(root,relative){
  const p=join(root,relative),f=await open(p,constants.O_RDONLY|constants.O_NOFOLLOW|constants.O_NONBLOCK);
  let b;
  try{
    const before=await f.stat({bigint:true});priv(before,false);
    check(before.size>=0n&&before.size<=BigInt(MAX_FILE)&&(!relative.endsWith('.json')||before.size>0n),'SESSION_FILE_LIMIT');
    b=Buffer.alloc(Number(before.size)+1);let n=0;
    while(n<b.length){const r=await f.read(b,n,b.length-n,n);if(!r.bytesRead)break;n+=r.bytesRead;}
    check(n===Number(before.size)&&same(before,await f.stat({bigint:true}))&&same(before,await lstat(p,{bigint:true})),'SESSION_COPY_CHANGED');
    let obj;
    if(relative.endsWith('.json'))try{obj=JSON.parse(b.subarray(0,n).toString('utf8'));}catch{throw Error('SESSION_JSON_INVALID');}
    // Basic Baileys structure, not cryptographic validation or proof of login.
    if(relative==='creds.json')check(obj&&typeof obj==='object'&&obj.registered===true&&obj.noiseKey&&obj.signedIdentityKey,'SESSION_CREDS_INVALID');
    return {path:'session/'+relative,bytes:n,sha256:hash(b.subarray(0,n))};
  }finally{b?.fill(0);await f.close();}
}
export async function inventorySession(root){
  const files=[];let total=0,entries=0;
  async function walk(dir,rel=''){
    priv(await lstat(dir,{bigint:true}),true);
    for(const name of (await readdir(dir)).sort()){
      check(++entries<=MAX_FILES*2,'SESSION_TREE_LIMIT');
      const r=rel?rel+'/'+name:name,p=join(dir,name),s=await lstat(p,{bigint:true});
      check(!s.isSymbolicLink()&&r.split('/').length<=7,'SESSION_PATH_INVALID');
      if(s.isDirectory()){await walk(p,r);continue;}
      check(validPath('session/'+r)&&files.length<MAX_FILES-1,'SESSION_PATH_INVALID');
      const x=await readEntry(root,r);total+=x.bytes;check(total<=MAX_SESSION,'SESSION_SIZE_LIMIT');files.push(x);
    }
  }
  await walk(root);
  check(files.some(x=>x.path==='session/creds.json'),'SESSION_CREDS_MISSING');
  files.sort((a,b)=>a.path<b.path?-1:a.path>b.path?1:0);
  const jsonFiles=files.filter(f=>f.path.endsWith('.json')).length;return {files,bytes:total,jsonFiles,auxFiles:files.length-jsonFiles};
}
export async function checkSession(path){return inventorySession(path);}
export function checkDb(path){
  const db=new DatabaseSync(path,{readOnly:true,allowExtension:false});
  try{
    db.exec('PRAGMA query_only=ON; PRAGMA trusted_schema=OFF;');
    const r=db.prepare('PRAGMA integrity_check(1)').all();check(r.length===1&&r[0].integrity_check==='ok','SQLITE_INTEGRITY');
    check(!db.prepare('PRAGMA foreign_key_check').get(),'SQLITE_FOREIGN_KEYS');
    const tables=db.prepare("SELECT count(*) AS n FROM sqlite_schema WHERE type='table'").get().n;
    check(Number.isSafeInteger(tables)&&tables>0,'SQLITE_EMPTY');return tables;
  }finally{db.close();}
}
