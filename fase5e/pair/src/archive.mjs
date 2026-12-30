import {createReadStream,createWriteStream,constants} from 'node:fs';
import {open,lstat,appendFile,rename,mkdir,rmdir} from 'node:fs/promises';
import {dirname,join,resolve} from 'node:path';
import {randomBytes,createCipheriv,createDecipheriv} from 'node:crypto';
import {createGzip,createGunzip} from 'node:zlib';
import {Readable} from 'node:stream';
import {pipeline} from 'node:stream/promises';
import {check,digest,validateManifest,MAX_MANIFEST,MAX_TOTAL} from './common.mjs';
import {checkDb,checkSession} from './snapshot.mjs';

const MAGIC=Buffer.from('DCSL02'),N=12,T=16,H=MAGIC.length+N;
const MAX_ARCHIVE=MAX_TOTAL+MAX_MANIFEST+8*1024**2;
async function* payload(stage,manifest){
  const raw=Buffer.from(JSON.stringify(manifest));
  check(raw.length<=MAX_MANIFEST,'Manifest demasiado grande.');
  const size=Buffer.alloc(4);size.writeUInt32BE(raw.length);
  yield size;yield raw;
  for(const f of manifest.files){
    let bytes=0;const hash=digest();
    for await(const chunk of createReadStream(join(stage,f.path),{flags:constants.O_RDONLY|constants.O_NOFOLLOW,highWaterMark:65536})){
      bytes+=chunk.length;check(bytes<=f.bytes,'La copia temporal cambió.');
      hash.update(chunk);yield chunk;
    }
    check(bytes===f.bytes&&hash.digest('hex')===f.sha256,'La copia temporal cambió.');
  }
}
export async function writeArchive(stage,manifest,key,part){
  validateManifest(manifest);
  const header=Buffer.concat([MAGIC,randomBytes(N)]);
  const cipher=createCipheriv('aes-256-gcm',key,header.subarray(MAGIC.length),{authTagLength:T});
  cipher.setAAD(header);
  const file=await open(part,'wx',0o600);
  try{await file.writeFile(header);}finally{await file.close();}
  await pipeline(Readable.from(payload(stage,manifest),{objectMode:false}),createGzip({level:3}),cipher,createWriteStream(part,{flags:'a',mode:0o600}));
  await appendFile(part,cipher.getAuthTag(),{mode:0o600});
  const f=await open(part,'r+');try{await f.sync();}finally{await f.close();}
}
export async function publishArchive(part,final){
  // Android may prohibit hard links even in app-private storage.
  // Cooperative exclusive lock + rename in the same private directory.
  // No empty final file is exposed; a crash leaves a .part or the complete file.
  check(dirname(resolve(part))===dirname(resolve(final))&&resolve(part)!==resolve(final),
    'Publicación requiere dos rutas distintas en la misma carpeta.');
  const lock=final+'.publish-lock';
  await mkdir(lock,{mode:0o700}); // Atomic exclusive acquisition; never remove another owner's lock.
  try{
    const source=await lstat(part);
    check(source.isFile()&&!source.isSymbolicLink()&&source.uid===process.getuid()&&(source.mode&0o077)===0&&source.nlink===1,'Archivo temporal de publicación inválido.');
    try{
      await lstat(final);
      throw Object.assign(new Error('EEXIST: respaldo ya existe'),{code:'EEXIST'});
    }catch(e){if(e.code!=='ENOENT')throw e;}
    // All Sentinel writers cooperate through the lock. Do not use this directory
    // with untrusted local writers. rename is atomic on the same filesystem.
    await rename(part,final);
    const d=await open(dirname(final),constants.O_RDONLY|constants.O_DIRECTORY);try{await d.sync();}finally{await d.close();}
  }finally{
    await rmdir(lock);
  }
}
class Reader{
  constructor(source){this.it=source[Symbol.asyncIterator]();this.buffer=Buffer.alloc(0);this.done=false;}
  async chunk(max){
    while(!this.buffer.length&&!this.done){
      const next=await this.it.next();
      if(next.done)this.done=true;else this.buffer=Buffer.from(next.value);
    }
    if(this.done&&!this.buffer.length)return null;
    const part=this.buffer.subarray(0,max);this.buffer=this.buffer.subarray(part.length);return part;
  }
  async exact(n){
    const out=Buffer.alloc(n);let pos=0;
    while(pos<n){const b=await this.chunk(n-pos);check(b,'Respaldo truncado.');b.copy(out,pos);pos+=b.length;}
    return out;
  }
}
async function readAt(fh,pos,n){
  const b=Buffer.alloc(n);let offset=0;
  while(offset<n){
    const {bytesRead}=await fh.read(b,offset,n-offset,pos+offset);
    check(bytesRead>0,'Respaldo truncado.');offset+=bytesRead;
  }
  return b;
}
async function writeAll(fh,chunk){
  let offset=0;
  while(offset<chunk.length){
    const {bytesWritten}=await fh.write(chunk,offset,chunk.length-offset,null);
    check(bytesWritten>0,'No se pudo escribir la copia de prueba.');offset+=bytesWritten;
  }
}
// Caller provides a newly-created private isolated dir, never the project.
export async function extractArchive(path,key,output){
  const stat=await lstat(path);
  check(stat.isFile()&&!stat.isSymbolicLink()&&stat.uid===process.getuid()&&(stat.mode&0o077)===0&&stat.nlink===1&&stat.size>H+T&&stat.size<=MAX_ARCHIVE,'Archivo cifrado inválido o demasiado grande.');
  const fh=await open(path,constants.O_RDONLY|constants.O_NOFOLLOW);
  let feed,gunzip;
  try{
    const current=await fh.stat();
    check(current.dev===stat.dev&&current.ino===stat.ino&&current.size===stat.size,'Archivo cambió antes de abrirse.');
    const header=await readAt(fh,0,H),tag=await readAt(fh,current.size-T,T);
    check(header.subarray(0,MAGIC.length).equals(MAGIC),'Formato de respaldo desconocido.');
    const decipher=createDecipheriv('aes-256-gcm',key,header.subarray(MAGIC.length),{authTagLength:T});
    decipher.setAAD(header);decipher.setAuthTag(tag);
    gunzip=createGunzip();
    const input=fh.createReadStream({start:H,end:current.size-T-1,autoClose:false,highWaterMark:65536});
    feed=pipeline(input,decipher,gunzip);feed.catch(()=>{});
    const reader=new Reader(gunzip);
    const n=(await reader.exact(4)).readUInt32BE(0);
    check(n>0&&n<=MAX_MANIFEST,'Manifest supera límite.');
    let manifest;
    try{manifest=JSON.parse((await reader.exact(n)).toString('utf8'));}catch{throw Error('Manifest dañada o clave incorrecta.');}
    validateManifest(manifest);
    for(const f of manifest.files){
      const target=output?join(output,f.path):null;
      let out;
      if(target){await mkdir(dirname(target),{recursive:true,mode:0o700});out=await open(target,'wx',0o600);}
      try{
        const hash=digest();let remain=f.bytes;
        while(remain){
          const chunk=await reader.chunk(Math.min(remain,65536));check(chunk,'Respaldo truncado.');
          hash.update(chunk);remain-=chunk.length;
          if(out)await writeAll(out,chunk);
        }
        check(hash.digest('hex')===f.sha256,'Hash de archivo incorrecto.');
      }finally{await out?.close();}
    }
    check(await reader.chunk(1)===null,'Contenido adicional no esperado.');
    await feed; // GCM: never accept until the authentication tag is confirmed.
    if(output){
      check(checkDb(join(output,'db/disconnection.db'))===manifest.dbTables,'Cantidad de tablas restauradas no coincide.');
      if(manifest.kind==='full')await checkSession(join(output,'session'));
    }
    return manifest;
  }finally{
    if(gunzip&&!gunzip.destroyed)gunzip.destroy();
    if(feed)await feed.catch(()=>{});
    await fh.close();
  }
}
