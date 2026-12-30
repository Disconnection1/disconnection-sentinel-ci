// Compile in the user's own architecture. No npm, download or bot changes.
import {spawnSync} from 'node:child_process';
import {lstatSync,realpathSync,mkdirSync,mkdtempSync,rmSync,chmodSync,renameSync,openSync,closeSync,fsyncSync} from 'node:fs';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
const check=(x,c)=>{if(!x)throw Error(c);};
const root=realpathSync(import.meta.dirname),native=join(root,'native'),build=join(native,'build'),source=join(native,'bootclock.c');
function ownedDir(p){const s=lstatSync(p);check(s.isDirectory()&&!s.isSymbolicLink()&&s.uid===process.getuid()&&realpathSync(p)===p,'NATIVE_PATH_INVALID');}
function safeFile(p){const s=lstatSync(p);check(s.isFile()&&!s.isSymbolicLink()&&s.uid===process.getuid()&&s.nlink===1&&realpathSync(p)===p,'NATIVE_PATH_INVALID');}
function sync(p){const f=openSync(p,'r');try{fsyncSync(f);}finally{closeSync(f);}}
let tmp;
try{
  check(!process.argv.slice(2).length,'USAGE');
  check(Number(process.versions.node.split('.')[0])===24&&Number(process.versions.napi)>=1&&['android','linux'].includes(process.platform),'NATIVE_RUNTIME_UNSUPPORTED');
  ownedDir(root);ownedDir(native);safeFile(source);
  try{mkdirSync(build,{mode:0o700});}catch(e){if(e.code!=='EEXIST')throw e;}
  ownedDir(build);
  check((lstatSync(build).mode&0o077)===0,'NATIVE_BUILD_NOT_PRIVATE');
  tmp=mkdtempSync(join(build,'compile-'));
  const part=join(tmp,'bootclock.node'),target=join(build,'bootclock.node');
  let r;
  for(const cc of ['clang','cc']){
    r=spawnSync(cc,['-std=c11','-O2','-fPIC','-fvisibility=hidden','-Wall','-Wextra','-Werror','-shared','-Wl,-z,defs','-Wl,-z,relro','-Wl,-z,now','-o',part,source,'-ldl'],{cwd:root,encoding:'utf8',timeout:60000,maxBuffer:64*1024});
    if(r.error?.code==='ENOENT')continue;
    if(r.status!==0){console.error(String(r.stderr??'').slice(0,2500));throw Error('NATIVE_COMPILE_FAILED');}
    break;
  }
  check(r&&r.status===0,'NATIVE_COMPILER_MISSING');safeFile(part);chmodSync(part,0o600);
  const probe=spawnSync(process.execPath,[fileURLToPath(new URL('./native/probar.mjs',import.meta.url)),part],{cwd:root,encoding:'utf8',timeout:10000,maxBuffer:64*1024});
  if(probe.status!==0){console.error(String(probe.stderr??'').slice(0,2500));throw Error('NATIVE_SELFTEST_FAILED');}
  console.log(probe.stdout.trim());sync(part);
  try{safeFile(target);}catch(e){if(e.code!=='ENOENT')throw e;}
  renameSync(part,target);sync(build);
  console.log('SENTINEL 5A.2 · COMPILACIÓN LOCAL OK · '+process.platform+'/'+process.arch+' · no se modificó el bot');
}catch(e){console.error('SENTINEL 5A.2 ERROR: '+(/^[A-Z0-9_]{1,60}$/.test(e.message)?e.message:'NATIVE_BUILD_FAILED'));process.exitCode=1;}
finally{if(tmp)rmSync(tmp,{recursive:true,force:true});}
