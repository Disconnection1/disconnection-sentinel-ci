import {lstatSync,realpathSync} from 'node:fs';
import {createRequire} from 'node:module';
import {fileURLToPath} from 'node:url';
export const check=(v,c)=>{if(!v)throw Error(c);};
export const roleOk=x=>x==='oracle'||x==='termux';
export const uuid=x=>typeof x==='string'&&/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(x);
export const hash=x=>typeof x==='string'&&/^[a-f0-9]{64}$/.test(x);
export const int=x=>Number.isSafeInteger(x)&&x>=0;
export const fields=(x,ks)=>!!x&&typeof x==='object'&&!Array.isArray(x)&&Object.keys(x).length===ks.length&&ks.every(k=>Object.hasOwn(x,k));
// Native CLOCK_BOOTTIME includes suspended time and is accessible even
// when Android SELinux denies /proc/uptime. Never use the civil clock,
// os.uptime() (coarse on Android), or process.hrtime as a fallback.
const nativePath=fileURLToPath(new URL('../native/build/bootclock.node',import.meta.url));
const req=createRequire(import.meta.url);
let addon=null,last=0;
export function bootMs(){
  try{
    if(!addon){
      const s=lstatSync(nativePath);
      check(s.isFile()&&!s.isSymbolicLink()&&s.uid===process.getuid()&&s.nlink===1&&(s.mode&0o077)===0&&realpathSync(nativePath)===nativePath,'BOOT_CLOCK_UNAVAILABLE');
      addon=req(nativePath);check(typeof addon?.now==='function','BOOT_CLOCK_UNAVAILABLE');
    }
    const n=addon.now();check(int(n)&&n>=last,'BOOT_CLOCK_UNAVAILABLE');last=n;return n;
  }catch{throw Error('BOOT_CLOCK_UNAVAILABLE');}
}
export const POLICY=Object.freeze({lease:120000,margin:15000,renew:30000,maxRtt:5000});
export const LAB=Object.freeze({lease:120000,margin:15000,renew:30000,maxRtt:5000});
export const PRODUCTION_READY=false;
export function safeCode(e){return /^[A-Z0-9_]{1,70}$/.test(e?.message??'')?e.message:'LOCAL_FAILURE';}
