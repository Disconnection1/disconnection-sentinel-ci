// Read-only, explicit single project and single PID. No .env, database,
// session directory, credentials, PM2 commands, network or process signals.
import {lstatSync,realpathSync,readFileSync} from 'node:fs';
import {join,resolve,basename} from 'node:path';
import {check} from '../supervision/src/common.mjs';
function file(root,name){
 const p=join(root,name),s=lstatSync(p);
 check(s.isFile()&&!s.isSymbolicLink()&&s.uid===process.getuid()&&s.size<=1024*1024,'ENTRY_PATH');
 return p;
}
export function auditLaunch(path,pid=null){
 const root=realpathSync(resolve(path));check(root===resolve(path)&&basename(root)==='DISCONNECTION','PROJECT_PATH');
 const s=lstatSync(root);check(s.isDirectory()&&!s.isSymbolicLink()&&s.uid===process.getuid(),'PROJECT_PATH');
 file(root,'index.js');const pkg=JSON.parse(readFileSync(file(root,'package.json'),'utf8'));
 const scripts=pkg.scripts&&typeof pkg.scripts==='object'?pkg.scripts:{};
 const relevant=Object.entries(scripts).filter(([k,v])=>/^(start|dev|serve|bot|pm2|restart)(:|$)/i.test(k)&&typeof v==='string');
 let proc='no comprobado';
 if(pid!==null){
  check(/^([1-9][0-9]{0,9})$/.test(String(pid)),'PID_INVALID');
  const p='/proc/'+pid;
  try{const c=realpathSync(join(p,'cwd'));check(c===root,'PID_CWD_MISMATCH');proc='cwd coincide';}
  catch(e){if(e.message==='PID_CWD_MISMATCH')throw e;proc='no verificable (acceso /proc)';}
 }
 return {entry:'index.js',scripts:relevant.length,process:proc,productionStartAuthorized:false,bootGuardInstalled:false,requires:['supervisor propietario del árbol completo','arranque directo cerrado','revisión PM2 y reinicio del SO','autoridad de producción independiente','prueba de aislamiento real']};
}
