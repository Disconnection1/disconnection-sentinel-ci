import {join,resolve} from 'node:path';
import {mkdtempSync,chmodSync,realpathSync,existsSync} from 'node:fs';
import {api} from './src/remote5e.mjs';
import {configure,importOracle,load,workerSecret,oracleFile,lock,charge,begin,finish} from './src/private5e.mjs';
import {splitTrial} from './src/split.mjs';
import {check,bootMs,safeCode} from './supervision/src/common.mjs';
const home=realpathSync(process.env.HOME),dir=join(home,'.sentinel-5e-pilot');
const ctl=new AbortController();let unlock,master;
const signal=()=>ctl.abort();process.on('SIGINT',signal);process.on('SIGTERM',signal);
function assertHost(role){check(role==='termux'?process.platform==='android':process.platform==='linux','HOST_ROLE_MISMATCH');}
try{
 const [action,arg,...extra]=process.argv.slice(2);
 check(!extra.length&&['configurar','importar','secreto','archivo-oracle','estado','probar','preflight'].includes(action),'USAGE');
 if(action==='preflight'){
  check(!arg&&Number(process.versions.node.split('.')[0])===24,'NODE_24_REQUIRED');
  const a=bootMs();await new Promise(r=>setTimeout(r,70));check(bootMs()>a,'BOOT_CLOCK_UNAVAILABLE');
  console.log('5E · host '+process.platform+'/'+process.arch+' · Node 24 · reloj monotónico OK · producción NO ACCEDIDA');
 }else if(action==='configurar'){
  assertHost('termux');check(arg&&!existsSync(dir),'CONFIG_ALREADY_EXISTS');configure(dir,arg);
  console.log('5E · claves sintéticas y dos configuraciones privadas creadas (0600); ninguna conexión.');
 }else if(action==='importar'){
  assertHost('oracle');check(arg&&!existsSync(dir),'CONFIG_ALREADY_EXISTS');importOracle(dir,resolve(arg));console.log('5E · configuración exclusiva Oracle importada (0600); ninguna conexión.');
 }else{
  check(!arg,'USAGE');const c=load(dir);assertHost(c.role);
  if(action==='secreto'){console.log(JSON.stringify(workerSecret(dir)));}
  else if(action==='archivo-oracle'){console.log(oracleFile(dir));}
  else{
   unlock=lock(dir);const a=api({url:c.url,keys:{[c.role]:c.token},charge:()=>charge(dir)});
   const s=await a.control(c.role,'status',{},ctl.signal);check(s.ok,s.error);
   const count=()=>Object.keys(s.roster??{}).length;
   console.log('5E · '+c.role+' · propietario '+(s.owner??'ninguno')+' · época '+s.epoch+' · inscritos '+count()+'/3 · parada pendiente '+(s.stopRequired?'sí':'no')+' · '+s.counts.objects+'/'+s.limits.objects+' objetos · '+s.counts.bytes+' B · RPC '+s.counts.rpc+'/'+s.limits.rpc);
   if(action==='probar'){
    check(s.epoch===0&&s.head===null&&s.dbHead===null,'CAMPAIGN_ALREADY_USED');begin(dir);
    master=Buffer.from(c.master,'hex');const root=mkdtempSync(join(dir,'sentinel5a-'));chmodSync(root,0o700);
    const r=await splitTrial({role:c.role,api:a,master,root:realpathSync(root),report:console.log,signal:ctl.signal,preserveOnError:true});
    finish(dir);
    console.log('5E · '+r.role.toUpperCase()+' · '+r.rows+' filas · '+r.status.counts.objects+' objetos · '+r.status.counts.bytes+' B · época '+r.status.epoch);
    console.log('SENTINEL 5E · NODO '+r.role.toUpperCase()+' OK · PRODUCCIÓN NO ACCEDIDA');
   }
  }
 }
}catch(e){console.error('SENTINEL 5E ERROR:',safeCode(e));process.exitCode=1;}
finally{master?.fill(0);unlock?.();process.off('SIGINT',signal);process.off('SIGTERM',signal);}
