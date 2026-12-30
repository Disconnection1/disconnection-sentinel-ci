import {join} from 'node:path';
import {mkdtempSync,chmodSync,realpathSync,existsSync} from 'node:fs';
import {api} from './src/remote5d.mjs';
import {configure,load,lock,charge,begin,finish} from './src/private5d.mjs';
import {campaign} from './src/campaign5d.mjs';
import {check} from './supervision/src/common.mjs';
const dir=join(realpathSync(process.env.HOME),'.sentinel-5d-pilot');
let unlock,master;
try{
 const [action,arg,...extra]=process.argv.slice(2);check(!extra.length&&['configurar','secreto','estado','probar'].includes(action),'USAGE');
 if(action==='configurar'){check(arg&&!existsSync(dir),'CONFIG_ALREADY_EXISTS');configure(dir,arg);console.log('5D · configuración sintética privada creada. No se realizó ninguna conexión.');}
 else{
  check(!arg,'USAGE');const c=load(dir);
  if(action==='secreto'){console.log(JSON.stringify(c.keys));}
  else{
   unlock=lock(dir);const a=api({url:c.url,keys:c.keys,charge:()=>charge(dir)});
   const s=await a.control('oracle','status',{});check(s.ok,s.error);
   console.log('5D · propietario '+(s.owner??'ninguno')+' · época '+s.epoch+' · objetos '+s.counts.objects+'/'+s.limits.objects+' · bytes '+s.counts.bytes+'/'+s.limits.bytes+' · RPC '+s.counts.rpc+'/'+s.limits.rpc);
   if(action==='probar'){
    check(s.epoch===0&&s.head===null&&s.dbHead===null&&s.counts.objects===0,'CAMPAIGN_ALREADY_USED');
    begin(dir);master=Buffer.from(c.master,'hex');const root=mkdtempSync(join(dir,'sentinel5a-'));chmodSync(root,0o700);
    await campaign({api:a,master,root:realpathSync(root),report:console.log,preserveOnError:true});finish(dir);
    console.log('SENTINEL 5D · PILOTO REMOTO OK · PRODUCCIÓN NO ACCEDIDA');
   }
  }
 }
}catch(e){console.error('SENTINEL 5D ERROR:',/^[A-Z0-9_]{1,80}$/.test(e.message)?e.message:'LOCAL_FAILURE');process.exitCode=1;}
finally{master?.fill(0);unlock?.();}
