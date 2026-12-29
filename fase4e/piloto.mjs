import {homedir} from 'node:os';
import {join,dirname} from 'node:path';
import {configure,loadConfig} from './client/src/pilot-config.mjs';
import {createRemote} from './client/src/r2-client.mjs';
import {runResume} from './client/src/pilot-resume.mjs';
import {checkpoint} from './client/src/pilot-checkpoint.mjs';
import {isPilotOrigin,PILOT_REVISION} from './coordinator/src/pilot-policy.mjs';
import {measure} from './client/src/scale-metrics.mjs';
const file=join(homedir(),'.config','disconnection-sentinel-scale-pilot-4e','keys.json');
const [action,arg,...rest]=process.argv.slice(2);
try{
  if(rest.length)throw Error('USAGE');
  if(action==='configurar'&&arg){
    configure(file,arg);console.log('Credenciales sintéticas privadas creadas (0600); no se realizó ninguna conexión.');
  }else if(action==='token'&&['oracle','termux'].includes(arg)){
    if(!process.stdout.isTTY)throw Error('TOKEN_TTY_REQUIRED');
    console.log(loadConfig(file)[arg]);
  }else if(action==='estado-local'&&!arg){
    const c=loadConfig(file),j=checkpoint(join(dirname(file),'run-4e.json'),c.origin);
    try{const s=j.load();console.log(s?'4E LOCAL: '+(['oracle','termux','final','done'].includes(s.phase)?s.phase:'inválido')+' · comprobado: '+(s.verified?'sí':'no')+' · cambios de época: '+(Number.isSafeInteger(s.rebases)?s.rebases:'?'):'4E LOCAL: sin checkpoint');}finally{j.close();}
  }else if(['estado','probar','reanudar'].includes(action)&&!arg){
    const c=loadConfig(file);let requests=0;
    const transport=(url,opts)=>{
      if(!isPilotOrigin(new URL(url).origin)||new URL(url).origin!==c.origin||++requests>80)throw Error('PILOT_CLIENT_LIMIT');
      return fetch(url,{...opts,redirect:'error'});
    };
    const remote=node=>createRemote({origin:c.origin,node,token:c[node],transport,pilot:true,requireFix:true});
    const metrics=measure(),oracle=metrics.wrap(remote('oracle')),termux=metrics.wrap(remote('termux'));
    if(action==='estado'){
      const r=await oracle.budget();if(r.fixRevision!==PILOT_REVISION)throw Error('PILOT_DO_VERSION_MISMATCH');
      const s=await oracle.lease('status'),h=await termux.status();
      console.log('PILOTO 4E: propietario '+(s.owner??'ninguno')+' · época '+s.epoch+' · cabeza '+(h.head?'presente':'vacía'));
      console.log('Objetos '+r.objects+'/'+r.maxObjects+' · bytes '+r.bytes+'/'+r.maxBytes+' · intentos '+r.attempts+'/'+r.maxAttempts+' · lecturas '+r.reads+'/'+r.maxReads+' · RPC restantes '+r.rpcRemaining);
    }else{
      const journal=checkpoint(join(dirname(file),'run-4e.json'),c.origin);
      try{
        const record=journal.load();
        if(action==='probar'&&record)throw Error('PILOT_CHECKPOINT_EXISTS');
        if(action==='reanudar'&&!record)throw Error('PILOT_CHECKPOINT_REQUIRED');
        if(record?.phase==='done')throw Error('PILOT_ALREADY_DONE');
        await runResume({oracle,termux,origin:c.origin,record,save:journal.save,startNew:action==='probar',report:console.log});
        console.log('SENTINEL 4E · PILOTO ESCALA R2 OK · solicitudes HTTP: '+requests);
      }catch(e){
        const pending=journal.load();
        if(pending&&pending.phase!=='done')console.error('4E: checkpoint privado conservado. Desactiva el piloto; usa estado-local y no repitas probar.');
        throw e;
      }finally{try{metrics.report();}finally{journal.close();}}
    }
  }else throw Error('USAGE');
}catch(e){
  // Never print URLs, tokens, payloads, stack traces or raw remote data.
  const code=typeof e?.message==='string'&&/^[A-Z0-9_]{1,60}$/.test(e.message)?e.message:(e?.code==='EEXIST'?'CONFIG_EXISTS':'PILOT_LOCAL_OR_NETWORK_ERROR');
  console.error('SENTINEL 4E ERROR: '+code);
  if(code==='USAGE')console.error('Uso: node piloto.mjs configurar https://disconnection-sentinel-scale-pilot.SUBDOMINIO.workers.dev | token oracle | token termux | estado | estado-local | probar | reanudar');
  process.exitCode=1;
}
