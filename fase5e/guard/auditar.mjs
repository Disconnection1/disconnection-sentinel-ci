import {auditLaunch} from './audit.mjs';
import {safeCode,check} from '../supervision/src/common.mjs';
try{
 const [path,pid,...extra]=process.argv.slice(2);check(path&&!extra.length,'USAGE');const r=auditLaunch(path,pid??null);
 console.log('5E · AUDITORÍA DE ARRANQUE · SOLO LECTURA');
 console.log('Entrada index.js: encontrada · scripts de arranque posibles: '+r.scripts+' · PID: '+r.process);
 console.log('Barrera instalada: NO · autorización de producción: NO');
 for(const item of r.requires)console.log('Pendiente: '+item);
 console.log('No se modificaron archivos del bot, ni PM2, ni sesión, ni DB.');
}catch(e){console.error('SENTINEL 5E AUDIT ERROR:',safeCode(e));process.exitCode=1;}
