import {fixture} from './tests/fixture.mjs';
import {listenFixture} from './tests/http-fixture.mjs';
import {runTwo} from './tests/two-processes.mjs';
import {safeCode} from './supervision/src/common.mjs';
const f=fixture();let server;
try{
 server=await listenFixture(f);
 const [t,o]=await runTwo({url:server.url,credentials:f.credentials,report:console.log});
 console.log('DOS PROCESOS LOCALES · '+o.status.counts.objects+' objetos · '+o.status.counts.bytes+' B · época 3 · propietario ninguno');
 console.log('SENTINEL 5E · SIMULACIÓN MULTINODO OK · red local · OCI y R2 simulados · producción NO ACCEDIDA');
}catch(e){console.error('SENTINEL 5E ERROR:',safeCode(e));process.exitCode=1;}
finally{await server?.close();f.close();}
