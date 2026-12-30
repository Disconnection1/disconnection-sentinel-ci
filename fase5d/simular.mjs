import {fixture} from './tests/fixture.mjs';
import {campaign} from './src/campaign5d.mjs';
const f=fixture();
try{await campaign({api:f.client,master:f.master,report:console.log});console.log('SENTINEL 5D · SIMULACIÓN LOCAL OK');console.log('Red: NO UTILIZADA · OCI y R2: SIMULADOS · PM2: NO UTILIZADO');}
catch(e){console.error('SENTINEL 5D ERROR:',/^[A-Z0-9_]{1,80}$/.test(e.message)?e.message:'LOCAL_FAILURE');process.exitCode=1;}
finally{f.close();}
