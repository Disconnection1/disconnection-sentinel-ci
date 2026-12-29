import {runLocal} from './src/local.mjs';
try{await runLocal(process.argv.slice(2));}catch(e){
  const code=/^[A-Z0-9_]{1,60}$/.test(e?.message??'')?e.message:'LOCAL_ERROR';
  console.error('SENTINEL 4G ERROR: '+code);
  if(code==='USAGE')console.error('Uso: node sincronizar.mjs local [--una | --minutos 1-15 --intervalo 30-300] | estado | limpiar-temporal');
  process.exitCode=1;
}
