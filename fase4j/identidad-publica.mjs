import {homedir} from 'node:os';
import {rootFor,load} from './client/custody.mjs';
import {keyId,publicKeyHex} from './client/checkpoint.mjs';
try{
  const {role,key}=load(rootFor(homedir()));
  try{console.log('Rol: '+role+'\nREPLICA_KEY_ID: '+keyId(key)+'\nREPLICA_VERIFY_KEY: '+publicKeyHex(key));}
  finally{key.fill(0);}
  console.log('Solo valores públicos · sin conexión · sin modificación de identidad');
}catch{console.error('SENTINEL 4I ERROR: IDENTIDAD_4H_NO_DISPONIBLE');process.exitCode=1;}
