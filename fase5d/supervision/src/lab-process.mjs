// A small, explicit runtime allowlist. Do not forward bot/API tokens,
// NODE_OPTIONS, NODE_PATH or the parent's inherited IPC channel variables.
import {fileURLToPath} from 'node:url';
import {fork} from 'node:child_process';
const RUNTIME=['PATH','PREFIX','SHELL','LANG','LC_ALL','LC_CTYPE','LD_LIBRARY_PATH','LD_PRELOAD',
  'ANDROID_ROOT','ANDROID_DATA','ANDROID_ART_ROOT','ANDROID_I18N_ROOT','ANDROID_TZDATA_ROOT',
  'TERMUX_VERSION','TERMUX__PREFIX','TERMUX__ROOTFS_DIR','TERMUX_APP__PACKAGE_NAME','TERMUX_MAIN_PACKAGE_FORMAT'];
export function childEnv(root,source=process.env,platform=process.platform){
  const env={HOME:platform==='android'&&source.HOME?source.HOME:root,TMPDIR:root};
  for(const k of RUNTIME)if(typeof source[k]==='string'&&source[k])env[k]=source[k];
  env.PATH??='';
  return env;
}
// Exact absolute script path, independent stdout/stderr pipes and IPC.
// cwd contains only Sentinel code; synthetic state lives in the explicit
// private lab root. Termux loader paths are preserved, not secrets.
export function forkLab(name,args,root){
  if(name!=='watchdog'&&name!=='dummy')throw Error('LAB_CHILD_INVALID');
  const script=fileURLToPath(new URL('./'+name+'.mjs',import.meta.url));
  const cwd=fileURLToPath(new URL('../',import.meta.url));
  const child=fork(script,args,{execPath:process.execPath,cwd,env:childEnv(root),execArgv:[],stdio:['ignore','pipe','pipe','ipc']});
  let diagnostic='';
  // Drain streams, retain only a bounded classifier, never log raw env,
  // full error output, or untrusted payloads.
  child.stdout?.resume();
  child.stderr?.on('data',b=>{if(diagnostic.length<4096)diagnostic+=b.toString('utf8').slice(0,4096-diagnostic.length);});
  function stderrCode(){
    if(/BOOT_CLOCK_UNAVAILABLE/.test(diagnostic))return 'BOOT_CLOCK_UNAVAILABLE';
    if(/ERR_DLOPEN_FAILED|cannot locate symbol|cannot open shared object|CANNOT LINK EXECUTABLE/i.test(diagnostic))return 'DUMMY_NATIVE_LOAD';
    if(/MODULE_NOT_FOUND|ERR_MODULE_NOT_FOUND/.test(diagnostic))return 'DUMMY_MODULE_MISSING';
    if(/EACCES|Permission denied/i.test(diagnostic))return 'DUMMY_PERMISSION';
    if(/ERR_IPC_CHANNEL_CLOSED|ERR_IPC_DISCONNECTED/.test(diagnostic))return 'DUMMY_IPC';
    return diagnostic?'DUMMY_NODE_STARTUP':null;
  }
  return {child,stderrCode};
}
