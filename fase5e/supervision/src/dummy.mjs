// Fixed synthetic child: no WhatsApp, data files, network or descendants.
// Never works before an acknowledged arm or past its boot-clock deadline.
import {bootMs,int,uuid} from './common.mjs';
let deadline=0,armed=false,count=0,stopped=false,started;
let timer=null;
function quit(reason,code=0){
  if(stopped)return;stopped=true;armed=false;clearInterval(timer);
  if(!process.connected){process.exit(code);return;}
  const backstop=setTimeout(()=>process.exit(code),150);
  try{process.send({type:'dummy-stop',reason},()=>{clearTimeout(backstop);process.exit(code);});}catch{clearTimeout(backstop);process.exit(code);}
}
function send(m){
  if(!process.connected)return quit('DUMMY_IPC',1);
  try{process.send(m,e=>{if(e)quit('DUMMY_IPC',1);});}catch{quit('DUMMY_IPC',1);}
}
process.on('disconnect',()=>quit('DUMMY_IPC_LOST'));
process.on('message',m=>{
  if(stopped)return;
  try{
    const now=bootMs();
    if(m?.type!=='deadline'||!uuid(m.tag)||!int(m.deadline))return quit('DUMMY_MESSAGE_INVALID',1);
    if(m.deadline<=now||armed&&now>=deadline)return quit('DUMMY_DEADLINE');
    if(armed&&m.deadline<deadline)return quit('DUMMY_DEADLINE_REGRESSION',1);
    if(!armed&&now>=started+3000)return quit('DUMMY_ARM_TIMEOUT',1);
    deadline=m.deadline;armed=true;send({type:'dummy-ready',tag:m.tag,deadline});
  }catch{quit('BOOT_CLOCK_UNAVAILABLE',1);}
});
try{
  started=bootMs();
  // IPC listener is installed BEFORE this hello. The watchdog may not send
  // an arm until it receives hello from this exact child.
  send({type:'dummy-hello',bootAt:started});
  if(!stopped)timer=setInterval(()=>{try{
    const n=bootMs();if(armed){if(n>=deadline)return quit('DUMMY_DEADLINE');count++;}
    else if(n>=started+3000)quit('DUMMY_ARM_TIMEOUT',1);
  }catch{quit('BOOT_CLOCK_UNAVAILABLE',1);}},50);
}catch{quit('BOOT_CLOCK_UNAVAILABLE',1);}
