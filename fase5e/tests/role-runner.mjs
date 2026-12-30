// Only called by the local simulated transport or local workerd CI runner.
import {splitTrial} from '../src/split.mjs';
import {api} from '../src/remote5e.mjs';
import {validateNode} from '../src/private5e.mjs';
import {safeCode} from '../supervision/src/common.mjs';
const ctl=new AbortController();
process.on('disconnect',()=>ctl.abort());
process.on('SIGTERM',()=>ctl.abort());
process.once('message',async msg=>{
 let master;
 try{
  const c=validateNode(msg.config,{local:true});master=Buffer.from(c.master,'hex');
  const r=await splitTrial({role:c.role,api:api({url:c.url,keys:{[c.role]:c.token},local:true}),master,report:text=>process.send?.({event:text}),signal:ctl.signal,pollMs:200,waitMs:30000,large:msg.large===true});
  process.send?.({result:r},()=>process.disconnect());
 }catch(e){process.send?.({error:safeCode(e)},()=>process.disconnect());process.exitCode=1;}
 finally{master?.fill(0);}
});
