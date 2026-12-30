import {configOf,digest,check,descriptorId,verifyFrame,stopId,BUDGET,role} from './protocol.mjs';
import {newState,mutate,pinFor} from './state.mjs';
const code=e=>/^[A-Z0-9_]{1,70}$/.test(e?.message??'')?e.message:'COORDINATOR_REJECTED';
const no=e=>({ok:false,error:code(e),botStartAuthorized:false});
// Both Cloudflare SQLite and local Node SQLite adapters expose this same interface.
export function makeEngine(storage,raw,clock=Date.now){
 const c=configOf(raw),sql=storage.sql;
 sql.exec('CREATE TABLE IF NOT EXISTS campaign(id INTEGER PRIMARY KEY CHECK(id=1),config TEXT NOT NULL,state TEXT NOT NULL)');
 const one=()=>sql.exec('SELECT config,state FROM campaign WHERE id=1').toArray()[0];
 const save=s=>sql.exec('UPDATE campaign SET state=? WHERE id=1',JSON.stringify(s));
 const cfgId=()=>digest(JSON.stringify([c.oracle,c.termux,c.dbKeyId,c.dbPub,c.pairPub]));
 async function invoke(n,a,x){
  try{
   check(role(n)&&x&&typeof x==='object'&&!Array.isArray(x),'FIELDS');
   const id=await cfgId(),t=clock();
   // Consume quota before signature verification or R2 preparation. Never
   // refund an ambiguous request, including denied operations.
   const snapshot=storage.transactionSync(()=>{
    let r=one();
    if(!r){sql.exec('INSERT INTO campaign VALUES(1,?,?)',id,JSON.stringify(newState()));r=one();}
    check(r.config===id,'CAMPAIGN_CONFIG_CHANGED');
    const s=JSON.parse(r.state);check(Number.isSafeInteger(t)&&t>=s.now,'CLOCK_UNCERTAIN');
    check(s.counts.rpc<BUDGET.rpc,'RPC_BUDGET');s.counts.rpc++;s.now=t;save(s);return s;
   });
   let proof=null;
   if(a==='reserve')proof={kind:'descriptor',id:await descriptorId(x.descriptor,c.pairPub)};
   if(a==='db-plan'||a==='db-ack'){await verifyFrame(x.frame,c);proof={kind:'frame'};}
   if(a==='stopped'){const key=pinFor(snapshot,n,x.instance);check(key,'INSTANCE_NOT_ENROLLED');proof={kind:'stop',key,id:await stopId(x,key)};}
   return storage.transactionSync(()=>{
    const r=one();check(r.config===id,'CAMPAIGN_CONFIG_CHANGED');const s=JSON.parse(r.state);
    const result=mutate(s,n,a,x,clock(),proof);save(s);return result;
   });
  }catch(e){return no(e);}
 }
 return {invoke};
}
