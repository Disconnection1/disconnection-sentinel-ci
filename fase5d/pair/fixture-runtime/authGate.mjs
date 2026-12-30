// A writer gate for the existing Baileys file auth store. No auth format migration.
export function checkpointError(code){return Object.assign(new Error(code),{code});}
export function abortable(promise,signal){
  if(signal.aborted)return Promise.reject(signal.reason??checkpointError('ABORTED'));
  return new Promise((resolve,reject)=>{
    const abort=()=>{cleanup();reject(signal.reason??checkpointError('ABORTED'));};
    const cleanup=()=>signal.removeEventListener('abort',abort);
    signal.addEventListener('abort',abort,{once:true});
    Promise.resolve(promise).then(v=>{cleanup();resolve(v);},e=>{cleanup();reject(e);});
  });
}
export function createAuthGate({limitMs=8000}={}){
  let active=0,hold=null,generation=0,online=false,tainted=false;
  const idle=new Set();
  function cancel(code='SESSION_OFFLINE'){hold?.controller.abort(checkpointError(code));}
  function begin(){cancel();online=false;return ++generation;}
  function connection(gen,value){if(gen!==generation)return;online=!!value;if(!online)cancel();}
  function invalidate(){begin();}
  function status(){return {online,tainted,active,holding:!!hold,generation};}
  async function runWrite(fn){
    // No await between checking the hold and incrementing the count.
    while(hold)await hold.release;
    active++;
    try{return await fn();}
    catch(e){tainted=true;cancel('AUTH_WRITE_FAILED');throw e;}
    finally{active--;if(active===0){for(const resolve of idle)resolve();idle.clear();}}
  }
  async function freeze(work,{signal}={}){
    if(tainted)throw checkpointError('AUTH_WRITE_FAILED');
    if(!online)throw checkpointError('SESSION_OFFLINE');
    if(hold)throw checkpointError('CHECKPOINT_BUSY');
    if(signal?.aborted)throw checkpointError('ABORTED');
    const controller=new AbortController();
    let release;const h={controller,release:new Promise(r=>{release=r;})};
    hold=h;
    const gen=generation,started=performance.now();
    const abort=()=>controller.abort(checkpointError('CLIENT_GONE'));
    signal?.addEventListener('abort',abort,{once:true});
    const timer=setTimeout(()=>controller.abort(checkpointError('CHECKPOINT_TIMEOUT')),limitMs);
    let waiter;
    try{
      if(active){
        const drain=new Promise(r=>{waiter=r;idle.add(r);});
        await abortable(drain,controller.signal);
      }
      if(tainted||!online||generation!==gen)throw checkpointError('SESSION_CHANGED');
      if(controller.signal.aborted)throw controller.signal.reason;
      const task=Promise.resolve().then(()=>work(controller.signal));
      const value=await abortable(task,controller.signal);
      if(tainted||!online||generation!==gen)throw checkpointError('SESSION_CHANGED');
      if(controller.signal.aborted)throw controller.signal.reason;
      if(performance.now()-started>limitMs)throw checkpointError('CHECKPOINT_TIMEOUT');
      return {value,holdMs:Math.round(performance.now()-started),generation:gen};
    }finally{
      if(waiter)idle.delete(waiter);
      clearTimeout(timer);signal?.removeEventListener('abort',abort);
      if(hold===h){hold=null;release();}
    }
  }
  function wrap(auth,gen){
    const {state,saveCreds}=auth;
    const raw=state.keys;
    if(typeof raw?.set!=='function'||typeof raw?.get!=='function'||typeof saveCreds!=='function')throw checkpointError('AUTH_API_UNSUPPORTED');
    // Preserve remaining adapter methods and original receiver, including list iterators.
    const wrapped=new Proxy(raw,{
      get(target,prop){
        const value=Reflect.get(target,prop,target);
        if(typeof value!=='function')return value;
        if(prop==='set'||prop==='clear')return (...args)=>runWrite(()=>Reflect.apply(value,target,args));
        return value.bind(target);
      }
    });
    return {...auth,state:{...state,keys:wrapped},saveCreds:(...args)=>runWrite(()=>Reflect.apply(saveCreds,auth,args)),
      checkpointConnection:value=>connection(gen,!!value&&state.creds?.registered===true)};
  }
  return {begin,connection,invalidate,status,runWrite,freeze,wrap};
}
