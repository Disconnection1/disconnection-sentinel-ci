import {DurableObject} from 'cloudflare:workers';
import {makeEngine} from './engine.mjs';
import {makeHandler} from './http.mjs';
export class Sentinel5d extends DurableObject{
 constructor(ctx,env){super(ctx,env);this.engine=env.PILOT_MODE==='synthetic'&&env.PILOT_KEYS?makeEngine(ctx.storage,env.PILOT_KEYS):null;}
 async invoke(n,a,x){
  if(!this.engine)return {ok:false,error:'PILOT_DISABLED',botStartAuthorized:false};
  return this.engine.invoke(n,a,x);
 }
}
export default {fetch:makeHandler()};
