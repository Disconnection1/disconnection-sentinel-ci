import {DurableObject} from 'cloudflare:workers';
import {init,execute} from './store.mjs';
import {makeRoute} from './http.mjs';
import {configured} from './policy.mjs';
// Intentional compile-time lock. Editing a dashboard variable cannot enable
// production in this release. Separate local test entrypoint is not deployed.
const PRODUCTION_READY=false;
export class ProductionReplica extends DurableObject{
  constructor(ctx,env){super(ctx,env);ctx.blockConcurrencyWhile(async()=>init(ctx.storage.sql));}
  command(node,action,input){return execute(this.ctx.storage,node,action,input,Date.now(),{enabled:PRODUCTION_READY&&configured(this.env)&&this.env.REPLICA_UPLOADS==='enabled',keyId:this.env.REPLICA_KEY_ID});}
  internal(node,action,input){return execute(this.ctx.storage,node,action,input,Date.now(),{enabled:PRODUCTION_READY&&configured(this.env)&&this.env.REPLICA_UPLOADS==='enabled',keyId:this.env.REPLICA_KEY_ID,internal:true});}
}
export default {fetch:makeRoute({enabled:PRODUCTION_READY})};
