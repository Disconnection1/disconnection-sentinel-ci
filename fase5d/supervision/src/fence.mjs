// Local lease budget; no actual start authorization. All times are bootMs.
import {check,roleOk,uuid,hash,int,POLICY} from './common.mjs';
export function createFence({role,instance,policy=POLICY}){
  check(roleOk(role)&&uuid(instance),'FENCE_CONFIG');
  let state='idle',epoch=0,deadline=0,renewAt=0,last=0,server=-1,challenge=null,reason='not-started';
  function halt(r){state='stopped';reason=r;deadline=0;return false;}
  function now(n){if(!int(n)||n<last)return halt('BOOT_CLOCK_UNCERTAIN');last=n;return true;}
  function grant(g,sent,received,renew=false){
    if(state==='stopped')return false;
    if(!now(received)||!int(sent)||sent>received||received-sent>policy.maxRtt)return halt('LEASE_LATENCY');
    if(!g||g.ok!==true||g.granted!==true||g.owner!==role||g.instance!==instance||!int(g.epoch)||g.epoch===0||
       !int(g.serverNow)||!int(g.expiresAt)||!hash(g.challenge)||g.botStartAuthorized!==false)return halt('LEASE_INVALID');
    const ttl=g.expiresAt-g.serverNow,next=sent+ttl-policy.margin;
    if(ttl<=policy.margin||ttl>policy.lease||!int(next)||next<=received)return halt('LEASE_INVALID');
    if(renew){if(state!=='active'||g.epoch!==epoch||g.challenge!==challenge||received>=deadline||g.serverNow<=server||next<deadline)return halt('LEASE_STALE');}
    else if(state!=='idle')return halt('LEASE_STALE');
    epoch=g.epoch;challenge=g.challenge;server=g.serverNow;deadline=next;renewAt=sent+policy.renew;state=renew?'active':'reserved';reason='lease-granted';return true;
  }
  function activateDummy(n){if(!now(n)||state!=='reserved'||n>=deadline)return halt('LEASE_EXPIRED');state='active';return true;}
  function alive(n){if(!now(n))return false;if((state==='reserved'||state==='active')&&n>=deadline)return halt('LEASE_EXPIRED');return state==='active';}
  return {grant,activateDummy,alive,halt,info(n){alive(n);return {state,reason,epoch,challenge,deadline,renewDue:state==='active'&&n>=renewAt,botStartAuthorized:false};}};
}
