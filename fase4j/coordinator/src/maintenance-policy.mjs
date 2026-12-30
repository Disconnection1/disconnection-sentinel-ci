// Protocol separation: existing frame signatures and the 4H public identity
// are unchanged. Inspection/cleanup uses a different signed domain.
import {fields,hash,uuid,int,pos} from './policy.mjs';
export const REVISION='sentinel-4j-v1';
export const GC=Object.freeze({proofMs:300000,graceMs:86400000,dayRpc:400,monthRpc:12000,monthHeads:3000,maxTombstones:200000,maxTickets:4096,maxItems:49});
const proofFields=['job','node','head','previous','currentHash','previousHash','checkedAt','pending','paused','keyId','proof'];
export const proofStatement=x=>JSON.stringify([REVISION,'maintenance-attestation',...proofFields.slice(0,-1).map(k=>x[k])]);
export const validAttestation=x=>fields(x,proofFields)&&uuid(x.job)&&['oracle','termux'].includes(x.node)&&hash(x.head)&&hash(x.previous)&&x.head!==x.previous&&hash(x.currentHash)&&hash(x.previousHash)&&int(x.checkedAt)&&x.pending===0&&x.paused===true&&hash(x.keyId)&&typeof x.proof==='string'&&/^[a-f0-9]{128}$/.test(x.proof);
export const validOwner=x=>fields(x,['job','instance','epoch'])&&uuid(x.job)&&uuid(x.instance)&&pos(x.epoch);
export const isGc=a=>typeof a==='string'&&a.startsWith('gc-');
