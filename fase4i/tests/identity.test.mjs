import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {spawnSync} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {rootFor,initialize,load} from '../client/custody.mjs';
import {keyId,publicKeyHex} from '../client/checkpoint.mjs';
test('public identity derives only public values from authorized 4H key, does not change key',()=>{
  const home=mkdtempSync(tmpdir()+'/sentinel4i-identity-');let k;
  try{
    initialize(rootFor(home,true),'termux');k=load(rootFor(home)).key;
    const r=spawnSync(process.execPath,[fileURLToPath(new URL('../identidad-publica.mjs',import.meta.url))],{env:{...process.env,HOME:home},encoding:'utf8'});
    assert.equal(r.status,0,r.stderr);assert(r.stdout.includes(keyId(k))&&r.stdout.includes(publicKeyHex(k))&&!r.stdout.includes(k.toString('hex')));
    const after=load(rootFor(home));assert(after.key.equals(k));after.key.fill(0);
  }finally{k?.fill(0);rmSync(home,{recursive:true,force:true});}
});
