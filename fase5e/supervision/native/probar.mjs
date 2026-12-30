// Verify the just-built native binary in a fresh child, before publication.
import {createRequire} from 'node:module';
import {setTimeout as sleep} from 'node:timers/promises';
import assert from 'node:assert/strict';
const req=createRequire(import.meta.url);
const addon=req(process.argv[2]);
assert.equal(typeof addon.now,'function');
const a=addon.now();await sleep(60);const b=addon.now();
assert.ok(Number.isSafeInteger(a)&&a>0&&Number.isSafeInteger(b)&&b>a);
console.log('CLOCK_BOOTTIME nativo OK · avance '+(b-a)+' ms');
