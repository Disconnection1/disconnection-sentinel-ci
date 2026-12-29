import {test} from 'node:test';
import assert from 'node:assert/strict';
import {randomBytes} from 'node:crypto';
import {join} from 'node:path';
import {DatabaseSync} from 'node:sqlite';
import {full,delta,apply,newStream,frameId,MAX_CHAIN} from '../src/frames.mjs';
import {capture,inspect,temp,accept,reconstruct} from '../src/snapshot.mjs';
import {fixture,transaction} from '../src/fixture.mjs';
const scope=fn=>temp(async dir=>{
  const file=join(dir,'source.db'),db=fixture(file);
  try{await fn(db,file);}finally{db.close();}
});
async function initial(file){
  const key=randomBytes(32),authority={stream:newStream(),epoch:1};
  const image=await capture(file),frame=full(image,key,authority);
  authority.baseId=frameId(frame);
  const {state}=await accept(null,frame,key,authority);
  return {key,authority,image,frame,state};
}
test('WAL committed transaction and cascade deletion restore exactly; original stays unchanged',()=>scope(async(db,file)=>{
  const a=await initial(file);transaction(db);
  const image=await capture(file),frame=delta(a.state,image,a.key);
  const next=await accept(a.state,frame,a.key,a.authority);
  assert.deepEqual(next.state.db,image);
  assert.equal(a.state.meta.seq,0);
  const {result}=await inspect(next.state.db,r=>({
    credits:r.prepare("SELECT credits FROM licenses WHERE id='test-a'").get().credits,
    orders:r.prepare('SELECT count(*) AS n FROM redeemed').get().n,
    deleted:r.prepare("SELECT count(*) AS n FROM redeemed WHERE id='order-b'").get().n,
    xp:r.prepare('SELECT xp FROM ranking').get().xp,
    ranks:r.prepare('SELECT count(*) AS n FROM ranking').get().n,
    integrity:r.prepare('PRAGMA foreign_key_check').all(),
    lang:r.prepare("SELECT value FROM prefs WHERE key='language'").get().value
  }));
  assert.deepEqual(result,{credits:3,orders:2,deleted:0,xp:115,ranks:1,integrity:[],lang:'pt'});
  assert.equal(db.prepare("PRAGMA journal_mode").get().journal_mode,'wal');
}));
test('uncommitted transaction and rollback never appear in capture',()=>scope(async(db,file)=>{
  const a=await initial(file);
  db.exec("BEGIN; INSERT INTO events(note) VALUES('not committed')");
  try{
    const image=await capture(file);
    const {result}=await inspect(image,r=>r.prepare('SELECT count(*) AS n FROM events').get().n);
    assert.equal(result,1);
  }finally{db.exec('ROLLBACK');}
  const snapshot=await capture(file);
  assert.equal((await inspect(snapshot,r=>r.prepare('SELECT count(*) AS n FROM events').get().n)).result,1);
}));
test('BLOB exact, nullable primary key, sequence, schema migration and 64-bit integers',()=>scope(async(db,file)=>{
  const a=await initial(file),blob=randomBytes(26000);
  db.prepare('INSERT INTO stickers(data) VALUES(?)').run(blob);
  db.exec("ALTER TABLE prefs ADD COLUMN extra TEXT; UPDATE prefs SET extra='x' WHERE key IS NULL; PRAGMA user_version=10; INSERT INTO events(id,note) VALUES(9007199254740995,'big');");
  const image=await capture(file),f=delta(a.state,image,a.key);
  const {state}=await accept(a.state,f,a.key,a.authority);
  assert.deepEqual(state.db,image);
  const {result}=await inspect(state.db,r=>{
    const q=r.prepare("SELECT id FROM events WHERE note='big'");q.setReadBigInts(true);
    return {blob:Buffer.from(r.prepare('SELECT data FROM stickers ORDER BY id DESC LIMIT 1').get().data),
      nullKey:r.prepare('SELECT extra FROM prefs WHERE key IS NULL').get().extra,
      version:r.prepare('PRAGMA user_version').get().user_version,big:q.get().id};
  });
  assert.deepEqual(result,{blob,nullKey:'x',version:10,big:9007199254740995n});
}));
test('no-change snapshot does not create new frame',()=>scope(async(db,file)=>{
  const a=await initial(file);assert.equal(delta(a.state,a.image,a.key),null);
  const b=await capture(file);
  // SQLite may alter header bytes only on some runtime builds; exact no-op guarantee is byte-based.
  if(a.image.equals(b))assert.equal(delta(a.state,b,a.key),null);
}));
test('lost/out-of-order, duplicate, stale replay and fork rejected; retry exact object idempotent',()=>scope(async(db,file)=>{
  const a=await initial(file);transaction(db);
  const b=delta(a.state,await capture(file),a.key),s1=apply(a.state,b,a.key,a.authority).state;
  db.exec("INSERT INTO events(note) VALUES('next')");
  const c=delta(s1,await capture(file),a.key);
  assert.throws(()=>apply(a.state,c,a.key,a.authority),/CHAIN_MISMATCH/);
  const s2=apply(s1,c,a.key,a.authority).state;
  assert.equal(apply(s2,c,a.key,a.authority).duplicate,true);
  assert.throws(()=>apply(s2,b,a.key,a.authority),/CHAIN_MISMATCH/);
  const fork=delta(a.state,await capture(file),a.key);
  assert.throws(()=>apply(s1,fork,a.key,a.authority),/CHAIN_MISMATCH/);
  assert.throws(()=>apply(a.state,a.frame,a.key,{...a.authority,epoch:2}),/AUTHORITY_MISMATCH/);
  const other=full(a.image,a.key,a.authority);
  assert.throws(()=>apply(null,other,a.key,a.authority),/BASE_ID_MISMATCH/);
  assert.throws(()=>apply(null,b,a.key,a.authority),/BASE_REQUIRED/);
}));
test('wrong key, truncation and tampering rejected; no previous state mutation',()=>scope(async(db,file)=>{
  const a=await initial(file);transaction(db);
  const b=delta(a.state,await capture(file),a.key),alter=Buffer.from(b);
  alter[40]^=1;
  for(const bad of [alter,b.subarray(0,-8),Buffer.alloc(80)]){
    assert.throws(()=>apply(a.state,bad,a.key,a.authority),/AUTH_FAILED|FRAME_INVALID/);
  }
  assert.throws(()=>apply(a.state,b,randomBytes(32),a.authority),/AUTH_FAILED/);
  assert.deepEqual(a.state.db,a.image);
}));
test('wrong or corrupted local database cannot consume a valid change',()=>scope(async(db,file)=>{
  const a=await initial(file);transaction(db);
  const b=delta(a.state,await capture(file),a.key);
  const copy={...a.state,db:Buffer.from(a.state.db)};copy.db[200]^=1;
  assert.throws(()=>apply(copy,b,a.key,a.authority),/STATE_CORRUPT/);
}));
test('database growth and shrinking VACUUM reconstruct exact bytes',()=>scope(async(db,file)=>{
  const a=await initial(file);
  db.prepare('INSERT INTO stickers(data) VALUES(?)').run(randomBytes(160000));
  const more=await capture(file),s=apply(a.state,delta(a.state,more,a.key),a.key,a.authority).state;
  assert.ok(more.length>a.image.length);
  db.exec('DELETE FROM stickers; VACUUM');
  const less=await capture(file),end=await accept(s,delta(s,less,a.key),a.key,a.authority);
  assert.ok(less.length<more.length);assert.deepEqual(end.state.db,less);
}));
test('failed SQLite validation does not replace last verified state',()=>scope(async(db,file)=>{
  const a=await initial(file);
  // An authenticated byte stream can still be an invalid SQLite DB.
  const bad=Buffer.from(a.image);bad[100]=0xff;
  const f=delta(a.state,bad,a.key);
  await assert.rejects(()=>accept(a.state,f,a.key,a.authority));
  assert.deepEqual(a.state.db,a.image);
}));
test('multiple full snapshots same data use independent nonces; pinned baseline rejects another stream',()=>scope(async(db,file)=>{
  const a=await initial(file);
  const f=full(a.image,a.key,a.authority);assert.notDeepEqual(f,a.frame);
  const other={stream:newStream(),epoch:1},x=full(a.image,a.key,other);
  assert.throws(()=>apply(null,x,a.key,a.authority),/AUTHORITY_MISMATCH/);
}));
test('chain limit requests explicit new baseline before next change',()=>scope(async(db,file)=>{
  const a=await initial(file);let state=a.state;
  for(let i=0;i<MAX_CHAIN;i++){
    db.prepare('INSERT INTO events(note) VALUES(?)').run('step-'+i);
    const f=delta(state,await capture(file),a.key);
    state=apply(state,f,a.key,a.authority).state;
  }
  assert.equal(state.meta.seq,MAX_CHAIN);
  db.exec("INSERT INTO events(note) VALUES('last')");
  await assert.rejects(async()=>delta(state,await capture(file),a.key),/NEW_BASE_REQUIRED/);
}));
test('different SQLite page size requires new baseline',()=>scope(async(db,file)=>{
  const a=await initial(file);
  await temp(async dir=>{
    const path=join(dir,'small-pages.db'),other=new DatabaseSync(path);
    try{other.exec('PRAGMA page_size=1024; CREATE TABLE t(a); INSERT INTO t VALUES(1)');}
    finally{other.close();}
    const otherImage=await capture(path);
    assert.throws(()=>delta(a.state,otherImage,a.key),/NEW_BASE_REQUIRED/);
  });
}));
test('restart reconstructs entire chain against trusted confirmed head, detects lost tail',()=>scope(async(db,file)=>{
  const a=await initial(file);transaction(db);
  const b=delta(a.state,await capture(file),a.key);
  const s1=apply(a.state,b,a.key,a.authority).state;
  db.exec("INSERT INTO events(note) VALUES('restart')");
  const c=delta(s1,await capture(file),a.key),s2=apply(s1,c,a.key,a.authority).state;
  const head={headId:s2.id,sequence:2};
  const recovered=await reconstruct([a.frame,b,c],a.key,a.authority,head);
  assert.deepEqual(recovered.db,s2.db);
  await assert.rejects(()=>reconstruct([a.frame,b],a.key,a.authority,head),/HEAD_INVALID/);
  await assert.rejects(()=>reconstruct([a.frame,c,b],a.key,a.authority,head),/CHAIN_MISMATCH/);
  await assert.rejects(()=>reconstruct([a.frame,b,b],a.key,a.authority,head),/DUPLICATE_IN_CHAIN/);
  await assert.rejects(()=>reconstruct([a.frame,b,c],a.key,a.authority,{...head,headId:s1.id}),/HEAD_MISMATCH/);
}));
