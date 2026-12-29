import {randomBytes} from 'node:crypto';
import {fixture,transaction} from './fixture.mjs';
// 64 independent 128-KiB noise BLOBs. No user files, real records, or network.
export function scaleFixture(path){
  const db=fixture(path);
  try{
    const insert=db.prepare('INSERT INTO stickers(data) VALUES(?)');
    db.exec('BEGIN');
    for(let i=0;i<64;i++)insert.run(randomBytes(128*1024));
    db.exec('COMMIT');
    return db;
  }catch(e){db.close();throw e;}
}
export function scaleChange(db){
  transaction(db);
  // Modify a small portion of a big BLOB, in addition to row-level changes.
  const row=db.prepare('SELECT data FROM stickers WHERE id=2').get();
  const b=Buffer.from(row.data);randomBytes(4096).copy(b,32768);
  db.prepare('UPDATE stickers SET data=? WHERE id=2').run(b);
}
export const SCALE_RANGE=Object.freeze({min:8*1024*1024,max:9*1024*1024,maxDelta:1024*1024});
