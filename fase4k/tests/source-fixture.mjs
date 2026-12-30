import {mkdtempSync,mkdirSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {randomBytes} from 'node:crypto';
import {DatabaseSync} from 'node:sqlite';
export function synthetic({large=false}={}){
  const home=mkdtempSync(join(tmpdir(),'sentinel4k-')),dir=join(home,'DISCONNECTION','data');
  mkdirSync(dir,{recursive:true});const file=join(dir,'disconnection.db');
  const db=new DatabaseSync(file);
  db.exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE example(id INTEGER PRIMARY KEY,value TEXT); CREATE TABLE blobs(id INTEGER PRIMARY KEY,value BLOB); INSERT INTO example VALUES(1,'synthetic-only');");
  if(large){
    const ins=db.prepare('INSERT INTO blobs(value) VALUES(?)');
    db.exec('BEGIN');for(let i=0;i<8;i++)ins.run(randomBytes(1024*1024));db.exec('COMMIT');
    db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
  }
  return {home,dir,file,db,change(){db.exec("INSERT INTO example(value) VALUES('synthetic-change')");},close(){try{db.close();}finally{rmSync(home,{recursive:true,force:true});}}};
}
