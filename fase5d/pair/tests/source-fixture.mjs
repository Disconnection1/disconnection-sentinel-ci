import {mkdtempSync,mkdirSync,rmSync,copyFileSync,chmodSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {randomBytes} from 'node:crypto';
import {DatabaseSync} from 'node:sqlite';
export function synthetic({large=false,recoveredDir=null}={}){
  const home=mkdtempSync(join(tmpdir(),'sentinel4l1-')),dir=join(home,'DISCONNECTION','data');
  mkdirSync(dir,{recursive:true});const file=join(dir,'disconnection.db');
  if(recoveredDir){copyFileSync(join(recoveredDir,'db/disconnection.db'),file);chmodSync(file,0o600);}
  const db=new DatabaseSync(file);
  if(recoveredDir){db.exec('PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0');const v=db.prepare('PRAGMA user_version').get().user_version;db.exec('PRAGMA user_version='+v);}
  else db.exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE example(id INTEGER PRIMARY KEY,value TEXT); CREATE TABLE blobs(id INTEGER PRIMARY KEY,value BLOB); INSERT INTO example VALUES(1,'synthetic-only');");
  if(large&&!recoveredDir){
    const ins=db.prepare('INSERT INTO blobs(value) VALUES(?)');
    db.exec('BEGIN');for(let i=0;i<8;i++)ins.run(randomBytes(1024*1024));db.exec('COMMIT');
    db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
  }
  return {home,dir,file,db,change(){db.exec("INSERT INTO example(value) VALUES('synthetic-change')");},close(){try{db.close();}finally{rmSync(home,{recursive:true,force:true});}}};
}
