import {DatabaseSync} from 'node:sqlite';
import {randomBytes} from 'node:crypto';
export function fixture(path,{large=false}={}){
  const db=new DatabaseSync(path);
  db.exec(`PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;
    CREATE TABLE licenses(id TEXT PRIMARY KEY, credits INTEGER NOT NULL);
    CREATE TABLE redeemed(id TEXT PRIMARY KEY, license TEXT REFERENCES licenses(id) ON DELETE CASCADE);
    CREATE TABLE ranking(group_id TEXT,user_id TEXT,xp INTEGER,PRIMARY KEY(group_id,user_id));
    CREATE TABLE stickers(id INTEGER PRIMARY KEY AUTOINCREMENT, data BLOB);
    CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT,note TEXT);
    CREATE TABLE prefs(key TEXT PRIMARY KEY,value TEXT);
    INSERT INTO licenses VALUES('test-a',4),('test-b',7);
    INSERT INTO redeemed VALUES('order-a','test-a'),('order-b','test-b');
    INSERT INTO ranking VALUES('g','a',100),('g','b',200);
    INSERT INTO events(note) VALUES('initial');
    INSERT INTO prefs VALUES(NULL,'nullable-key'),('language','es');
    PRAGMA user_version=9;
  `);
  const s=db.prepare('INSERT INTO stickers(data) VALUES(?)');
  s.run(randomBytes(large?1600*1024:24000));
  if(large){
    // Simulate reusable database pages as observed in the real audit.
    db.exec('CREATE TABLE filler(id INTEGER PRIMARY KEY, data BLOB)');
    const insert=db.prepare('INSERT INTO filler(data) VALUES(?)');
    db.exec('BEGIN');
    for(let i=0;i<6;i++)insert.run(randomBytes(1024*1024));
    db.exec('COMMIT; DELETE FROM filler;');
  }
  return db;
}
export function transaction(db){
  db.exec(`BEGIN;
    UPDATE licenses SET credits=credits-1 WHERE id='test-a';
    INSERT INTO redeemed VALUES('order-c','test-a');
    DELETE FROM licenses WHERE id='test-b';
    DELETE FROM ranking WHERE user_id='b';
    UPDATE ranking SET xp=xp+15 WHERE user_id='a';
    INSERT INTO events(note) VALUES('confirmed');
    UPDATE prefs SET value='pt' WHERE key='language';
    COMMIT;`);
}
