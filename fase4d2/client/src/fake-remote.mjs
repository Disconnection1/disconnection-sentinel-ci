// LOCAL TEST DOUBLE. No sockets, R2, real credentials, or Worker calls.
import {frameId} from './frames.mjs';
import {authorityOk,equalAuthority,limitsOk,requireOk,isId,tx,openDb,DEFAULT_BYTES,DEFAULT_FRAMES} from './journal.mjs';
export function fakeRemote(file,authority,{create=false,maxBytes=DEFAULT_BYTES,maxFrames=DEFAULT_FRAMES}={}){
  authorityOk(authority);authority=Object.freeze({stream:authority.stream,epoch:authority.epoch,baseId:authority.baseId});if(create)limitsOk(maxBytes,maxFrames);
  const db=openDb(file,create);
  try{
    if(create)tx(db,()=>{
      db.exec(`CREATE TABLE config(singleton INTEGER PRIMARY KEY CHECK(singleton=1),stream TEXT,epoch INTEGER,baseId TEXT,activeEpoch INTEGER,maxBytes INTEGER,maxFrames INTEGER);
        CREATE TABLE objects(id TEXT PRIMARY KEY,body BLOB NOT NULL);
        CREATE TABLE published(seq INTEGER PRIMARY KEY,id TEXT NOT NULL UNIQUE REFERENCES objects(id),parent TEXT);
      `);
      db.prepare('INSERT INTO config VALUES(1,?,?,?,?,?,?)').run(authority.stream,authority.epoch,authority.baseId,authority.epoch,maxBytes,maxFrames);
    });
    const config=db.prepare('SELECT * FROM config WHERE singleton=1').get();
    requireOk(config&&equalAuthority(config,authority),'REMOTE_AUTHORITY');limitsOk(config.maxBytes,config.maxFrames);
    const stats=()=>db.prepare('SELECT count(*) AS objects,coalesce(sum(length(body)),0) AS bytes FROM objects').get();
    const fence=a=>{
      const live=db.prepare('SELECT activeEpoch FROM config WHERE singleton=1').get().activeEpoch;
      requireOk(equalAuthority(a,config)&&a.epoch===live,'FENCE_REJECTED');
    };
    const read=id=>{
      requireOk(isId(id),'OBJECT_ID');
      const row=db.prepare('SELECT body FROM objects WHERE id=?').get(id);
      requireOk(row,'OBJECT_MISSING');
      const body=Buffer.from(row.body);
      requireOk(frameId(body)===id,'OBJECT_CORRUPT');
      return body;
    };
    return {
      close(){db.close();},
      status(){return {...stats(),published:db.prepare('SELECT count(*) AS n FROM published').get().n};},
      revoke(epoch){
        requireOk(Number.isSafeInteger(epoch),'EPOCH_INVALID');
        tx(db,()=>{
          const live=db.prepare('SELECT activeEpoch FROM config WHERE singleton=1').get().activeEpoch;
          requireOk(epoch>live,'EPOCH_INVALID');
          db.prepare('UPDATE config SET activeEpoch=? WHERE singleton=1').run(epoch);
        });
      },
      put(a,c){
        return tx(db,()=>{
          fence(a);requireOk(isId(c.id)&&Buffer.isBuffer(c.body)&&frameId(c.body)===c.id,'OBJECT_HASH');
          const old=db.prepare('SELECT 1 FROM objects WHERE id=?').get(c.id);
          if(old){requireOk(read(c.id).equals(c.body),'OBJECT_CONFLICT');return {duplicate:true};}
          const s=stats();requireOk(s.objects<config.maxFrames&&s.bytes+c.body.length<=config.maxBytes,'REMOTE_FULL');
          db.prepare('INSERT INTO objects VALUES(?,?)').run(c.id,c.body);
          return {duplicate:false};
        });
      },
      get(id){return read(id);},
      publish(a,c){
        return tx(db,()=>{
          fence(a);requireOk(Number.isSafeInteger(c.seq)&&c.seq>=0&&c.seq<config.maxFrames&&isId(c.id),'PUBLISH_INVALID');
          read(c.id); // Never advance the head unless the object exists and matches.
          const existing=db.prepare('SELECT id,parent FROM published WHERE seq=?').get(c.seq);
          if(existing)requireOk(existing.id===c.id&&existing.parent===c.parent,'PUBLISH_CONFLICT');
          else{
            const h=db.prepare('SELECT seq,id FROM published ORDER BY seq DESC LIMIT 1').get();
            requireOk(c.seq===(h?h.seq+1:0)&&c.parent===(h?h.id:null)&& (h||c.id===config.baseId),'PUBLISH_ORDER');
            db.prepare('INSERT INTO published VALUES(?,?,?)').run(c.seq,c.id,c.parent);
          }
          return {...authority,seq:c.seq,id:c.id};
        });
      },
      confirmed(){
        // One synchronous query provides the published object list at a single snapshot.
        const rows=db.prepare('SELECT p.seq,p.id,p.parent,o.body FROM published p LEFT JOIN objects o ON o.id=p.id ORDER BY p.seq').all();
        const last=rows.at(-1);
        if(!last)return null;
        const frames=rows.map((r,i)=>{
          requireOk(r.body,'OBJECT_MISSING');const b=Buffer.from(r.body);
          requireOk(r.seq===i&&r.parent===(i===0?null:rows[i-1].id)&&frameId(b)===r.id,'REMOTE_CHAIN');
          return b;
        });
        return {headId:last.id,sequence:last.seq,frames};
      }
    };
  }catch(e){db.close();throw e;}
}
