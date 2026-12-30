import {createServer} from 'node:http';
import {Readable} from 'node:stream';
import {once} from 'node:events';
export async function listenFixture(f){
 const server=createServer(async(req,res)=>{
  try{
   const chunks=[];let n=0;
   for await(const b of req){n+=b.length;if(n>10*1024**2+16384)throw Error('LIMIT');chunks.push(b);}
   const r=await f.route(new Request('http://127.0.0.1:'+server.address().port+req.url,{method:req.method,headers:req.headers,body:['GET','HEAD'].includes(req.method)?undefined:Buffer.concat(chunks)}),f.env);
   res.writeHead(r.status,Object.fromEntries(r.headers));if(r.body)Readable.fromWeb(r.body).pipe(res);else res.end();
  }catch{res.writeHead(503);res.end();}
 });
 server.listen(0,'127.0.0.1');await once(server,'listening');
 return {url:'http://127.0.0.1:'+server.address().port,close:()=>new Promise(r=>{server.close(r);server.closeAllConnections();})};
}
