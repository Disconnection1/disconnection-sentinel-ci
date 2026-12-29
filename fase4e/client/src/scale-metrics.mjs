import {performance} from 'node:perf_hooks';
// Only method categories, elapsed time, intended body bytes and verified read
// bytes. Never print IDs, paths, tokens, data or a per-request URL.
export function measure(){
  const t=performance.now(),cpu=process.cpuUsage(),rows=new Map();
  function wrap(remote){
    return Object.fromEntries(Object.entries(remote).map(([name,fn])=>[name,async(...args)=>{
      const start=performance.now(),kind=name==='lease'?'lease-'+args[0]:name;
      const v=rows.get(kind)??{calls:0,ok:0,fail:0,ms:0,max:0,bodyBytes:0,verifiedBytes:0};rows.set(kind,v);
      v.calls++;if(name==='upload')v.bodyBytes+=args[1]?.length??0;
      try{const result=await fn(...args);v.ok++;if(name==='get')v.verifiedBytes+=result?.length??0;return result;}
      catch(e){v.fail++;throw e;}
      finally{const elapsed=performance.now()-start;v.ms+=elapsed;v.max=Math.max(v.max,elapsed);}
    }]));
  }
  function report(write=console.log){
    for(const [name,v] of rows)write('4E METRICA '+name+' · llamadas '+v.calls+' · ok '+v.ok+' · rechazos '+v.fail+' · total '+Math.round(v.ms)+' ms · máximo '+Math.round(v.max)+' ms · bytes solicitados '+v.bodyBytes+' · bytes verificados '+v.verifiedBytes);
    const used=process.cpuUsage(cpu);
    write('4E CLIENTE · total '+Math.round(performance.now()-t)+' ms · CPU '+Math.round((used.user+used.system)/1000)+' ms · RSS pico proceso '+(process.resourceUsage().maxRSS/1024).toFixed(1)+' MiB');
  }
  return {wrap,report};
}
