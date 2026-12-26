import {test} from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import {gunzipSync} from 'node:zlib';
import {createService} from '../src.js';
import {acceptsGzip} from '../feeds/json-response.mjs';

const compatible='/mobileappgatewayserviceapi/api/topology/lines';
const rows=n=>Array.from({length:n},(_,i)=>({iIdLinea:`línea-${i}`,sDenominacion:'VALLADOLID – ARROYO'}));

// Raw client: fetch() would hide the encoding actually sent.
function get(port,path,headers={}){
 return new Promise((resolve,reject)=>http.get({port,path,headers,host:'127.0.0.1'},res=>{
  const chunks=[];res.on('data',c=>chunks.push(c)).on('error',reject).on('end',()=>{
   const raw=Buffer.concat(chunks),gzip=res.headers['content-encoding']==='gzip';
   resolve({status:res.statusCode,headers:res.headers,raw,gzip,json:JSON.parse(gzip?gunzipSync(raw):raw)});});
 }).on('error',reject));
}
async function withOrigin(run,options={}){
 const origin={rows:rows(500),calls:0,down:false},clock={now:Date.parse('2026-12-26T12:00:00Z')};
 const originBudget={status:()=>({configured:false}),close(){},fetch:async()=>{
  origin.calls++;if(origin.down)throw Error('unreachable');
  return new Response(JSON.stringify(origin.rows),{headers:{'content-type':'application/json'}});}};
 const server=createService({originBudget,now:()=>clock.now,ttl:{static:1000,schedule:1000,realtime:1000},staleMs:1000,...options});
 await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
 try{await run(server.address().port,origin,clock);}
 finally{server.closeAllConnections();await new Promise(resolve=>server.close(resolve));}
}

test('large answers are compressed only for clients that accept it, with the same content',async()=>{
 await withOrigin(async(port,origin)=>{
  for(const path of ['/v1/lines',compatible]){
   const plain=await get(port,path),packed=await get(port,path,{'accept-encoding':'br, gzip'});
   const content=x=>path===compatible?x.json:x.json.data;
   assert.equal(plain.gzip,false);assert.equal(packed.gzip,true);
   assert.deepEqual(content(plain),origin.rows);assert.deepEqual(content(packed),origin.rows);
   assert.ok(packed.raw.length*3<plain.raw.length);
   for(const answer of [plain,packed]){
    assert.equal(answer.status,200);assert.match(answer.headers.vary,/accept-encoding/i);
    assert.equal(Number(answer.headers['content-length']),answer.raw.length);
    assert.equal(answer.headers['cache-control'],'no-store');assert.match(answer.headers['content-type'],/application\/json/);
   }
  }
 });
});
test('small answers and errors are not compressed',async()=>{
 await withOrigin(async(port,origin)=>{
  origin.rows=rows(1);
  assert.equal((await get(port,'/v1/lines',{'accept-encoding':'gzip'})).gzip,false);
  const missing=await get(port,'/v1/nope',{'accept-encoding':'gzip'});
  assert.equal(missing.status,404);assert.equal(missing.gzip,false);
 });
});
test('prepared answers follow the cache: fresh, refreshed and stale never mix',async()=>{
 await withOrigin(async(port,origin,clock)=>{
  const read=async()=>{const headers={'accept-encoding':'gzip'};const [a,b]=[await get(port,'/v1/lines',headers),await get(port,'/v1/lines')];assert.deepEqual(a.json.data,b.json.data);return [a.json,b.json];};
  const [first,second]=await read();
  assert.equal(first.meta.cache,'refreshed');assert.equal(second.meta.cache,'fresh');assert.equal(origin.calls,1);
  assert.equal((await read())[0].meta.cache,'fresh');
  clock.now+=1500;origin.down=true;
  const [stale]=await read();
  assert.equal(stale.meta.cache,'stale');assert.equal(stale.meta.warning,'origin_unavailable');assert.equal(stale.data.length,500);
  origin.down=false;origin.rows=rows(400);
  const [renewed]=await read();
  assert.equal(renewed.meta.cache,'refreshed');assert.equal(renewed.data.length,400);
  assert.notEqual(renewed.meta.receivedAt,first.meta.receivedAt);
 });
});
test('a large answer is serialized once for all its readers',async()=>{
 await withOrigin(async(port,origin)=>{
  await get(port,'/v1/lines');const {stringify}=JSON;let serialized=0;
  JSON.stringify=(value,...rest)=>{if(value?.length===500||value?.data?.length===500)serialized++;return stringify(value,...rest);};
  try{for(let i=0;i<6;i++)await get(port,'/v1/lines',i%2?{'accept-encoding':'gzip'}:{});}finally{JSON.stringify=stringify;}
  assert.ok(serialized<=1,`serialized ${serialized} times`);assert.equal(origin.calls,1);
 });
});
test('Accept-Encoding preferences are respected',()=>{
 for(const value of ['gzip','GZIP','br, gzip;q=0.5','*','x-gzip'])assert.equal(acceptsGzip(value),true,value);
 for(const value of [undefined,'','identity','br','gzip;q=0','gzip; q=0.0, *','*;q=0'])assert.equal(acceptsGzip(value),false,String(value));
});
