import {test} from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import {gunzipSync} from 'node:zlib';
import {createService} from '../src.js';
import {createJsonResponder,negotiate} from '../feeds/json-response.mjs';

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
 for(const value of ['gzip','GZIP','br, gzip;q=0.5','*','x-gzip','gzip ; q=1','gzip;q=0.001','identity;q=0.5, gzip','identity;q=0, *','deflate,gzip;foo=bar'])assert.equal(negotiate(value).gzip,true,value);
 for(const value of [undefined,'','identity','br','gzip;q=0','gzip; q=0.0, *','*;q=0','gzip;q=','gzip;q=x','gzip;q=2','gzip;q=-1','identity, gzip;q=0.5','gzipped'])assert.equal(negotiate(value).gzip,false,String(value));
 // The plain text is acceptable unless it is excluded.
 for(const value of [undefined,'','br','gzip','*','gzip;q=0','identity;q=0.001, *;q=0','identity, gzip;q=0'])assert.equal(negotiate(value).plain,true,String(value));
 for(const value of ['identity;q=0','*;q=0','gzip, *;q=0','gzip, identity;q=0','identity;q=0, *','br, identity;q=0'])assert.equal(negotiate(value).plain,false,value);
 // Any accepted gzip is better than an excluded plain text.
 assert.deepEqual(negotiate('gzip;q=0.1, identity;q=0'),{gzip:true,plain:false});
});
test('the negotiated encoding is the one sent',async()=>{
 await withOrigin(async port=>{
  for(const [value,gzip] of [['gzip',true],['*',true],['gzip;q=0, *',false],['identity;q=1, gzip;q=0.5',false],['br',false],['gzip;q=bad',false]]){
   const answer=await get(port,'/v1/lines',{'accept-encoding':value});
   assert.equal(answer.gzip,gzip,value);assert.equal(answer.headers['content-encoding'],gzip?'gzip':undefined);
   assert.match(answer.headers.vary,/accept-encoding/i);assert.equal(answer.json.data.length,500);
  }
 });
});

// Calls the responder without a server. A pending compression is finished by hand.
const big=(n,size=20000)=>({n,text:'x'.repeat(size)});
function call(respond,data,meta,accept='gzip'){
 const headers={};const answer={headers};
 const res={appendHeader(k,v){headers[k.toLowerCase()]=v;},setHeader(k,v){headers[k.toLowerCase()]=v;},writeHead(status,more){answer.status=status;Object.assign(headers,more);},end(body){answer.body=body;}};
 return respond({headers:{'accept-encoding':accept}},res,data,meta).then(()=>({...answer,gzip:headers['content-encoding']==='gzip'}));
}
test('a client that excludes the plain text never gets it',async()=>{
 await withOrigin(async(port,origin)=>{
  for(const size of [1,500])for(const path of ['/v1/lines',compatible]){
   origin.rows=rows(size);
   for(const accept of ['gzip, identity;q=0','gzip, *;q=0','identity;q=0, *']){
    const answer=await get(port,path,{'accept-encoding':accept});
    assert.equal(answer.status,200);assert.equal(answer.gzip,true,`${size} ${accept}`);assert.match(answer.headers.vary,/accept-encoding/i);
   }
   for(const accept of ['identity;q=0','br, identity;q=0','*;q=0','gzip;q=0, identity;q=0']){
    const answer=await get(port,path,{'accept-encoding':accept});
    assert.equal(answer.status,406,accept);assert.equal(answer.json.error,'encoding_not_acceptable');
   }
  }
 });
});
test('without compression, a client that excludes the plain text is asked to retry',async()=>{
 const strict='gzip, identity;q=0',release=[];
 const busy=createJsonResponder({maxCompressions:1,compress:()=>new Promise(resolve=>release.push(()=>resolve(Buffer.from('zip'))))});
 const waiting=call(busy,big(1));
 for(const data of [big(2),{small:true}]){
  const refused=await call(busy,data,undefined,strict);
  assert.equal(refused.status,503);assert.equal(refused.gzip,false);assert.equal(refused.headers['retry-after'],'1');assert.deepEqual(JSON.parse(refused.body),{error:'compression_unavailable'});
 }
 release[0]();assert.equal((await waiting).gzip,true);
 let calls=0;const failing=createJsonResponder({compress:async()=>{if(++calls===1)throw Error('zlib');return Buffer.from('zip');}});
 const {error}=console;console.error=()=>{};let first;try{first=await call(failing,big(3),undefined,strict);}finally{console.error=error;}
 assert.equal(first.status,503);assert.equal((await call(failing,big(3),undefined,strict)).gzip,true);
});
test('a compression failure answers with plain JSON and is not remembered',async()=>{
 let calls=0;const respond=createJsonResponder({compress:async body=>{if(++calls===1)throw Error('zlib');return body.subarray(0,10);}}),data=big(1);
 const {error}=console;console.error=()=>{};let first;try{first=await call(respond,data);}finally{console.error=error;}
 assert.equal(first.status,200);assert.equal(first.gzip,false);assert.deepEqual(JSON.parse(first.body),data);
 assert.equal((await call(respond,data)).gzip,true);assert.equal(calls,2);assert.equal(respond.usage().compressing,0);
});
test('simultaneous compressions are limited, shared and never queued',async()=>{
 const release=[];const respond=createJsonResponder({maxCompressions:2,compress:()=>new Promise(resolve=>release.push(()=>resolve(Buffer.from('zip'))))});
 const [a,b,c]=[big(1),big(2),big(3)],waiting=[call(respond,a),call(respond,b),call(respond,a)];
 const plain=await call(respond,c);assert.equal(plain.gzip,false);assert.deepEqual(JSON.parse(plain.body),c);
 assert.equal(release.length,2);release.forEach(done=>done());
 assert.deepEqual((await Promise.all(waiting)).map(x=>x.gzip),[true,true,true]);
 const later=call(respond,c);release.at(-1)();assert.equal((await later).gzip,true);
});
test('prepared answers never exceed the memory limit and keep the recent ones',async()=>{
 let calls=0;const respond=createJsonResponder({maxBytes:70000,compress:async()=>{calls++;return Buffer.alloc(1000);}}),items=[1,2,3,4,5].map(n=>big(n));
 for(const item of items){assert.equal((await call(respond,item)).gzip,true);await call(respond,items[0]);assert.ok(respond.usage().bytes<=70000);}
 assert.equal(respond.usage().entries,3);assert.equal(calls,5); // the first one, always in use, was compressed once
 const huge=await call(respond,big(9,90000));assert.equal(huge.gzip,true);assert.equal(respond.usage().entries,3); // too big to keep, evicts nothing
});
test('alternating the normalized and compatible forms of one answer compresses each once',async()=>{
 let calls=0;const respond=createJsonResponder({compress:async body=>{calls++;return body;}}),data=big(1),meta={cache:'fresh'};
 for(let i=0;i<4;i++){assert.deepEqual(JSON.parse((await call(respond,data)).body),data);assert.deepEqual(JSON.parse((await call(respond,data,meta)).body),{data,meta});}
 assert.equal(calls,2);
});
