import {test} from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import {spawn} from 'node:child_process';
import {existsSync} from 'node:fs';
import {mkdtemp,readFile,rm,writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {createService} from '../src.js';
import {createOriginBudget,unblockOrigin} from '../feeds/origin-budget.mjs';
import {createClientLimit,trustedProxies} from '../feeds/client-limit.mjs';
import {listenerAuthority,listenerUrl} from '../feeds/listener.mjs';
import {createNegativeCache} from '../feeds/negative-cache.mjs';

const compatible='/mobileappgatewayserviceapi/api/';
const stop=n=>'00000000-0000-4000-8000-'+String(n).padStart(12,'0');
const reply=(data,status=200)=>({ok:status>=200&&status<300,status,headers:new Headers(),json:async()=>data});
const delay=()=>new Promise(r=>setTimeout(r,40));
async function withService(options,run){
 const directory=await mkdtemp(path.join(tmpdir(),'client-limits-'));
 const budget=createOriginBudget({directory,env:{ORIGIN_MIN_INTERVAL_MS:'0'}});
 const app=createService({originBudget:budget,...options});
 await new Promise((r,j)=>{app.once('error',j);app.listen(0,'127.0.0.1',r);});
 try{return await run('http://127.0.0.1:'+app.address().port,app.address().port,budget);}
 finally{app.closeAllConnections();await new Promise(r=>app.close(r));await delay();await rm(directory,{recursive:true,force:true});}
}
const request=(remoteAddress,headers={})=>({socket:{remoteAddress},headers});
const denied=(admit,req)=>{try{admit(req);return false;}catch(error){assert.equal(error.code,'client_rate_limited');return true;}};

test('a client address header counts only when a trusted proxy sends it',()=>{
 const options={limit:1,header:'X-Forwarded-For',proxies:'10.0.0.1, 172.16.0.0/12, fd00::/8',now:()=>0};
 const admit=createClientLimit(options),via=(peer,value)=>denied(admit,request(peer,value===undefined?{}:{'x-forwarded-for':value}));
 // A direct client cannot choose its identity.
 assert.equal(via('203.0.113.9','192.0.2.1'),false);assert.equal(via('203.0.113.9','192.0.2.2'),true);
 // Behind the proxy each client is separate, whatever it wrote before.
 assert.equal(via('::ffff:10.0.0.1','192.0.2.1'),false);assert.equal(via('10.0.0.1','198.51.100.1, 192.0.2.1'),true);
 assert.equal(via('10.0.0.1','192.0.2.1, 172.20.0.5'),true);assert.equal(via('fd00::1','2001:db8::1'),false);
 assert.equal(via('fd00::2','2001:db8::1'),true);
 // Without a usable address, the proxy itself is the client.
 assert.equal(via('172.16.0.9','not-an-address'),false);assert.equal(via('172.16.0.9'),true);
});

test('the addresses of one IPv6 /64 share the limit',()=>{
 const admit=createClientLimit({limit:1,now:()=>0}),via=address=>denied(admit,request(address));
 assert.equal(via('2001:db8:1:1::1'),false);
 for(const same of ['2001:db8:1:1::2','2001:0DB8:0001:0001:a:b:c:d','2001:db8:1:1:ffff::'])assert.equal(via(same),true,same);
 for(const other of ['2001:db8:1:2::1','2001:db8::1:1:0:0:1','fe80::1%eth0','::1','64:ff9b:1::192.0.2.1','192.0.2.1','::ffff:192.0.2.2'])assert.equal(via(other),false,other);
 assert.equal(via('fe80::2%eth1'),true);assert.equal(via('192.0.2.2'),true);assert.equal(via('192.0.2.3'),false);
});

test('invalid proxy settings stop the start',()=>{
 for(const text of ['proxy','10.0.0.1/33','10.0.0.0/8/1','10.0.0.0/','::/129'])assert.throws(()=>trustedProxies(text),/TRUSTED_PROXY_ADDRESSES/,text);
 for(const options of [{header:'x-real-ip'},{proxies:'10.0.0.1'}])assert.throws(()=>createClientLimit({limit:1,...options}),/must be set together/);
});

test('only the internal token exempts a client, not a local address',()=>{
 const admit=createClientLimit({limit:1,internalToken:'secret',now:()=>0});
 for(let i=0;i<3;i++)assert.equal(denied(admit,request('203.0.113.9',{'x-buscyl-internal':'secret'})),false);
 assert.equal(denied(admit,request('127.0.0.1')),false);assert.equal(denied(admit,request('127.0.0.1')),true);
 assert.equal(denied(admit,request('127.0.0.1',{'x-buscyl-internal':'secreT'})),true);
 const noToken=createClientLimit({limit:1,now:()=>0});
 assert.equal(denied(noToken,request('127.0.0.1',{'x-buscyl-internal':''})),false);assert.equal(denied(noToken,request('127.0.0.1',{'x-buscyl-internal':''})),true);
});

test('a client over the limit does not get a new quota when many others arrive',()=>{
 let clock=0;const admit=createClientLimit({limit:2,now:()=>clock}),via=n=>denied(admit,request(`10.${n>>16&255}.${n>>8&255}.${n&255}`));
 for(const expected of [false,false,true])assert.equal(via(0),expected);
 assert.equal(via(1),false);
 for(let n=2;n<10000;n++)assert.equal(via(n),false);
 // The table is full: nobody is forgotten and the rest share one quota.
 for(const [n,expected] of [[10000,false],[10001,false],[10002,true],[10000,true],[0,true],[1,false],[1,true],[9999,false]])assert.equal(via(n),expected,String(n));
 clock=60000;assert.equal(via(10002),false);assert.equal(via(0),false);
});

test('the limit starts again each minute',()=>{
 let clock=59000;const admit=createClientLimit({limit:1,now:()=>clock}),req=request('192.0.2.1');
 admit(req);assert.throws(()=>admit(req),error=>error.retryAfter==='1');clock=60000;admit(req);
});

test('a clock that goes back gives nobody a new quota',()=>{
 let clock=600000;const admit=createClientLimit({limit:1,now:()=>clock}),via=n=>denied(admit,request('192.0.2.'+n));
 assert.equal(via(1),false);
 for(const back of [599999,540000,0]){clock=back;assert.equal(via(1),true,String(back));}
 assert.equal(via(2),false);assert.equal(via(2),true); // new clients still have theirs
 clock=659999;assert.equal(via(1),true);clock=660000;assert.equal(via(1),false);
});

test('changing the system time does not affect the quotas of the service',async()=>{
 const {now}=Date;let shift=0;Date.now=()=>now()+shift;
 try{
  await withService({clientLimit:{limit:1,header:'',proxies:''},fetchFn:async()=>reply([])},async base=>{
   const eta=async n=>(await fetch(base+'/v1/estimations?routePointAppId='+stop(n))).status;
   assert.equal(await eta(1),200);
   for(const [n,at] of [[2,-3600000],[3,3600000],[4,0]]){shift=at;assert.equal(await eta(n),429,String(at));}
  });
 }finally{Date.now=now;}
});

test('the limit counts requests that would reach the origin, on every route',async()=>{
 let calls=0;
 await withService({clientLimit:{limit:2,header:'x-real-ip',proxies:'127.0.0.1'},internalToken:'token',fetchFn:async()=>{calls++;return reply([]);}},async base=>{
  const get=(route,headers)=>fetch(base+route,{headers}),a={'x-real-ip':'192.0.2.1'},eta=n=>'/v1/estimations?routePointAppId='+stop(n);
  assert.equal((await get(eta(1),a)).status,200);assert.equal((await get(eta(2),a)).status,200);
  assert.equal((await get(eta(1),a)).status,200); // cached
  assert.equal((await get(compatible+'estimations?routePointAppId=x',a)).status,400); // never leaves the service
  const refused=await get(eta(3),a);
  assert.equal(refused.status,429);assert.equal((await refused.json()).error,'client_rate_limited');assert.ok(Number(refused.headers.get('retry-after'))>=1);
  assert.equal((await get(compatible+'time/zeroTime',a)).status,429);assert.equal((await get('/v1/positions?routeIds='+stop(7),a)).status,429);
  assert.equal(calls,2);
  assert.equal((await get(eta(3),{'x-real-ip':'192.0.2.2'})).status,200);
  for(let i=10;i<15;i++)assert.equal((await get(eta(i),{'x-buscyl-internal':'token'})).status,200);
 });
});

const python=(code,env)=>new Promise((resolve,reject)=>{
 let text='';const child=spawn('python3',['-c',"import sys;sys.path.insert(0,'feeds')\n"+code],{env:{PATH:process.env.PATH,...env},stdio:['ignore','pipe','inherit']});
 child.stdout.on('data',chunk=>{text+=chunk;});child.on('error',reject);child.on('close',()=>resolve(text.trim()));
});
test('the generators identify themselves only where the service listens',async()=>{
 const sent=async(authority,urls,token='t')=>JSON.parse(await python(`import json
from local_source import identified as f
print(json.dumps([not isinstance(f(u),str) and dict(f(u).unredirected_hdrs)=={'X-buscyl-internal':'t'} for u in ${JSON.stringify(urls)}]))`,
  {LINE_SOURCE_TOKEN:token,...(authority&&{LINE_SOURCE_AUTHORITY:JSON.stringify(authority)})}));
 const own=['http://127.0.0.1:3102/lines','http://localhost:3102/lines','http://[::1]:3102/lines','http://192.0.2.10:3102/lines'];
 const other=['http://127.0.0.1:3103/lines','http://192.0.2.11:3102/lines','http://192.0.2.10/lines','https://192.0.2.10:3102/lines','http://example.org:3102/lines','http://127.0.0.1.example.org:3102/x','http://192.0.2.10@example.org:3102/x'];
 const every={addresses:['127.0.0.1','::1','192.0.2.10','fe80::1%eth0'],port:3102};
 assert.deepEqual(await sent(every,own),[true,false,true,true]); // a name may lead to another listener
 assert.deepEqual(await sent(every,other),other.map(()=>false));
 assert.deepEqual(await sent({addresses:['192.0.2.10'],port:3102},own),[false,false,false,true]); // HOST=192.0.2.10
 for(const [authority,token] of [[every,''],[null,'t'],[{port:3102},'t']])assert.deepEqual(await sent(authority,own,token),[false,false,false,false]);
});
test('only the effective address and family of the listener are its own',()=>{
 const interfaces={lo:[{address:'127.0.0.1',family:'IPv4'},{address:'::1',family:'IPv6'}],eth0:[{address:'192.0.2.10',family:'IPv4'},{address:'2001:db8::1',family:'IPv6'}]},port=3102;
 for(const [address,family,addresses,url] of [
  ['0.0.0.0','IPv4',['127.0.0.1','192.0.2.10'],'http://127.0.0.1:3102'],['::','IPv6',['::1','2001:db8::1'],'http://[::1]:3102'],
  ['127.0.0.1','IPv4',['127.0.0.1'],'http://127.0.0.1:3102'],['192.0.2.10','IPv4',['192.0.2.10'],'http://192.0.2.10:3102'],['::1','IPv6',['::1'],'http://[::1]:3102']]){
  assert.deepEqual(JSON.parse(listenerAuthority({address,family,port},interfaces)),{addresses,port});assert.equal(listenerUrl({address,family,port}),url);
 }
});
test('another listener on the same port of the other family never receives the token',async t=>{
 const seen={own:[],other:[]},listen=(name,options)=>new Promise((resolve,reject)=>{const server=http.createServer((req,res)=>{seen[name].push(req.headers['x-buscyl-internal']??null);res.end('{}');});
  server.once('error',reject);server.listen(options,()=>resolve(server));});
 for(const [own,other,ownUrl,otherUrl] of [
  [{host:'0.0.0.0'},{host:'::1'},'127.0.0.1','[::1]'],[{host:'127.0.0.1'},{host:'::1'},'127.0.0.1','[::1]'],[{host:'::',ipv6Only:true},{host:'0.0.0.0'},'[::1]','127.0.0.1']]){
  const servers=[];seen.own=[];seen.other=[];
  try{
   try{servers.push(await listen('own',{...own,port:0}));servers.push(await listen('other',{...other,port:servers[0].address().port}));}
   catch(error){if(['EADDRNOTAVAIL','EAFNOSUPPORT'].includes(error.code)){t.skip('needs IPv6');return;}throw error;}
   const at=servers[0].address(),env={LINE_SOURCE_TOKEN:'t',LINE_SOURCE_AUTHORITY:listenerAuthority(at)};
   await python(`from local_source import open_source as f
for u in ${JSON.stringify([listenerUrl(at),`http://${ownUrl}:${at.port}`,`http://${otherUrl}:${at.port}`,`http://localhost:${at.port}`])}:f(u+'/lines',5).read()`,env);
   assert.deepEqual(seen.own.slice(0,2),['t','t'],own.host);
   assert.equal(seen.own.length+seen.other.length,4);assert.ok(seen.other.length>=1);assert.ok(seen.other.every(x=>x===null),own.host);
  }finally{for(const server of servers){server.closeAllConnections();await new Promise(resolve=>server.close(resolve));}}
 }
});
test('a request with the internal token never goes through a proxy',async()=>{
 const seen={service:[],proxy:[]},start=async name=>{const server=http.createServer((req,res)=>{seen[name].push([req.url,req.headers['x-buscyl-internal']]);res.end('{}');});
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));return server;};
 const service=await start('service'),proxy=await start('proxy'),{port}=service.address();
 try{
  const env={LINE_SOURCE_TOKEN:'t',LINE_SOURCE_AUTHORITY:JSON.stringify({addresses:['127.0.0.1'],port}),http_proxy:'http://127.0.0.1:'+proxy.address().port};
  await python(`from local_source import open_source as f
f('http://127.0.0.1:${port}/lines',5).read()
f('http://other.example/lines',5).read()`,env);
  assert.deepEqual(seen.service,[['/lines','t']]);assert.deepEqual(seen.proxy,[['http://other.example/lines',undefined]]);
 }finally{for(const server of [service,proxy]){server.closeAllConnections();await new Promise(resolve=>server.close(resolve));}}
});

test('the negative cache is bounded, forgets expired entries and keeps no error objects',()=>{
 let clock=0;const cache=createNegativeCache({ttlMs:100,maxEntries:3,now:()=>clock});
 const absent=data=>Object.assign(Error('origin_http_error'),{status:404,data});
 for(let i=0;i<5;i++)cache.remember('k'+i,absent({i}));
 assert.equal(cache.size,3);assert.equal(cache.get('k1'),null);
 const first=cache.get('k4'),second=cache.get('k4');
 assert.deepEqual(first.data,{i:4});assert.equal(first.status,404);assert.notEqual(first,second);assert.notEqual(first.data,second.data);
 cache.remember('big',absent({text:'x'.repeat(5000)}));assert.equal(cache.get('big'),null); // never answered with a different body
 cache.remember('other',Object.assign(Error('x'),{status:500}));assert.equal(cache.get('other'),null);
 clock=100;cache.get('unrelated');assert.equal(cache.size,0);
});

test('an origin 404 is remembered briefly and does not open the circuit for other requests',async()=>{
 let calls=0,clock=Date.parse('2026-12-24T12:00:00Z');
 await withService({now:()=>clock,negativeTtlMs:1000,fetchFn:async url=>{calls++;return String(url).includes('estimations')?reply({},404):reply([]);}},async(base,port,budget)=>{
  const missing=n=>fetch(base+compatible+'estimations?routePointAppId='+stop(n));
  for(let i=0;i<3;i++)assert.equal((await missing(1)).status,404);
  assert.equal(calls,1);
  for(let i=2;i<6;i++)assert.equal((await missing(i)).status,404);
  assert.equal(budget.status().cooldownReason,null);
  assert.equal((await fetch(base+'/v1/lines')).status,200);
  const before=calls;clock+=1001;await missing(1);assert.equal(calls,before+1);
 });
});

test('a 404 keeps the original answer whichever interface asked first',async()=>{
 let calls=0;const detail={detail:'original'};
 await withService({fetchFn:async()=>{calls++;return reply(detail,404);}},async base=>{
  for(const [n,routes] of [[1,['/v1/',compatible]],[2,[compatible,'/v1/']]]){
   const answers=[];for(const route of routes)answers.push(await fetch(`${base}${route}estimations?routePointAppId=${stop(n)}`));
   const original=answers[routes.indexOf(compatible)];
   assert.equal(original.status,404);assert.deepEqual(await original.json(),detail);assert.equal(calls,n);
  }
 });
});

test('a 404 to a query of several resources is not remembered',async()=>{
 let calls=0;
 await withService({fetchFn:async()=>{calls++;return reply({},404);}},async base=>{
  const batch=()=>fetch(base+compatible+'vehiclestatus/vehiclepositions',{method:'POST',body:JSON.stringify([stop(1),stop(2)])});
  await batch();await batch();assert.equal(calls,2);
  const v1=()=>fetch(`${base}/v1/positions?routeIds=${stop(1)},${stop(2)}`);
  await v1();await v1();assert.equal(calls,4);
 });
});

test('only a 404 to one resource by its ID is remembered, and only with its whole body',async()=>{
 let calls=0,body={};
 await withService({fetchFn:async()=>{calls++;return reply(body,404);}},async base=>{
  const twice=async route=>{const before=calls;const answers=[];for(let i=0;i<2;i++){const r=await fetch(base+route);assert.equal(r.status,route.startsWith('/v1/')?502:404,route);answers.push(await r.text());}assert.equal(answers[0],answers[1]);return calls-before;};
  const of=(n,date='2026-12-24')=>({one:[`geometry?routeAppId=${stop(n)}`,`arrivals?organizationAppId=1&serviceJourneyAppId=${stop(n)}&date=${date}`,`estimations?routePointAppId=${stop(n)}`],
   many:['lines','routes','stops','routeStops','operators','version',`trips?organizationAppId=1&routeAppId=${stop(n)}&date=${date}`]});
  for(const route of of(1).one)assert.equal(await twice('/v1/'+route),1,route);
  for(const route of of(1).many)assert.equal(await twice('/v1/'+route),2,route);
  for(const [route,times] of [[`cartography/routeCoordinates?routeAppId=${stop(2)}`,1],[`estimations?routePointAppId=${stop(2)}`,1],['topology/lines',2],['time/zeroTime',2],['timetable/routes?x=1',2],['cartography/coordinates',2]])assert.equal(await twice(compatible+route),times,route);
  body={text:'x'.repeat(5000)};
  assert.equal(await twice(compatible+`estimations?routePointAppId=${stop(3)}`),2);
 });
});

test('origin 5xx responses still open the circuit',async()=>{
 await withService({fetchFn:async()=>reply({},500)},async(base,port,budget)=>{
  for(let i=0;i<3;i++)await fetch(base+'/v1/estimations?routePointAppId='+stop(i));
  assert.equal(budget.status().cooldownReason,'transport');
 });
});

test('an operator can clear an access block only while the service is stopped',async()=>{
 const directory=await mkdtemp(path.join(tmpdir(),'unblock-'));
 const options={directory,env:{ORIGIN_MIN_INTERVAL_MS:'0'}};
 const url='https://example.org'+compatible+'topology/lines',marker=path.join(directory,'.origin-blocked.json');
 const unblock=()=>new Promise((resolve,reject)=>{
  const child=spawn(process.execPath,['feeds/unblock-origin.mjs'],{env:{PATH:process.env.PATH,LINE_DATA_DIR:directory},stdio:'ignore'});
  child.on('error',reject);child.on('close',resolve);
 });
 let budget=createOriginBudget(options);
 try{
  await budget.fetch(url,{},async()=>reply({},403));
  await writeFile(marker,'{}');
  assert.equal(budget.status().blocked,true);
  assert.notEqual(await unblock(),0);assert.ok(existsSync(marker));
  budget.close();await delay();
  assert.equal(await unblock(),0);assert.equal(existsSync(marker),false);
  budget=createOriginBudget(options);await budget.start();
  assert.equal(budget.status().blocked,false);
  assert.equal(budget.status().counts.total,1); // the daily budget is not refunded
  assert.equal((await budget.fetch(url,{},async()=>reply([]))).status,200);
 }finally{budget.close();await delay();await rm(directory,{recursive:true,force:true});}
});

test('unblocking keeps every counter and refuses a state it cannot validate',async()=>{
 const directory=await mkdtemp(path.join(tmpdir(),'unblock-state-')),file=path.join(directory,'.origin-ledger.json');
 const profile={minuteRate:10,minuteBurst:5,hourRate:100,hourBurst:50,auxRate:0,auxBurst:0};
 const good={version:1,day:'2026-12-24',counts:{static:3,realtime:4,total:7},cooldownUntil:5,cooldownReason:'rate_limit',lastStart:9,failures:2,blocked:true,
  auxiliary:{day:'2026-12-24',count:1},rate:{version:1,profile,at:9,lastReservationAt:9,tokens:{minute:7,hour:8,aux:0},auxTelemetry:{day:'2026-12-24',count:1}}};
 try{
  const wrong=[{day:'today'},{counts:{static:3,realtime:4,total:8}},{counts:{static:-1,realtime:1,total:0}},{cooldownUntil:'5'},{cooldownReason:'other'},
   {failures:-1},{lastStart:null},{auxiliary:{day:'2026-12-24',count:51}},{rate:{...good.rate,tokens:{minute:-1,hour:8,aux:0}}},{rate:null},{blocked:'yes'},{version:2}];
  for(const change of wrong){
   const text=JSON.stringify({...good,...change});await writeFile(file,text);
   await assert.rejects(unblockOrigin(directory),error=>error.code==='origin_ledger_invalid',text);assert.equal(await readFile(file,'utf8'),text);
  }
  await writeFile(file,'{');await assert.rejects(unblockOrigin(directory),error=>error.code==='origin_ledger_invalid');
  await writeFile(file,JSON.stringify(good));assert.equal(await unblockOrigin(directory),true);
  assert.deepEqual(JSON.parse(await readFile(file,'utf8')),{...good,blocked:false});
  assert.equal(await unblockOrigin(directory),false);
 }finally{await delay();await rm(directory,{recursive:true,force:true});}
});
