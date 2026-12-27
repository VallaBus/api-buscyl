import {test} from 'node:test';
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {existsSync} from 'node:fs';
import {mkdtemp,readFile,rm,writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {createService} from '../src.js';
import {createOriginBudget,unblockOrigin} from '../feeds/origin-budget.mjs';
import {createClientLimit,trustedProxies} from '../feeds/client-limit.mjs';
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

test('the limit starts again each minute',()=>{
 let clock=59000;const admit=createClientLimit({limit:1,now:()=>clock}),req=request('192.0.2.1');
 admit(req);assert.throws(()=>admit(req),error=>error.retryAfter==='1');clock=60000;admit(req);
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

test('the generators identify themselves only to the local service',async()=>{
 const code="import sys;sys.path.insert(0,'feeds')\nfrom local_source import identified as f\nfor u in ('http://127.0.0.1:3102/lines','http://example.org/lines','http://127.0.0.1.example.org/x'):\n r=f(u);print(isinstance(r,str) or dict(r.unredirected_hdrs))";
 const run=env=>new Promise((resolve,reject)=>{let text='';const child=spawn('python3',['-c',code],{env:{PATH:process.env.PATH,...env},stdio:['ignore','pipe','inherit']});
  child.stdout.on('data',chunk=>{text+=chunk;});child.on('error',reject);child.on('close',()=>resolve(text.trim().split('\n')));});
 assert.deepEqual(await run({LINE_SOURCE_TOKEN:'t'}),["{'X-buscyl-internal': 't'}",'True','True']);
 assert.deepEqual(await run({}),['True','True','True']);
});

test('the negative cache is bounded, forgets expired entries and keeps no error objects',()=>{
 let clock=0;const cache=createNegativeCache({ttlMs:100,maxEntries:3,now:()=>clock});
 const absent=data=>Object.assign(Error('origin_http_error'),{status:404,data});
 for(let i=0;i<5;i++)cache.remember('k'+i,absent({i}));
 assert.equal(cache.size,3);assert.equal(cache.get('k1'),null);
 const first=cache.get('k4'),second=cache.get('k4');
 assert.deepEqual(first.data,{i:4});assert.equal(first.status,404);assert.notEqual(first,second);assert.notEqual(first.data,second.data);
 cache.remember('big',absent({text:'x'.repeat(5000)}));assert.equal(cache.get('big').status,404);assert.equal(cache.get('big').data,undefined);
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
