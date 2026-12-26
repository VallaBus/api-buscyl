import {test} from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import {spawn} from 'node:child_process';
import {existsSync} from 'node:fs';
import {mkdtemp,rm,writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {createService} from '../src.js';
import {createOriginBudget} from '../feeds/origin-budget.mjs';

const compatible='/mobileappgatewayserviceapi/api/';
const stop=n=>'00000000-0000-4000-8000-'+String(n).padStart(12,'0');
const reply=(data,status=200)=>({ok:status>=200&&status<300,status,headers:new Headers(),json:async()=>data});
const delay=()=>new Promise(r=>setTimeout(r,40));
async function withService(options,run){
 const directory=await mkdtemp(path.join(tmpdir(),'hardening-'));
 const budget=createOriginBudget({directory,env:{ORIGIN_MIN_INTERVAL_MS:'0'}});
 const app=createService({originBudget:budget,...options});
 await new Promise((r,j)=>{app.once('error',j);app.listen(0,'127.0.0.1',r);});
 try{return await run('http://127.0.0.1:'+app.address().port,app.address().port,budget);}
 finally{app.closeAllConnections();await new Promise(r=>app.close(r));await delay();await rm(directory,{recursive:true,force:true});}
}
// fetch() normalizes the request target, so send it verbatim.
const raw=(port,target)=>new Promise((resolve,reject)=>{
 let text='';
 const socket=net.connect(port,'127.0.0.1',()=>socket.write(`GET ${target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n`));
 socket.on('data',chunk=>{text+=chunk;});socket.on('error',reject);socket.on('close',()=>resolve(text));
 socket.setTimeout(3000,()=>socket.destroy(Error('no response')));
});

test('a malformed request target is rejected and the service keeps running',async()=>{
 await withService({fetchFn:async()=>reply([])},async(base,port)=>{
  assert.match(await raw(port,'//'),/^HTTP\/1\.1 400 /);
  assert.equal((await fetch(base+'/v1/health')).status,200);
 });
});

test('unknown parameters on known compatible routes share one cache entry and are not forwarded',async()=>{
 const seen=[];
 await withService({fetchFn:async url=>{seen.push(String(url));return reply([]);}},async(base,port,budget)=>{
  for(let i=0;i<5;i++)assert.equal((await fetch(base+compatible+'topology/lines?x='+i)).status,200);
  assert.equal(seen.length,1);assert.equal(new URL(seen[0]).search,'');
  assert.equal(budget.status().counts.total,1);
  await fetch(base+compatible+'estimations?x=1&routePointAppId='+stop(1));
  await fetch(base+'/v1/estimations?routePointAppId='+stop(1));
  assert.equal(seen.length,2);assert.equal(new URL(seen[1]).search,'?routePointAppId='+stop(1));
 });
});

test('optional client limit counts cache misses only and separates clients',async()=>{
 let calls=0;
 await withService({clientMissLimit:2,clientAddressHeader:'x-real-ip',fetchFn:async()=>{calls++;return reply([]);}},async base=>{
  const get=(route,ip)=>fetch(base+route,{headers:ip?{'x-real-ip':ip}:{}});
  const eta=n=>'/v1/estimations?routePointAppId='+stop(n);
  assert.equal((await get(eta(1),'192.0.2.1')).status,200);
  assert.equal((await get(eta(2),'192.0.2.1')).status,200);
  assert.equal((await get(eta(1),'192.0.2.1')).status,200); // cached
  const denied=await get(eta(3),'192.0.2.1');
  assert.equal(denied.status,429);assert.equal((await denied.json()).error,'client_rate_limited');
  assert.ok(Number(denied.headers.get('retry-after'))>=1);
  assert.equal((await get(compatible+'time/zeroTime?x=1','192.0.2.1')).status,429);
  assert.equal((await get('/v1/positions?routeIds='+stop(7),'192.0.2.1')).status,429);
  assert.equal(calls,2);
  assert.equal((await get(eta(3),'192.0.2.2')).status,200);
  // The local scheduler reaches the service through loopback without a proxy header.
  for(let i=10;i<15;i++)assert.equal((await get(eta(i))).status,200);
 });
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
