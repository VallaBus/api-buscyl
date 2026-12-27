import {test} from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import {mkdtemp,rm} from 'node:fs/promises';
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
 await budget.start(); // its counters are empty until then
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

test('invalid parameters on known compatible routes never reach the origin',async()=>{
 let calls=0;
 await withService({fetchFn:async()=>{calls++;return reply([]);}},async(base,port,budget)=>{
  const refused=['estimations','estimations?routePointAppId=x','cartography/routeCoordinates?routeAppId=1',
   `timetable/trips?organizationAppId=1&routeAppId=${stop(1)}&date=2026-02-30`,
   `timetable/trips?organizationAppId=a%20b&routeAppId=${stop(1)}&date=2026-02-20`,
   `timetable/theoreticalarrivaltimes?organizationAppId=1&date=2026-02-20`];
  for(const route of refused){const answer=await fetch(base+compatible+route);assert.equal(answer.status,400,route);assert.match((await answer.json()).error,/^Invalid /);}
  assert.equal(calls,0);assert.equal(budget.status().counts.total,0);
  assert.equal((await fetch(`${base}${compatible}timetable/trips?date=2026-02-20&routeAppId=${stop(1)}&organizationAppId=1`)).status,200);
  assert.equal((await fetch(`${base}${compatible}timetable/trips?organizationAppId=1&routeAppId=${stop(1)}&date=2026-02-20`)).status,200);
  assert.equal(calls,1);
 });
});

test('the compatible API forwards a date with a time as written and refuses impossible ones',async()=>{
 const seen=[];
 await withService({fetchFn:async url=>{seen.push(new URL(url).searchParams.get('date'));return reply([]);}},async base=>{
  const status=async(prefix,date)=>(await fetch(`${base}${prefix}?organizationAppId=1&routeAppId=${stop(1)}&date=${encodeURIComponent(date)}`)).status;
  const trips=compatible+'timetable/trips',valid=['2026-02-20','2026-02-20T00:00:00','2026-02-20T00:00:00Z','2026-02-20T00:00:00.000Z','2026-02-20T00:00:00+01:00'];
  for(const date of valid)assert.equal(await status(trips,date),200,date);
  assert.deepEqual(seen,valid);
  for(const date of ['2026-02-30T00:00:00Z','2026-02-20T25:00:00Z','2026-02-20T00:00:00Z&x=1','2026-02-20 00:00','20/02/2026'])assert.equal(await status(trips,date),400,date);
  assert.equal(await status('/v1/trips','2026-02-20T00:00:00Z'),400);
  assert.equal(seen.length,valid.length);
 });
});

test('a GET body is not sent and does not split the cache',async()=>{
 const seen=[];
 await withService({fetchFn:async(url,options)=>{seen.push(options);return reply([]);}},async(base,port,budget)=>{
  for(const body of ['','a','bb'])await new Promise((resolve,reject)=>{
   const request=http.request({port,host:'127.0.0.1',path:compatible+'topology/lines',method:'GET',headers:{'content-length':body.length}},response=>{
    response.resume();response.on('end',()=>{try{assert.equal(response.statusCode,200);resolve();}catch(error){reject(error);}});});
   request.on('error',reject);request.end(body);
  });
  assert.equal(seen.length,1);assert.equal(seen[0].body,undefined);assert.equal(budget.status().counts.total,1);
 });
});

test('a compatible POST is forwarded verbatim and its format does not split the cache',async()=>{
 const seen=[];
 await withService({fetchFn:async(url,options)=>{seen.push(options.body);return reply({});}},async base=>{
  const query=body=>fetch(base+compatible+'vehiclestatus/vehiclepositions',{method:'POST',body}),first=`[ "${stop(1)}" ]`;
  assert.equal((await query(first)).status,200);assert.equal((await query(JSON.stringify([stop(1)]))).status,200);
  assert.deepEqual(seen,[first]);
  assert.equal((await query(JSON.stringify([stop(2)]))).status,200);assert.equal(seen.length,2);
 });
});
