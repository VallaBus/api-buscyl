import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp, rm, readFile, writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {createOriginBudget, dayKey, resetAt} from '../feeds/origin-budget.mjs';

const env={ORIGIN_DAILY_MAX_REQUESTS:'5',ORIGIN_STATIC_DAILY_MAX_REQUESTS:'5',
 ORIGIN_REALTIME_DAILY_MAX_REQUESTS:'2',ORIGIN_MIN_INTERVAL_MS:'0',ORIGIN_MAX_CONCURRENT:'2',
 ORIGIN_FAILURE_THRESHOLD:'2',ORIGIN_FAILURE_BACKOFF_MS:'1000'};
const url=name=>'https://example.org/mobileappgatewayserviceapi/api/'+name;
const reply=(status=200,headers={})=>({status,ok:status===200,headers:new Headers(headers)});
const code=c=>e=>e.code===c;
const delay=()=>new Promise(r=>setTimeout(r,40));

test('durable reservation, shared authority, class reserve and combined limit',async()=>{
 const directory=await mkdtemp(path.join(tmpdir(),'budget-'));
 let clock=Date.parse('2026-03-28T12:00:00Z'), calls=0;
 const opts={env,directory,now:()=>clock};
 const a=createOriginBudget(opts), b=createOriginBudget(opts);
 const fetch=async()=>{calls++;return reply();};
 try {
  await a.start();
  await assert.rejects(b.start(),code('origin_authority_locked'));
  const results=await Promise.allSettled(Array.from({length:6},()=>a.fetch(url('timetable/trips'),{},fetch)));
  assert.equal(results.filter(r=>r.status==='fulfilled').length,3);
  assert.equal(calls,3);
  await Promise.all([a.fetch(url('estimations'),{},fetch),a.fetch(url('vehiclestatus/vehiclepositions'),{},fetch)]);
  await assert.rejects(a.fetch(url('estimations'),{},fetch),code('origin_budget_exhausted'));
  assert.equal(calls,5);
  a.close();await delay();
  const restarted=createOriginBudget(opts);
  try {
   await assert.rejects(restarted.fetch(url('timetable/trips'),{},fetch),code('origin_budget_exhausted'));
   clock=Date.parse(resetAt(clock));
   await restarted.fetch(url('timetable/trips'),{},fetch);
   assert.equal(restarted.status().counts.total,1);
   const disk=JSON.parse(await readFile(path.join(directory,'.origin-ledger.json'),'utf8'));
   assert.equal(disk.counts.total,1);
  } finally {restarted.close();await delay();}
 } finally {a.close();b.close();await rm(directory,{recursive:true,force:true});}
});

test('blocked, cooldown and failed attempts survive restart',async()=>{
 const directory=await mkdtemp(path.join(tmpdir(),'budget-'));
 let clock=Date.parse('2026-10-24T12:00:00Z'), calls=0;
 let b=createOriginBudget({env,directory,now:()=>clock});
 const fetch=async status=>{calls++;return reply(status,{'retry-after':'Sat, 24 Oct 2026 12:01:00 GMT'});};
 try {
  await b.fetch(url('estimations'),{},()=>fetch(429));
  await assert.rejects(b.fetch(url('timetable/trips'),{},()=>fetch(200)),e=>e.status===429);
  b.close();await delay();b=createOriginBudget({env,directory,now:()=>clock});
  await assert.rejects(b.fetch(url('timetable/trips'),{},()=>fetch(200)),e=>e.status===429);
  clock+=61000;
  await b.fetch(url('timetable/trips'),{},()=>fetch(403));
  await assert.rejects(b.fetch(url('estimations'),{},()=>fetch(200)),code('origin_access_blocked'));
  assert.equal(calls,2);assert.equal(b.status().counts.total,2);
 } finally {b.close();await delay();await rm(directory,{recursive:true,force:true});}
});

test('transport errors count, breaker persists, corrupted ledger and missing config fail closed',async()=>{
 const directory=await mkdtemp(path.join(tmpdir(),'budget-'));
 let calls=0;
 const b=createOriginBudget({env,directory});
 const fetch=async()=>{calls++;throw Error('offline');};
 try {
  await assert.rejects(b.fetch(url('estimations'),{},fetch));
  await assert.rejects(b.fetch(url('estimations'),{},fetch));
  await assert.rejects(b.fetch(url('timetable/trips'),{},fetch),code('origin_circuit_open'));
  assert.equal(calls,2);assert.equal(b.status().counts.total,2);
  b.close();await delay();
  await writeFile(path.join(directory,'.origin-ledger.json'),'{bad');
  const corrupt=createOriginBudget({env,directory});
  try {await assert.rejects(corrupt.fetch(url('estimations'),{},fetch),code('origin_ledger_invalid'));}
  finally {corrupt.close();await delay();}
  const missing=createOriginBudget({env:{},directory});
  try {await assert.rejects(missing.fetch(url('estimations'),{},fetch),code('origin_ledger_invalid'));}
  finally {missing.close();}
  assert.equal(calls,2);
 } finally {b.close();await rm(directory,{recursive:true,force:true});}
});

test('Madrid day boundaries include both DST transitions',()=>{
 assert.equal(resetAt(Date.parse('2026-03-29T00:00:00Z')),'2026-03-29T22:00:00.000Z');
 assert.equal(resetAt(Date.parse('2026-10-25T00:00:00Z')),'2026-10-25T23:00:00.000Z');
 assert.equal(dayKey(Date.parse('2026-12-24T23:00:00Z')),'2026-12-25');
});

test('HTTP cache coalesces before the durable origin reservation and exposes local exhaustion',async()=>{
 const {createService}=await import('../src.js');
 const directory=await mkdtemp(path.join(tmpdir(),'budget-http-'));
 const budget=createOriginBudget({directory,env:{...env,ORIGIN_DAILY_MAX_REQUESTS:'2',
  ORIGIN_STATIC_DAILY_MAX_REQUESTS:'2',ORIGIN_REALTIME_DAILY_MAX_REQUESTS:'1'}});
 let calls=0;
 const app=createService({originBudget:budget,fetchFn:async()=>{calls++;return {...reply(),json:async()=>[]};}});
 await new Promise((r,j)=>{app.once('error',j);app.listen(0,'127.0.0.1',r);});
 const base='http://127.0.0.1:'+app.address().port;
 try {
  await Promise.all(Array.from({length:5},()=>fetch(base+'/lines').then(r=>r.json())));
  assert.equal(calls,1);
  const cached=await fetch(base+'/lines').then(r=>r.json());
  assert.equal(cached.meta.cache,'fresh');
  const denied=await fetch(base+'/routes');
  assert.equal(denied.status,503);assert.equal(denied.headers.get('X-Origin-Budget'),'exhausted');
  assert.ok(denied.headers.get('X-Origin-Reset'));assert.equal(calls,1);
  const status=await fetch(base+'/gtfs/status').then(r=>r.json());
  assert.equal(status.originBudget.counts.total,1);
 } finally {
  app.closeAllConnections();await new Promise(r=>app.close(r));await delay();
  await rm(directory,{recursive:true,force:true});
 }
});

test('missing previously initialized ledger fails closed',async()=>{
 const directory=await mkdtemp(path.join(tmpdir(),'budget-missing-'));
 const first=createOriginBudget({env,directory});
 let next;
 try {
  await first.start();first.close();await delay();
  await rm(path.join(directory,'.origin-ledger.json'));
  next=createOriginBudget({env,directory});
  await assert.rejects(next.start(),code('origin_ledger_invalid'));
 } finally {first.close();next?.close();await delay();await rm(directory,{recursive:true,force:true});}
});

test('minimum interval is shared and blocked requests do not wait',async()=>{
 const directory=await mkdtemp(path.join(tmpdir(),'budget-interval-'));
 let clock=Date.parse('2026-12-24T12:00:00Z'), starts=[], sleeps=[];
 const budget=createOriginBudget({directory,env:{...env,ORIGIN_MIN_INTERVAL_MS:'100'},
  now:()=>clock,sleep:async ms=>{sleeps.push(ms);clock+=ms;}});
 const fetch=async()=>{starts.push(clock);return reply(403);};
 try {
  await budget.fetch(url('estimations'),{},fetch);
  await assert.rejects(budget.fetch(url('timetable/trips'),{},fetch),code('origin_access_blocked'));
  assert.equal(starts.length,1);assert.equal(sleeps.length,1);assert.equal(sleeps[0],100);
 } finally {budget.close();await delay();await rm(directory,{recursive:true,force:true});}
});

test('zero caps and realtime reserve deny without transport',async()=>{
 for(const limits of [
  {ORIGIN_DAILY_MAX_REQUESTS:'0',ORIGIN_REALTIME_DAILY_MAX_REQUESTS:'0'},
  {ORIGIN_STATIC_DAILY_MAX_REQUESTS:'0'},
  {ORIGIN_DAILY_MAX_REQUESTS:'2',ORIGIN_REALTIME_DAILY_MAX_REQUESTS:'2'}]) {
  const directory=await mkdtemp(path.join(tmpdir(),'budget-zero-'));
  const budget=createOriginBudget({directory,env:{...env,...limits}});
  let calls=0;
  try {
   await assert.rejects(budget.fetch(url('timetable/trips'),{},async()=>{calls++;return reply();}),code('origin_budget_exhausted'));
   assert.equal(calls,0);assert.equal(budget.status().remaining.static,0);
  } finally {budget.close();await delay();await rm(directory,{recursive:true,force:true});}
 }
 const directory=await mkdtemp(path.join(tmpdir(),'budget-zero-rt-'));
 const budget=createOriginBudget({directory,env:{...env,ORIGIN_REALTIME_DAILY_MAX_REQUESTS:'0'}});
 try {await assert.rejects(budget.fetch(url('estimations'),{},async()=>{throw Error('must not fetch');}),code('origin_budget_exhausted'));}
 finally {budget.close();await delay();await rm(directory,{recursive:true,force:true});}
});

test('reservation crossing Madrid DST midnight rolls over and exhausted restart stays exhausted',async()=>{
 for(const instant of ['2026-03-29T21:59:59Z','2026-10-25T22:59:59Z']) {
  const directory=await mkdtemp(path.join(tmpdir(),'budget-midnight-'));
  let clock=Date.parse(instant), calls=0;
  const options={directory,env:{...env,ORIGIN_DAILY_MAX_REQUESTS:'1',
   ORIGIN_STATIC_DAILY_MAX_REQUESTS:'1',ORIGIN_REALTIME_DAILY_MAX_REQUESTS:'0'},now:()=>clock};
  let budget=createOriginBudget(options);
  const fetch=async()=>{calls++;clock+=2000;return reply();};
  try {
   await budget.fetch(url('timetable/trips'),{},fetch);
   await budget.fetch(url('timetable/trips'),{},fetch);
   assert.equal(budget.status().counts.total,1);
   budget.close();await delay();budget=createOriginBudget(options);
   await assert.rejects(budget.fetch(url('timetable/trips'),{},fetch),code('origin_budget_exhausted'));
   assert.equal(calls,2);
  } finally {budget.close();await delay();await rm(directory,{recursive:true,force:true});}
 }
});

test('forced scheduler cannot bypass an exhausted persistent origin ledger',async()=>{
 const {createService}=await import('../src.js');
 const {spawn}=await import('node:child_process');
 const directory=await mkdtemp(path.join(tmpdir(),'budget-force-'));
 const options={directory,env:{...env,ORIGIN_DAILY_MAX_REQUESTS:'1',
  ORIGIN_STATIC_DAILY_MAX_REQUESTS:'1',ORIGIN_REALTIME_DAILY_MAX_REQUESTS:'0'}};
 let calls=0,app;
 const start=async()=>{
  app=createService({originBudget:createOriginBudget(options),
   fetchFn:async()=>{calls++;return {...reply(),json:async()=>[]};}});
  await new Promise((r,j)=>{app.once('error',j);app.listen(0,'127.0.0.1',r);});
 };
 const stop=async()=>{app.closeAllConnections();await new Promise(r=>app.close(r));await delay();};
 const force=()=>new Promise((resolve,reject)=>{
  const child=spawn('python3',['feeds/line-scheduler.py','--once','--force'],{env:{PATH:process.env.PATH,
   LINE_DATA_DIR:directory,LINE_SOURCE_URL:'http://127.0.0.1:'+app.address().port,
   LINE_REQUEST_INTERVAL_MS:'0',LINE_UPDATE_DAYS:'1',
   LINE_LIST_JSON:JSON.stringify([{lineId:'00000000-0000-4000-8000-000000000001'}])}});
  child.stdout.resume();child.stderr.resume();child.on('error',reject);child.on('close',resolve);
 });
 try {
  await start();
  await fetch('http://127.0.0.1:'+app.address().port+'/lines');
  assert.equal(calls,1);
  assert.notEqual(await force(),0);
  assert.equal(calls,1);
  await stop();app=null;
  await start();
  assert.notEqual(await force(),0);
  assert.equal(calls,1);
  const marker=JSON.parse(await readFile(path.join(directory,'.origin-budget-exhausted.json'),'utf8'));
  assert.ok(marker.resetAt);
 } finally {if(app)await stop();await rm(directory,{recursive:true,force:true});}
});

test('default budget is finite and blank uses defaults; explicit zero and invalid retained',async()=>{
 const directory=await mkdtemp(path.join(tmpdir(),'budget-defaults-'));
 const budget=createOriginBudget({env:{ORIGIN_DAILY_MAX_REQUESTS:''},directory, now:()=>0});
 try{assert.deepEqual(budget.status().limits,{total:5000,static:3000,realtime:2000});assert.equal(budget.status().configured,true);}
 finally{budget.close();await rm(directory,{recursive:true,force:true});}
 assert.throws(()=>createOriginBudget({env:{ORIGIN_MIN_INTERVAL_MS:'bad'},directory}),/Invalid/);
});


test('optional auxiliary cap is durable and counted only inside ordinary realtime and total physical calls',async()=>{
 const directory=await mkdtemp(path.join(tmpdir(),'budget-auxiliary-'));let clock=Date.parse('2026-03-28T12:00Z'),calls=0;
 const opts={directory,now:()=>clock,env:{...env,ORIGIN_DAILY_MAX_REQUESTS:'500',ORIGIN_STATIC_DAILY_MAX_REQUESTS:'0',ORIGIN_REALTIME_DAILY_MAX_REQUESTS:'500',ORIGIN_AUXILIARY_DAILY_MAX_REQUESTS:'2'}};
 let b=createOriginBudget(opts);const fetch=async()=>{calls++;return reply();};
 try{
  await b.fetch(url('estimations'),{},fetch,'auxiliary');await b.fetch(url('estimations'),{},fetch,'auxiliary');
  await assert.rejects(b.fetch(url('estimations'),{},fetch,'auxiliary'),code('origin_auxiliary_budget_exhausted'));
  await assert.rejects(b.fetch(url('vehiclestatus/vehiclepositions'),{},fetch,'auxiliary'),code('origin_admission_class_invalid'));
  await b.fetch(url('estimations'),{},fetch);assert.equal(calls,3);assert.deepEqual(b.status().counts,{static:0,realtime:3,total:3});assert.deepEqual(b.status().auxiliary,{limit:2,count:2,remaining:0});
  b.close();await delay();b=createOriginBudget(opts);
  await assert.rejects(b.fetch(url('estimations'),{},fetch,'auxiliary'),code('origin_auxiliary_budget_exhausted'));assert.equal(calls,3);
  clock=Date.parse(resetAt(clock));await b.fetch(url('estimations'),{},fetch,'auxiliary');assert.equal(calls,4);assert.deepEqual(b.status().auxiliary,{limit:2,count:1,remaining:1});
 }finally{b.close();await delay();await rm(directory,{recursive:true,force:true});}
 assert.throws(()=>createOriginBudget({env:{ORIGIN_AUXILIARY_DAILY_MAX_REQUESTS:'51'},directory}),/Invalid/);
});
