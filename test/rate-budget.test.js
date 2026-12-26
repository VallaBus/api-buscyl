import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp,rm,readFile,writeFile} from 'node:fs/promises';
import path from 'node:path';
import {tmpdir} from 'node:os';
import {createOriginBudget,resetAt} from '../feeds/origin-budget.mjs';
const base=Date.parse('2026-03-28T12:00Z');
const url=name=>'https://example.test/mobileappgatewayserviceapi/api/'+name;
const reply=(status=200,headers={})=>({status,ok:status===200,headers:new Headers(headers)});
const code=name=>e=>e.code===name;
const delay=()=>new Promise(r=>setTimeout(r,45));
const env={ORIGIN_LIMIT_MODE:'rate',ORIGIN_RT_REFILL_PER_MIN:'12',ORIGIN_RT_BURST:'4',ORIGIN_RT_REFILL_PER_HOUR:'480',ORIGIN_RT_HOUR_BURST:'8',
 ORIGIN_AUX_REFILL_PER_MIN:'1',ORIGIN_AUX_BURST:'1',ORIGIN_DAILY_MAX_REQUESTS:'1',ORIGIN_REALTIME_DAILY_MAX_REQUESTS:'1',ORIGIN_STATIC_DAILY_MAX_REQUESTS:'1',
 ORIGIN_AUXILIARY_DAILY_MAX_REQUESTS:'0',ORIGIN_MIN_INTERVAL_MS:'0',ORIGIN_MAX_CONCURRENT:'1'};
async function fixture(override={},initial=base){
 const directory=await mkdtemp(path.join(tmpdir(),'rate-budget-'));let t=initial,calls=0;
 let b=createOriginBudget({directory,env:{...env,...override},now:()=>t});
 return {get b(){return b;},directory,advance:ms=>{t+=ms;},set:ms=>{t=ms;},get now(){return t;},get calls(){return calls;},
  fetch:async()=>{calls++;return reply();},async restart(extra={}){b.close();await delay();b=createOriginBudget({directory,env:{...env,...override,...extra},now:()=>t});await b.start();},
  async close(){b.close();await delay();await rm(directory,{recursive:true,force:true});}};
}
test('rate mode starts empty, minute and hour bursts refill exactly, no legacy daily cutoff and static always disabled',async()=>{
 const f=await fixture();try{
  await f.b.start();assert.equal(f.b.status().mode,'rate');assert.equal(f.b.status().remaining.realtime,0);assert.deepEqual(f.b.status().limits,{total:null,static:0,realtime:null});
  await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch),code('origin_rate_limited'));
  f.advance(60000);assert.equal(f.b.status().remaining.realtime,4);
  for(let i=0;i<4;i++)await f.b.fetch(url('estimations'),{},f.fetch);
  assert.equal(f.calls,4);assert.equal(f.b.status().counts.total,4);assert.equal(f.b.status().rate.minute.tokens,0);assert.equal(f.b.status().rate.hour.tokens,4);
  await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch),e=>e.code==='origin_rate_limited'&&e.status===429&&e.retryAfter==='5');
  assert.equal(f.b.status().rate.nextAvailableAt,new Date(f.now+5000).toISOString());
  f.advance(4999);await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch),code('origin_rate_limited'));f.advance(1);
  await f.b.fetch(url('estimations'),{},f.fetch);assert.equal(f.calls,5);
  await assert.rejects(f.b.fetch(url('topology/stops'),{},f.fetch),code('origin_static_disabled'));assert.equal(f.calls,5);
 }finally{await f.close();}
});
test('hour bucket separately limits, restart retains debits and clock rollback fails closed',async()=>{
 const f=await fixture({ORIGIN_RT_REFILL_PER_MIN:'60',ORIGIN_RT_BURST:'10',ORIGIN_RT_REFILL_PER_HOUR:'6',ORIGIN_RT_HOUR_BURST:'2'});try{
  await f.b.start();f.advance(1200000);await f.b.fetch(url('estimations'),{},f.fetch);await f.b.fetch(url('estimations'),{},f.fetch);
  await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch),e=>e.code==='origin_rate_limited'&&e.retryAfter==='600');
  f.advance(1000);await f.restart();assert.equal(f.b.status().remaining.realtime,0);await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch),code('origin_rate_limited'));
  f.advance(-1000);assert.equal(f.b.status().available,false);await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch),code('origin_clock_reversed'));
  f.advance(600000);await f.b.fetch(url('estimations'),{},f.fetch);assert.equal(f.calls,3);
 }finally{await f.close();}
});
test('auxiliary lowest priority leaves two direct tokens and at most one/min; separate rate telemetry exceeds legacy day limit safely',async()=>{
 const f=await fixture();try{
  await f.b.start();f.advance(60000);
  await f.b.fetch(url('estimations'),{},f.fetch,'auxiliary');assert.equal(f.b.status().rate.minute.tokens,3);
  await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch,'auxiliary'),code('origin_auxiliary_rate_limited'));
  await f.b.fetch(url('estimations'),{},f.fetch);await f.b.fetch(url('estimations'),{},f.fetch);
  assert.equal(f.b.status().rate.minute.tokens,1);
  // Refill of auxiliary alone is insufficient without reserve in both globals.
  f.advance(60000);await f.b.fetch(url('estimations'),{},f.fetch);await f.b.fetch(url('estimations'),{},f.fetch);
  assert.equal(f.b.status().rate.minute.tokens,2);await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch,'auxiliary'),code('origin_auxiliary_rate_limited'));
  for(let i=0;i<50;i++){f.advance(60000);await f.b.fetch(url('estimations'),{},f.fetch,'auxiliary');}
  assert.equal(f.b.status().auxiliary.count,51);assert.equal(f.b.status().counts.total,55);
  const ledger=JSON.parse(await readFile(path.join(f.directory,'.origin-ledger.json'),'utf8'));assert.equal(ledger.auxiliary,undefined);assert.equal(ledger.rate.auxTelemetry.count,51);
  await f.restart();assert.equal(f.b.status().auxiliary.count,51);assert.equal(f.b.status().counts.total,55);
  // Existing daily rollback reader remains schema-compatible and fail-closed at its prior daily cap.
  await f.restart({ORIGIN_LIMIT_MODE:'daily'});await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch),code('origin_budget_exhausted'));assert.equal(f.b.status().counts.total,55);
 }finally{await f.close();}
});
test('normal work has priority over auxiliary and auxiliary will not queue behind an active direct request',async()=>{
 const f=await fixture();try{
  await f.b.start();f.advance(60000);let release,started;const wait=new Promise(r=>started=r);
  const direct=f.b.fetch(url('estimations'),{},async()=>{started();await new Promise(r=>release=r);return reply();});await wait;
  assert.equal(f.b.status().rate.auxiliary.normalBusy,true);assert.equal(f.b.status().auxiliary.remaining,0);
  const normal=f.b.fetch(url('estimations'),{},f.fetch);
  await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch,'auxiliary'),code('origin_auxiliary_priority'));assert.equal(f.calls,0);
  release();await Promise.all([direct,normal]);assert.equal(f.calls,1);assert.equal(f.b.status().counts.total,2);
  // Only 2 global tokens left, so reserve prevents auxiliary even when no normal is busy.
  await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch,'auxiliary'),code('origin_auxiliary_rate_limited'));
 }finally{await f.close();}
});
test('positive Retry-After and transport failure are durably counted; cooldown wins over refill',async()=>{
 const f=await fixture();try{
  await f.b.start();f.advance(60000);await f.b.fetch(url('estimations'),{},async()=>reply(429,{'retry-after':'90'}));
  const cooldown=f.b.status().cooldownUntil;assert.equal(cooldown,f.now+90000);assert.equal(f.b.status().rate.nextAvailableAt,new Date(cooldown).toISOString());
  f.advance(60000);await f.restart();await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch),code('origin_cooldown'));assert.equal(f.calls,0);
  f.advance(30000);await assert.rejects(f.b.fetch(url('estimations'),{},async()=>{throw Error('offline');}));assert.equal(f.b.status().counts.total,2);
  await f.restart();assert.equal(f.b.status().counts.total,2);assert.equal(f.b.status().rate.minute.tokens,3);
 }finally{await f.close();}
});
test('Madrid midnight and DST only reset daily telemetry, not token capacity; disabled profile fails closed',async()=>{
 const f=await fixture({},Date.parse('2026-03-28T22:59:50Z'));try{
  await f.b.start();f.advance(5000);await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch),code('origin_rate_limited'));
  f.advance(2500);await f.b.fetch(url('estimations'),{},f.fetch);const old=f.b.status();assert.equal(old.counts.total,1);
  f.advance(2500);const next=f.b.status();assert.equal(next.counts.total,0);assert.ok(next.rate.minute.tokens<4);assert.equal(next.telemetryResetAt,'2026-03-29T22:00:00.000Z');
  await f.restart();assert.ok(f.b.status().rate.minute.tokens<4);
 }finally{await f.close();}
 const zero=await fixture({ORIGIN_RT_REFILL_PER_MIN:'0',ORIGIN_RT_BURST:'0',ORIGIN_RT_REFILL_PER_HOUR:'0',ORIGIN_RT_HOUR_BURST:'0',ORIGIN_AUX_REFILL_PER_MIN:'0',ORIGIN_AUX_BURST:'0'});try{
  await zero.b.start();zero.advance(86400000);await assert.rejects(zero.b.fetch(url('estimations'),{},zero.fetch),code('origin_rate_limited'));assert.equal(zero.b.status().rate.nextAvailableAt,null);assert.equal(zero.calls,0);
 }finally{await zero.close();}
 assert.throws(()=>createOriginBudget({env:{ORIGIN_LIMIT_MODE:'rate'}}),/missing origin rate/);
 assert.throws(()=>createOriginBudget({env:{...env,ORIGIN_AUX_REFILL_PER_MIN:'2'}}),/Invalid/);
});

test('direct request arriving while auxiliary waits for minimum gap preempts before physical dispatch',async()=>{
 const directory=await mkdtemp(path.join(tmpdir(),'rate-priority-gap-'));let t=base,calls=[];let entered,wake;
 const waiting=new Promise(r=>entered=r);
 const b=createOriginBudget({directory,env:{...env,ORIGIN_MIN_INTERVAL_MS:'1000'},now:()=>t,sleep:ms=>new Promise(r=>{wake=()=>{t+=ms;r();};entered();})});
 try{
  await b.start();t+=60000;await b.fetch(url('estimations'),{},async()=>{calls.push('first');return reply();});
  const aux=b.fetch(url('estimations'),{},async()=>{calls.push('aux');return reply();},'auxiliary');aux.catch(()=>{});await waiting;
  const normal=b.fetch(url('estimations'),{},async()=>{calls.push('direct');return reply();});await Promise.resolve();await Promise.resolve();wake();
  await assert.rejects(aux,code('origin_auxiliary_priority'));await normal;
  assert.deepEqual(calls,['first','direct']);assert.equal(b.status().counts.total,2);assert.equal(b.status().auxiliary.count,0);
 }finally{b.close();await delay();await rm(directory,{recursive:true,force:true});}
});
test('profile change and legacy mode intervening reservations never refill a free burst',async()=>{
 const f=await fixture();try{
  await f.b.start();f.advance(60000);await f.b.fetch(url('estimations'),{},f.fetch);
  assert.equal(f.b.status().rate.minute.tokens,3);
  await f.restart({ORIGIN_RT_REFILL_PER_MIN:'6',ORIGIN_RT_BURST:'3'});assert.equal(f.b.status().rate.minute.tokens,0);assert.equal(f.b.status().counts.total,1);
  await f.restart({ORIGIN_LIMIT_MODE:'daily',ORIGIN_DAILY_MAX_REQUESTS:'500',ORIGIN_REALTIME_DAILY_MAX_REQUESTS:'500',ORIGIN_STATIC_DAILY_MAX_REQUESTS:'0'});f.advance(60000);await f.b.fetch(url('estimations'),{},f.fetch);
  await f.restart();assert.equal(f.b.status().rate.minute.tokens,0);assert.equal(f.b.status().counts.total,2);
 }finally{await f.close();}
});

test('direct HTTP transient rate denial exposes Retry-After and telemetry, not a daily cutoff marker',async()=>{
 const {createService}=await import('../src.js');const directory=await mkdtemp(path.join(tmpdir(),'rate-http-'));let t=base,calls=0;
 const b=createOriginBudget({directory,env,now:()=>t});const app=createService({originBudget:b,now:()=>t,fetchFn:async()=>{calls++;return{...reply(),json:async()=>[]};}});
 await b.start();await new Promise((resolve,reject)=>{app.once('error',reject);app.listen(0,'127.0.0.1',resolve);});
 const main='http://127.0.0.1:'+app.address().port;
 try{
  const target=main+'/estimations?routePointAppId=00000000-0000-4000-8000-000000000001';
  const denied=await fetch(target);assert.equal(denied.status,429);assert.equal(denied.headers.get('Retry-After'),'8');assert.equal(denied.headers.get('X-Origin-Budget'),null);
  assert.deepEqual(await denied.json(),{error:'origin_rate_limited',retryAt:new Date(t+7500).toISOString()});assert.equal(calls,0);
  t+=7500;const allowed=await fetch(target);assert.equal(allowed.status,200);assert.equal(calls,1);
  const status=await fetch(main+'/gtfs/status').then(r=>r.json());assert.equal(status.originBudget.mode,'rate');assert.equal(status.originBudget.resetAt,null);assert.equal(status.originBudget.counts.total,1);assert.equal(typeof status.originBudget.rate.nextAvailableAt,'string');
 }finally{app.closeAllConnections();await new Promise(r=>app.close(r));b.close();await delay();await rm(directory,{recursive:true,force:true});}
});

test('experimental static lane uses same tokens, preserves two RT tokens, source window and durable physical counters',async()=>{
 const night=Date.parse('2026-03-28T02:00:00Z');const f=await fixture({ORIGIN_STATIC_RATE_ENABLED:'true',ORIGIN_STATIC_RATE_START_HOUR:'0',ORIGIN_STATIC_RATE_END_HOUR:'6'},night);
 try{await f.b.start();f.advance(60000);await f.b.fetch(url('timetable/trips'),{},f.fetch);await f.b.fetch(url('topology/stops'),{},f.fetch);
  assert.deepEqual(f.b.status().counts,{static:2,realtime:0,total:2});assert.equal(f.b.status().rate.minute.tokens,2);assert.equal(f.b.status().auxiliary.count,0);
  await assert.rejects(f.b.fetch(url('timetable/theoreticalarrivaltimes'),{},f.fetch),code('origin_static_rate_limited'));
  await f.b.fetch(url('estimations'),{},f.fetch);await f.b.fetch(url('estimations'),{},f.fetch);assert.equal(f.b.status().counts.total,4);
  await f.restart();assert.equal(f.b.status().rate.minute.tokens,0);assert.equal(f.b.status().counts.static,2);
  f.set(Date.parse('2026-03-28T06:00:00Z'));await assert.rejects(f.b.fetch(url('timetable/trips'),{},f.fetch),code('origin_static_window_closed'));assert.equal(f.calls,4);
  await f.b.fetch(url('estimations'),{},f.fetch);assert.equal(f.calls,5);
 }finally{await f.close();}
});
test('static lane never queues while normal or aux transport active, and provider429 blocks both lanes',async()=>{
 const f=await fixture({ORIGIN_STATIC_RATE_ENABLED:'true'},Date.parse('2026-03-28T02:00:00Z'));
 try{await f.b.start();f.advance(60000);let start,release;const started=new Promise(r=>start=r);
  const aux=f.b.fetch(url('estimations'),{},async()=>{start();await new Promise(r=>release=r);return reply();},'auxiliary');await started;
  await assert.rejects(f.b.fetch(url('timetable/trips'),{},f.fetch),code('origin_static_priority'));release();await aux;
  await f.b.fetch(url('timetable/trips'),{},async()=>reply(429,{'retry-after':'90'}));assert.equal(f.b.status().counts.static,1);
  await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch),code('origin_cooldown'));await assert.rejects(f.b.fetch(url('timetable/trips'),{},f.fetch),code('origin_cooldown'));assert.equal(f.calls,0);
  f.advance(90000);await f.b.fetch(url('timetable/trips'),{},async()=>reply(403));await f.restart();await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch),code('origin_access_blocked'));
 }finally{await f.close();}
});
test('static waiting for global spacing yields immediately (no queue or physical debit)',async()=>{
 const f=await fixture({ORIGIN_STATIC_RATE_ENABLED:'true',ORIGIN_MIN_INTERVAL_MS:'1000'},Date.parse('2026-03-28T02:00:00Z'));
 try{await f.b.start();f.advance(60000);await f.b.fetch(url('estimations'),{},f.fetch);
  await assert.rejects(f.b.fetch(url('timetable/trips'),{},f.fetch),code('origin_static_priority'));assert.equal(f.calls,1);assert.equal(f.b.status().counts.static,0);
  f.advance(1000);await f.b.fetch(url('timetable/trips'),{},f.fetch);assert.equal(f.calls,2);
 }finally{await f.close();}
});

test('HTTP local static wait is distinguishable from physical supplier 429 and never renews receipt',async()=>{
 const {createService}=await import('../src.js');const directory=await mkdtemp(path.join(tmpdir(),'static-rate-http-'));let t=Date.parse('2026-03-28T02:00:00Z'),calls=0;
 const b=createOriginBudget({directory,env:{...env,ORIGIN_STATIC_RATE_ENABLED:'true'},now:()=>t});const app=createService({originBudget:b,now:()=>t,ttl:{static:0,schedule:0,realtime:0},fetchFn:async()=>{calls++;return{...reply(429,{'retry-after':'90'}),json:async()=>({})};}});
 await b.start();await new Promise((resolve,reject)=>{app.once('error',reject);app.listen(0,'127.0.0.1',resolve);});const main='http://127.0.0.1:'+app.address().port;
 try{const denied=await fetch(main+'/lines');assert.equal(denied.status,429);assert.equal(denied.headers.get('X-Origin-Admission'),'static_wait');assert.equal((await denied.json()).error,'origin_static_rate_limited');assert.equal(calls,0);assert.equal(b.status().cooldownUntil,null);
  t+=60000;const physical=await fetch(main+'/lines');assert.equal(physical.status,429);assert.equal(physical.headers.get('X-Origin-Admission'),null);assert.equal(calls,1);assert.equal(b.status().cooldownUntil,t+90000);
 }finally{app.closeAllConnections();await new Promise(r=>app.close(r));b.close();await delay();await rm(directory,{recursive:true,force:true});}
});

const ADAPT_ID='a'.repeat(64);
const adaptiveEnv={ORIGIN_STATIC_RATE_ENABLED:'true',ORIGIN_STATIC_RATE_START_HOUR:'0',ORIGIN_STATIC_RATE_END_HOUR:'10',LINE_STATIC_EDF_ADAPTIVE_ENABLED:'true',LINE_STATIC_EDF_ADAPTIVE_POLICY_IDENTITY:ADAPT_ID};
const canonicalAdaptive=x=>Array.isArray(x)?x.map(canonicalAdaptive):x&&typeof x==='object'?Object.fromEntries(Object.keys(x).sort().map(k=>[k,canonicalAdaptive(x[k])])):x;
async function adaptiveWrite(dir,name,payload){const {createHash}=await import('node:crypto');await writeFile(path.join(dir,name),JSON.stringify({version:1,payload,sha256:createHash('sha256').update(JSON.stringify(canonicalAdaptive(payload))).digest('hex')}));}
async function adaptiveState(f,completed=false){await adaptiveWrite(f.directory,'.static-adaptive-initialized.json',{identity:ADAPT_ID,initializedAt:f.now});await adaptiveWrite(f.directory,'.static-adaptive-state.json',{identity:ADAPT_ID,completed,...(completed?{completedAt:f.now,witness:{generationId:'a'.repeat(20),sha256:'b'.repeat(64),dateFrom:'2026-03-28',dateTo:'2026-04-27'}}:{})});}
async function adaptivePermit(f,phase,endHour,override={}){await adaptiveWrite(f.directory,'.static-adaptive-permit.json',{identity:ADAPT_ID,day:'2026-03-28',phase,endHour,issuedAt:f.now,expiresAt:f.now+90000,...override});}
test('adaptive static permit independently bound to configuration, state, Madrid day and short lease; RT remains independent',async()=>{
 const f=await fixture(adaptiveEnv,Date.parse('2026-03-28T04:00:00Z'));try{await f.b.start();f.advance(60000);
  assert.equal(f.b.status().staticRate.configuredWindowOpen,true);assert.equal(f.b.status().staticRate.windowOpen,false);
  await assert.rejects(f.b.fetch(url('timetable/trips'),{},f.fetch),code('origin_static_window_closed'));assert.equal(f.calls,0);await f.b.fetch(url('estimations'),{},f.fetch);assert.equal(f.calls,1);
  await adaptiveState(f);await adaptivePermit(f,'bootstrap',10,{identity:'x'.repeat(64)});await assert.rejects(f.b.fetch(url('timetable/trips'),{},f.fetch),code('origin_static_window_closed'));
  await adaptivePermit(f,'bootstrap',10,{day:'2026-03-27'});await assert.rejects(f.b.fetch(url('timetable/trips'),{},f.fetch),code('origin_static_window_closed'));
  await adaptivePermit(f,'bootstrap',10,{expiresAt:f.now+90001});await assert.rejects(f.b.fetch(url('timetable/trips'),{},f.fetch),code('origin_static_window_closed'));
  await writeFile(path.join(f.directory,'.static-adaptive-permit.json'),'{bad');await assert.rejects(f.b.fetch(url('timetable/trips'),{},f.fetch),code('origin_static_window_closed'));
  await adaptivePermit(f,'bootstrap',10);await adaptiveWrite(f.directory,'.static-adaptive-initialized.json',{identity:'f'.repeat(64),initializedAt:f.now});await assert.rejects(f.b.fetch(url('timetable/trips'),{},f.fetch),code('origin_static_window_closed'));await adaptiveState(f);assert.equal(f.b.status().staticRate.phase,'bootstrap');await f.b.fetch(url('timetable/trips'),{},f.fetch);assert.equal(f.calls,2);assert.equal(f.b.status().counts.static,1);
  f.advance(90000);await assert.rejects(f.b.fetch(url('timetable/trips'),{},f.fetch),code('origin_static_window_closed'));assert.equal(f.calls,2);await f.b.fetch(url('estimations'),{},f.fetch);assert.equal(f.calls,3);
  await f.restart();assert.equal(f.b.status().counts.static,1);await assert.rejects(f.b.fetch(url('timetable/trips'),{},f.fetch),code('origin_static_window_closed'));
 }finally{await f.close();}
 assert.throws(()=>createOriginBudget({env:{...env,...adaptiveEnv,LINE_STATIC_EDF_ADAPTIVE_POLICY_IDENTITY:''}}),/adaptive/);
});
test('adaptive normal6 extension8 and explicitly dated recovery10; no automatic recovery after bootstrap',async()=>{
 // Madrid 28 March UTC+1: 04:00Z=05 local, 05:00Z=06,07:00Z=08,09:00Z=10.
 const f=await fixture(adaptiveEnv,Date.parse('2026-03-28T04:00:00Z'));try{await f.b.start();f.advance(60000);await adaptiveState(f,true);
  await adaptivePermit(f,'bootstrap',10);await assert.rejects(f.b.fetch(url('topology/stops'),{},f.fetch),code('origin_static_window_closed'));
  await adaptivePermit(f,'normal',6);await f.b.fetch(url('topology/stops'),{},f.fetch);assert.equal(f.calls,1);
  f.set(Date.parse('2026-03-28T05:00:00Z'));await adaptivePermit(f,'normal',6);await assert.rejects(f.b.fetch(url('topology/stops'),{},f.fetch),code('origin_static_window_closed'));
  await adaptivePermit(f,'extension',8);await f.b.fetch(url('topology/stops'),{},f.fetch);assert.equal(f.calls,2);
  f.set(Date.parse('2026-03-28T07:00:00Z'));await adaptivePermit(f,'extension',8);await assert.rejects(f.b.fetch(url('topology/stops'),{},f.fetch),code('origin_static_window_closed'));
  await adaptivePermit(f,'recovery',10);await assert.rejects(f.b.fetch(url('topology/stops'),{},f.fetch),code('origin_static_window_closed'));assert.equal(f.calls,2);
  await f.restart({LINE_STATIC_EDF_RECOVERY_DATE:'2026-03-28'});await adaptivePermit(f,'recovery',10);await f.b.fetch(url('topology/stops'),{},f.fetch);assert.equal(f.calls,3);
  f.set(Date.parse('2026-03-28T09:00:00Z'));await adaptivePermit(f,'recovery',10);await assert.rejects(f.b.fetch(url('topology/stops'),{},f.fetch),code('origin_static_window_closed'));assert.equal(f.calls,3);
 }finally{await f.close();}
});
test('adaptive no static origin before explicitly authorized Madrid date; provider 403/429 global still dominates valid lease',async()=>{
 const denied=await fixture({...adaptiveEnv,LINE_STATIC_EDF_ADAPTIVE_NOT_BEFORE:'2026-03-29'},Date.parse('2026-03-28T04:00:00Z'));try{await denied.b.start();denied.advance(60000);await adaptiveState(denied);await adaptivePermit(denied,'bootstrap',10);await assert.rejects(denied.b.fetch(url('timetable/trips'),{},denied.fetch),code('origin_static_window_closed'));assert.equal(denied.calls,0);await denied.b.fetch(url('estimations'),{},denied.fetch);assert.equal(denied.calls,1);}finally{await denied.close();}
 const f=await fixture(adaptiveEnv,Date.parse('2026-03-28T04:00:00Z'));try{await f.b.start();f.advance(60000);await adaptiveState(f);await adaptivePermit(f,'bootstrap',10);await f.b.fetch(url('timetable/trips'),{},async()=>reply(429,{'retry-after':'90'}));assert.equal(f.b.status().counts.static,1);await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch),code('origin_cooldown'));f.advance(90000);await adaptivePermit(f,'bootstrap',10);await f.b.fetch(url('timetable/trips'),{},async()=>reply(403));await f.restart();await assert.rejects(f.b.fetch(url('estimations'),{},f.fetch),code('origin_access_blocked'));}finally{await f.close();}
});
