import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp,rm,readFile,writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {createOriginBudget,unblockOrigin} from '../feeds/origin-budget.mjs';
const env={ORIGIN_ACCESS_RECOVERY_ENABLED:'true',ORIGIN_LIMIT_MODE:'rate',ORIGIN_RT_REFILL_PER_MIN:'12',ORIGIN_RT_BURST:'4',ORIGIN_RT_REFILL_PER_HOUR:'480',ORIGIN_RT_HOUR_BURST:'8',ORIGIN_AUX_REFILL_PER_MIN:'1',ORIGIN_AUX_BURST:'1',ORIGIN_MIN_INTERVAL_MS:'0',ORIGIN_MAX_CONCURRENT:'1',ORIGIN_STATIC_RATE_ENABLED:'true',ORIGIN_STATIC_RATE_START_HOUR:'0',ORIGIN_STATIC_RATE_END_HOUR:'6',LINE_AGGREGATE_RT_MODE:'demand',OUTBOUND_PROXY_URL:'socks5h://example.invalid:1080'};
const root='https://example.test/mobileappgatewayserviceapi/api/';
const staticUrl=root+'timetable/trips?date=2026-03-28';
const stop='01234567-1234-1234-1234-0123456789ab';
const other='01234567-1234-1234-1234-0123456789ac';
const eta=(s=stop)=>root+'estimations?routePointAppId='+s;
const valid=(s=stop)=>[{iIdParada:s,iIdLineaTrayecto:'synthetic',dtHora:'2026-03-28T03:00:00Z'}];
const reply=(status=200,rows=valid(),headers={})=>({status,ok:status>=200&&status<300,headers:new Headers(headers),json:async()=>rows});
const wait=()=>new Promise(r=>setTimeout(r,50));
const code=name=>e=>e.code===name;
async function fixture(override={}){
 const directory=await mkdtemp(path.join(tmpdir(),'access-recovery-'));
 let now=Date.parse('2026-03-28T00:00Z'),b=createOriginBudget({env:{...env,...override},directory,now:()=>now});
 let calls=[];const file=path.join(directory,'.origin-ledger.json');
 await b.start();now+=60000;
 return {get b(){return b;},directory,file,get calls(){return calls;},advance:n=>now+=n,clock:()=>now,fetch:(response=reply())=>async(u,o)=>{calls.push({u,o});return response;},async read(){return JSON.parse(await readFile(file,'utf8'));},async restart(extra={}){b.close();await wait();b=createOriginBudget({env:{...env,...override,...extra},directory,now:()=>now});await b.start();},async manual(){b.close();await wait();await unblockOrigin(directory);b=createOriginBudget({env:{...env,...override},directory,now:()=>now});await b.start();},async close(){b.close();await wait();await rm(directory,{force:true,recursive:true});}};
}
test('isolated static 401 waits one hour, normal ETA recovers RT only, no static retry',async()=>{
 const f=await fixture();try{
  await f.b.fetch(staticUrl,{},f.fetch(reply(401)));let s=f.b.status();assert.equal(s.blocked,true);assert.equal(s.access.state,'authorization_cooldown');assert.equal(s.access.probeEligible,false);assert.equal(f.calls.length,1);
  await assert.rejects(f.b.fetch(eta(),{},f.fetch()),code('origin_access_blocked'));f.advance(3599999);assert.equal(f.b.status().access.probeEligible,false);f.advance(1);
  const before=await readFile(f.file,'utf8');assert.equal(f.b.status().access.probeEligible,true);assert.equal(await readFile(f.file,'utf8'),before);assert.equal(f.calls.length,1);
  await assert.rejects(f.b.fetch(staticUrl,{},f.fetch()),code('origin_access_blocked'));
  await assert.rejects(f.b.fetch(root+'vehiclestatus/vehiclepositions',{method:'POST',body:'{}'},f.fetch()),code('origin_access_blocked'));
  await assert.rejects(f.b.fetch(eta(),{},f.fetch(),'auxiliary'),code('origin_access_blocked'));
  await assert.rejects(f.b.fetch(eta().replace('example.test','different.test'),{},f.fetch()),code('origin_access_blocked'));
  await assert.rejects(f.b.fetch(eta(),{headers:{authorization:'Bearer test'}},f.fetch()),code('origin_access_blocked'));
  await f.restart();assert.equal(f.b.status().access.probeEligible,true);
  let during;const ret=await f.b.fetch(eta(),{},async()=>{during=await f.read();return f.fetch()();});assert.equal((await ret.json()).length,1);assert.equal(during.blocked,true);assert.equal(during.accessRecovery.state,'probing');assert.equal(during.counts.total,2);assert.equal(during.lastAccessProbeAt,f.clock());
  s=f.b.status();assert.equal(s.blocked,true);assert.equal(s.access.realtimeAllowed,true);assert.equal(s.access.staticBlocked,true);assert.equal(s.access.state,'static_authorization_review_required');assert.equal(s.counts.realtime,1);assert.equal(s.counts.static,1);
  await assert.rejects(f.b.fetch(staticUrl,{},f.fetch()),code('origin_access_blocked'));
  await assert.rejects(f.b.fetch(eta(),{},f.fetch()),code('origin_circuit_open'));assert.equal(f.calls.length,2);
  f.advance(15000);await f.b.fetch(eta(other),{},f.fetch(reply(200,valid(other))));assert.equal(f.calls.length,3);
  await f.restart({ORIGIN_ACCESS_RECOVERY_ENABLED:'false'});assert.equal(f.b.status().access.staticBlocked,true);assert.equal(f.b.status().access.realtimeAllowed,false);await assert.rejects(f.b.fetch(staticUrl,{},f.fetch()),code('origin_access_blocked'));
  await f.manual();assert.equal(f.b.status().access.staticBlocked,false);assert.ok((await f.read()).lastAccessProbeAt);assert.equal(f.calls.length,3);
 }finally{await f.close();}
});
test('ordinary ETA 401 requires same read operation; repeat 401 hard latch under rolling cap',async()=>{
 const f=await fixture();try{await f.b.fetch(eta(),{},f.fetch(reply(401)));f.advance(3600000);
 await assert.rejects(f.b.fetch(eta(other),{},f.fetch(reply(200,valid(other)))),code('origin_access_blocked'));assert.equal(f.calls.length,1);const res=await f.b.fetch(eta(),{},f.fetch());assert.deepEqual(await res.json(),valid());assert.equal(f.b.status().access.staticBlocked,false);f.advance(15000);
 await f.b.fetch(eta(),{},f.fetch(reply(401)));assert.equal(f.b.status().access.state,'authorization_review_required');f.advance(26*3600000);await f.restart();assert.equal(f.b.status().access.probeEligible,false);await assert.rejects(f.b.fetch(eta(),{},f.fetch()),code('origin_access_blocked'));assert.equal(f.calls.length,3);
 }finally{await f.close();}
});
for(const [title,first,opts] of [['403',reply(403),{}],['challenged 401',reply(401,[],{'www-authenticate':'Bearer'}),{}],['disabled legacy',reply(401),{ORIGIN_ACCESS_RECOVERY_ENABLED:'false'}]])test(`${title} remains hard blocked across restart and midnight`,async()=>{
 const f=await fixture(opts);try{await f.b.fetch(eta(),{},f.fetch(first));f.advance(26*3600000);await f.restart({ORIGIN_ACCESS_RECOVERY_ENABLED:'true'});assert.equal(f.b.status().access.state,'authorization_review_required');await assert.rejects(f.b.fetch(eta(),{},f.fetch()),code('origin_access_blocked'));assert.equal(f.calls.length,1);}finally{await f.close();}
});
for(const [title,result] of [['repeat 401',reply(401)],['403',reply(403)],['429',reply(429,[],{'retry-after':'120'})],['500',reply(500)],['redirect',reply(302)],['invalid schema',reply(200,[{}])],['empty',reply(200,[])],['wrong stop',reply(200,valid(other))]])test(`probe ${title} never opens or repeats`,async()=>{
 const f=await fixture();try{await f.b.fetch(eta(),{},f.fetch(reply(401)));f.advance(3600000);
 const outcome=await Promise.allSettled([f.b.fetch(eta(),{},f.fetch(result))]);assert.equal(f.b.status().blocked,true);assert.equal(f.b.status().access.state,'authorization_review_required');assert.equal(f.calls.length,2);assert.equal(f.b.status().counts.realtime,2);if(result.status===429)assert.equal(f.b.status().cooldownUntil,f.clock()+120000);if(result.status===200)assert.equal(outcome[0].status,'rejected');
 f.advance(26*3600000);await f.restart();await assert.rejects(f.b.fetch(eta(),{},f.fetch()),code('origin_access_blocked'));assert.equal(f.calls.length,2);
 }finally{await f.close();}
});
test('probe transport failure consumes one durable attempt; crash state cannot dispatch after restart',async()=>{
 const f=await fixture();try{await f.b.fetch(eta(),{},f.fetch(reply(401)));f.advance(3600000);let durable;
 await assert.rejects(f.b.fetch(eta(),{},async()=>{durable=await f.read();throw Error('timeout');}),/timeout/);assert.equal(durable.accessRecovery.state,'probing');assert.equal(durable.counts.realtime,2);
 assert.equal(f.b.status().access.probeEligible,false);f.b.close();await wait();await writeFile(f.file,JSON.stringify(durable));await f.restart();f.advance(26*3600000);assert.equal(f.b.status().access.probeEligible,false);await assert.rejects(f.b.fetch(eta(),{},f.fetch()),code('origin_access_blocked'));assert.equal(f.calls.length,1);
 }finally{await f.close();}
});
test('concurrent demand can reserve only one probe, invalid/expired work does not reserve',async()=>{
 const f=await fixture();try{await f.b.fetch(eta(),{},f.fetch(reply(401)));f.advance(3600000);const abort=new AbortController();abort.abort();await assert.rejects(f.b.fetch(eta(),{signal:abort.signal},f.fetch()),code('origin_request_expired'));assert.equal(f.calls.length,1);
 const [a,b]=await Promise.allSettled([f.b.fetch(eta(),{},f.fetch()),f.b.fetch(eta(other),{},f.fetch(reply(200,valid(other))))]);assert.equal([a,b].filter(x=>x.status==='fulfilled').length,1);assert.equal(f.calls.length,2);assert.equal(f.b.status().counts.realtime,2);
 }finally{await f.close();}
});
test('clock rollback fails closed and changing proxy identity cannot recover',async()=>{
 const f=await fixture();try{await f.b.fetch(eta(),{},f.fetch(reply(401)));f.advance(-1);assert.equal(f.b.status().access.probeEligible,false);await assert.rejects(f.b.fetch(eta(),{},f.fetch()),code('origin_clock_reversed'));f.advance(3600001);await f.restart({OUTBOUND_PROXY_URL:'socks5h://another.invalid:1080'});await assert.rejects(f.b.fetch(eta(),{},f.fetch()),code('origin_access_blocked'));assert.equal(f.calls.length,1);
 }finally{await f.close();}
});

test('demand integration: no autonomous or cache-only probes, only normal ETA may recover a static 401',async()=>{
 const {createDemandRT}=await import('../feeds/demand-rt.mjs');const f=await fixture();
 const route='aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',shape='bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb',sha='a'.repeat(64);
 const req={version:1,kind:'stop-predictions',routeId:route,stopIds:[stop],staticSha256:sha};
 const gpsReq={version:1,kind:'vehicle-positions',routeId:route,shapeIds:[shape],staticSha256:sha};
 const demand=createDemandRT({now:f.clock,batchMs:1000,getBudgetStatus:()=>f.b.status(),getPublishedInputs:async()=>({generationId:'g',staticSha256:sha,expected:[route],lineGenerations:{[route]:'lineg'}}),getLineFeed:async()=>({directory:'/data/lineg',feed:{interestPlan:async r=>({known:r.stopIds||r.shapeIds,active:r.stopIds||r.shapeIds,predictions:()=>[]})}}),
 fetchEstimates:async id=>{const r=await f.b.fetch(eta(id),{},f.fetch(reply(200,valid(id))));return {data:await r.json(),meta:{cache:'refreshed',receivedAt:new Date(f.clock()).toISOString()}};},
 fetchPositions:async()=>{const r=await f.b.fetch(root+'vehiclestatus/vehiclepositions',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify([shape])},f.fetch(reply(200,[])));return {data:await r.json(),meta:{cache:'refreshed',receivedAt:new Date(f.clock()).toISOString()}};}});
 try{await f.b.fetch(staticUrl,{},f.fetch(reply(401)));
  assert.equal((await demand.interest(req)).status,503);await demand.drain();assert.equal(f.calls.length,1);
  f.advance(3600000);await demand.drain();assert.equal(f.calls.length,1);
  await demand.interest({...req,cacheOnly:true,shapeIds:[shape]});await demand.drain();assert.equal(f.calls.length,1);
  assert.equal((await demand.interest(gpsReq)).status,503);
  assert.equal((await demand.interest({...req,shapeIds:[shape],admissionClass:'auxiliary'})).status,503);
  assert.equal((await demand.interest(req)).status,202);await demand.drain();assert.equal(f.calls.length,2);
  assert.equal(f.b.status().access.realtimeAllowed,true);assert.equal(f.b.status().access.staticBlocked,true);f.advance(15000);
  await demand.interest(gpsReq);await demand.drain();assert.equal(f.calls.length,3);assert.equal(f.b.status().counts.static,1);
 }finally{demand.stop();await f.close();}
});
test('new RT-only state on rollback or disabled configuration remains physically blocked',async()=>{
 const f=await fixture();try{await f.b.fetch(staticUrl,{},f.fetch(reply(401)));f.advance(3600000);await f.b.fetch(eta(),{},f.fetch());f.advance(15000);
  const ledger=await f.read();assert.equal(ledger.blocked,true);await f.restart({OUTBOUND_PROXY_URL:'socks5h://different.invalid:1080'});assert.equal(f.b.status().access.realtimeAllowed,false);await assert.rejects(f.b.fetch(eta(),{},f.fetch()),code('origin_access_blocked'));assert.equal(f.calls.length,2);
  await f.restart({ORIGIN_ACCESS_RECOVERY_ENABLED:'false'});await assert.rejects(f.b.fetch(eta(),{},f.fetch()),code('origin_access_blocked'));assert.equal(f.calls.length,2);
 }finally{await f.close();}
});

test('configurable five-minute pause: no early probe, exact same stop, one durable attempt',async()=>{
 const f=await fixture({ORIGIN_ACCESS_RECOVERY_COOLDOWN_SECONDS:'300'});try{
  await f.b.fetch(eta(),{},f.fetch(reply(401)));
  const blocked=await f.read();assert.equal(blocked.accessRecovery.eligibleAt-blocked.accessRecovery.rejectedAt,300000);
  f.advance(299999);assert.equal(f.b.status().access.probeEligible,false);
  await assert.rejects(f.b.fetch(eta(),{},f.fetch()),code('origin_access_blocked'));assert.equal(f.calls.length,1);
  f.advance(1);await f.restart();assert.equal(f.b.status().access.probeEligible,true);
  await assert.rejects(f.b.fetch(eta(other),{},f.fetch()),code('origin_access_blocked'));
  await f.b.fetch(eta(),{},f.fetch());assert.equal(f.calls.length,2);assert.equal((await f.read()).lastAccessProbeAt,f.clock());
  f.advance(15000);await f.b.fetch(eta(),{},f.fetch(reply(401)));f.advance(300000);
  assert.equal(f.b.status().access.state,'authorization_review_required');await assert.rejects(f.b.fetch(eta(),{},f.fetch()),code('origin_access_blocked'));assert.equal(f.calls.length,3);
 }finally{await f.close();}
});

for(const [initial,restart,seconds] of [['3600','300',3600],['300','3600',300],['','300',3600]])test(`persisted pause ${seconds}s is unchanged by restart with ${restart}s configuration`,async()=>{
 const f=await fixture({ORIGIN_ACCESS_RECOVERY_COOLDOWN_SECONDS:initial});try{
  await f.b.fetch(eta(),{},f.fetch(reply(401)));const before=await f.read();
  assert.equal(before.accessRecovery.eligibleAt-before.accessRecovery.rejectedAt,seconds*1000);
  f.advance(1000);await f.restart({ORIGIN_ACCESS_RECOVERY_COOLDOWN_SECONDS:restart});
  assert.deepEqual((await f.read()).accessRecovery,before.accessRecovery);assert.equal(f.b.status().access.probeEligible,false);
  f.advance(seconds*1000-1001);assert.equal(f.b.status().access.probeEligible,false);
  await assert.rejects(f.b.fetch(eta(),{},f.fetch()),code('origin_access_blocked'));
  f.advance(1);assert.equal(f.b.status().access.probeEligible,true);
  await f.b.fetch(eta(),{},f.fetch());assert.equal(f.calls.length,2);
 }finally{await f.close();}
});

test('invalid configured pause fails closed; persisted duration outside the allowed integer range is rejected',async()=>{
 for(const value of ['0','299','3601','-300','300.5','300s',' 300','NaN','999999999999999999999'])assert.throws(()=>createOriginBudget({env:{...env,ORIGIN_ACCESS_RECOVERY_COOLDOWN_SECONDS:value}}),/Invalid ORIGIN_ACCESS_RECOVERY_COOLDOWN_SECONDS/);
 const f=await fixture({ORIGIN_ACCESS_RECOVERY_COOLDOWN_SECONDS:'300'});try{
  await f.b.fetch(eta(),{},f.fetch(reply(401)));const ledger=await f.read();
  f.b.close();await wait();ledger.accessRecovery.eligibleAt=ledger.accessRecovery.rejectedAt+299999;
  await writeFile(f.file,JSON.stringify(ledger));await assert.rejects(f.restart(),code('origin_ledger_invalid'));
  assert.equal(f.calls.length,1);
 }finally{await f.close();}
});
