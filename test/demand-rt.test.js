import test from 'node:test';
import assert from 'node:assert/strict';
import {createDemandRT} from '../feeds/demand-rt.mjs';
import {makeStopPredictions} from '../feeds/stop-predictions.mjs';
const id=n=>'00000000-0000-4000-8000-'+String(n).padStart(12,'0');
const A=id(1),B=id(2),S=id(11),T=id(12),U=id(13),VA=id(21),VB=id(22);
const clock=Date.parse('2030-01-01T10:00:00Z');
const iso=n=>new Date(n).toISOString();
function fixture(opts={}){
 let time=clock,stops=0,gps=0,fail=false,block={},inactive=false;
 let published={generationId:'g',staticSha256:'a'.repeat(64),expected:[A,B],lineGenerations:{[A]:'ga',[B]:'gb'}};
 const eta=(stop,route,shape)=>({iIdParada:stop,iIdLineaTrayecto:shape,iIdExpedicionOPR:'op-'+route,bReal:true,dtHora:iso(time+300000)});
 const c=createDemandRT({getPublishedInputs:async()=>published,getLineFeed:async route=>({
   directory:'/data/'+published.lineGenerations[route],
   feed:{interestPlan:async req=>{
    const ids=req.kind==='stop-predictions'?req.stopIds:[...(req.shapeIds??[route===A?VA:VB])];
    const known=ids.filter(i=>req.kind==='stop-predictions'?[S,T,U].includes(i)&&(!req.shapeIds||req.shapeIds[0]===(route===A?VA:VB)):i===(route===A?VA:VB));
    return {known,active:inactive?[]:known,predictions:(stop,rows,receivedAt)=>makeStopPredictions(
      {line:{iIdLinea:route},date:'2030-01-01',trips:[{trip:{iIdExpedicion:'trip',iIdLineaTrayecto:route===A?VA:VB},arrivals:[{iIdParada:stop}]}]},
      rows.map(e=>({...e,receivedAt})),{stopCodes:new Map([[stop,stop]]),tripHeadsigns:new Map([['trip@20300101','Destination']])})};
   }}}),
   fetchEstimates:async stop=>{stops++;if(fail)throw Error('fail');return{data:[eta(stop,A,VA),eta(stop,B,VB)],meta:{cache:'refreshed',receivedAt:iso(time)}};},
   fetchPositions:async variants=>{gps++;if(fail)throw Error('fail');return{data:Object.fromEntries(variants.map(v=>[v,[{sCostado:'vehicle-'+v,dLat:41,dLong:-4}]])),meta:{cache:'refreshed',receivedAt:iso(time)}};},
   getBudgetStatus:()=>block,now:()=>time,batchMs:1000,...opts});
 return {c,advance:n=>{time+=n;},counts:()=>({stops,gps}),fail:v=>{fail=v;},inactive:v=>{inactive=v;},block:v=>{block=v;},change:()=>{published={...published,generationId:'g2',staticSha256:'b'.repeat(64)}}};
}
const eta=(route=A,stopIds=[S],staticSha256='a'.repeat(64))=>({version:1,kind:'stop-predictions',routeId:route,stopIds,staticSha256});
const gps=(route=A,shapeIds)=>({version:1,kind:'vehicle-positions',routeId:route,...(shapeIds?{shapeIds}:{}),staticSha256:'a'.repeat(64)});
test('zero idle even with aggregate reads; 100 shared stop interests cross-route coalesce to one physical refresh',async()=>{
 const f=fixture();try{
  for(let i=0;i<100;i++){assert.equal((await f.c.snapshot('stop-predictions')).status,503);}
  f.advance(86400000);assert.deepEqual(f.counts(),{stops:0,gps:0});
  const requests=await Promise.all(Array.from({length:100},(_,i)=>f.c.interest(eta(i%2?A:B))));
  assert.ok(requests.every(x=>x.status===202));assert.deepEqual(f.counts(),{stops:0,gps:0});
  await f.c.drain();assert.deepEqual(f.counts(),{stops:1,gps:0});
  for(const route of [A,B]){
   const r=await f.c.interest(eta(route));assert.equal(r.status,200);assert.equal(r.body.status,'fresh');
   assert.equal(r.body.staticSha256,'a'.repeat(64));assert.equal(r.body.predictions.length,1);assert.equal(r.body.predictions[0].routeId,route);
   assert.equal(r.body.predictions[0].destination,'Destination');assert.equal(r.body.predictions[0].tripId,undefined);
  }
  assert.equal((await f.c.snapshot('stop-predictions')).body.predictions.length,2);
  f.advance(61000);assert.deepEqual(f.counts(),{stops:1,gps:0});
  const pending=await f.c.interest(eta());assert.equal(pending.status,202);assert.equal(pending.body.predictions.length,1);
  await f.c.drain();assert.deepEqual(f.counts(),{stops:2,gps:0});
  f.advance(91000);assert.equal((await f.c.snapshot('stop-predictions')).status,503);assert.deepEqual(f.counts(),{stops:2,gps:0});
 }finally{f.c.stop();}
});
test('distinct stop requests are separate, GPS batches only explicit variants and never invokes ETA',async()=>{
 const f=fixture();try{
  await f.c.interest(eta(A,[S,T]));await f.c.drain();assert.deepEqual(f.counts(),{stops:2,gps:0});
  await Promise.all([f.c.interest(gps(A,[VA])),f.c.interest(gps(B,[VB]))]);
  await f.c.drain();assert.deepEqual(f.counts(),{stops:2,gps:1});
  const r=await f.c.interest(gps(A,[VA]));assert.equal(r.body.positions.length,1);assert.equal(r.body.positions[0].tripId,undefined);
  assert.equal(r.body.positions[0].shapeId,VA);assert.equal(r.body.positions[0].timestamp,undefined);assert.equal((await f.c.snapshot('vehicle-positions')).status,200);const filtered=await f.c.snapshot('vehicle-positions',A);assert.equal(filtered.status,200);assert.deepEqual(filtered.coverage.availableLineIds,[A]);assert.deepEqual(f.counts(),{stops:2,gps:1});
 }finally{f.c.stop();}
});
test('invalid, inactive, wrong SHA, full queue, expired queued jobs and budget blocked make no source call',async()=>{
 const f=fixture({maxQueue:2});try{
  assert.equal((await f.c.interest(eta(A,[id(999)]))).status,400);
  assert.equal((await f.c.interest(eta(A,[S],'b'.repeat(64)))).status,409);
  f.inactive(true);assert.equal((await f.c.interest(eta())).body.status,'unavailable');f.inactive(false);
  await f.c.interest(eta(A,[S,T]));assert.equal((await f.c.interest(eta(A,[U]))).status,429);
  f.advance(21000);await f.c.drain();assert.deepEqual(f.counts(),{stops:0,gps:0});
  f.advance(60000);f.block({blocked:true});assert.equal((await f.c.interest(eta())).status,503);
  await f.c.drain();assert.deepEqual(f.counts(),{stops:0,gps:0});
 }finally{f.c.stop();}
});
test('error cooldown has no autonomous retry and generation verifies again before dispatch',async()=>{
 const f=fixture();try{
  f.fail(true);await f.c.interest(eta());await f.c.drain();assert.deepEqual(f.counts(),{stops:1,gps:0});
  await f.c.interest(eta());await f.c.drain();assert.deepEqual(f.counts(),{stops:1,gps:0});
  f.advance(31000);f.fail(false);await f.c.interest(eta());f.change();await f.c.drain();
  assert.deepEqual(f.counts(),{stops:1,gps:0});
 }finally{f.c.stop();}
});
test('configured token rejects before planning or transport',async()=>{
 const f=fixture({token:'test-token'});try{
  let result;
  await f.c.serveInterest({method:'POST',headers:{authorization:'Bearer wrong','content-type':'application/json'}},null,(status,body)=>{result={status,body};});
  assert.equal(result.status,401);assert.deepEqual(f.counts(),{stops:0,gps:0});
 }finally{f.c.stop();}
});
test('generation change during inflight discards result, transport receives queue deadline',async()=>{
 let release,started,deadlineSeen;
 const wait=new Promise(r=>started=r);
 const f=fixture({fetchEstimates:async(id,deadline)=>{
   deadlineSeen=deadline;
   await new Promise(r=>{release=r;started();});
   return {data:[],meta:{cache:'refreshed',receivedAt:iso(clock)}};
 }});
 try{
  await f.c.interest(eta());const pending=f.c.drain();await wait;
  assert.equal(deadlineSeen,clock+20000);
  f.change();release();await pending;
  assert.equal((await f.c.snapshot('stop-predictions')).status,503);
 }finally{f.c.stop();}
});

const scoped=(extras={})=>({...eta(),shapeIds:[VA],...extras});
test('cache-only exact scope is a pure materialized read, never coalesces/enqueues or counts interests',async()=>{
 const f=fixture();try {
  const before=f.c.status();let r=await f.c.interest(scoped({cacheOnly:true,stopIds:[S,T,U]}));
  assert.equal(r.status,200);assert.deepEqual(r.body.observations.map(x=>x.reason),['cache_miss','cache_miss','cache_miss']);assert.deepEqual(f.c.status(),before);
  assert.equal((await f.c.interest(scoped({cacheOnly:true,staticSha256:undefined}))).status,400);
  assert.equal((await f.c.interest(scoped({cacheOnly:true,shapeIds:[VB]}))).status,400);
  assert.equal((await f.c.interest(scoped({cacheOnly:true,staticSha256:'b'.repeat(64)}))).status,409);
  await f.c.interest(scoped());const pending=f.c.status();r=await f.c.interest(scoped({cacheOnly:true}));
  assert.equal(r.body.observations[0].status,'pending');assert.deepEqual(f.c.status(),pending);
  await f.c.drain();const materialized=f.c.status();r=await f.c.interest(scoped({cacheOnly:true}));
  assert.equal(r.body.observations[0].status,'fresh');assert.equal(r.body.predictions[0].shapeId,VA);assert.equal(r.body.predictions[0].stopId,S);assert.deepEqual(f.c.status(),materialized);
  f.advance(91000);r=await f.c.interest(scoped({cacheOnly:true}));assert.equal(r.body.observations[0].status,'unavailable');assert.equal(f.counts().stops,1);assert.deepEqual(f.c.status(),materialized);
  f.change();r=await f.c.interest(scoped({cacheOnly:true,staticSha256:'b'.repeat(64)}));assert.equal(r.body.observations[0].reason,'cache_miss');assert.deepEqual(f.c.status(),materialized);
 }finally{f.c.stop();}
});
test('successful exact empty receipt is proof, malformed response or failed attempt is not',async()=>{
 let payload=[],fail=false;
 const f=fixture({fetchEstimates:async()=>{if(fail)throw Error('offline');return{data:payload,meta:{cache:'refreshed',receivedAt:iso(clock)}};}});
 try{
  await f.c.interest(scoped());await f.c.drain();let r=await f.c.interest(scoped({cacheOnly:true}));
  assert.deepEqual(r.body.observations,[{stopId:S,shapeId:VA,status:'fetched_no_eta',receivedAt:iso(clock)}]);assert.equal(r.body.status,'fresh');
  // Scoped normal request exposes the same proof without changing old unscoped responses.
  r=await f.c.interest(scoped());assert.equal(r.body.observations[0].status,'fetched_no_eta');
  const old=await f.c.interest(eta());assert.equal(old.body.observations,undefined);
  payload=[{iIdParada:T,iIdLineaTrayecto:VA,bReal:true}];await f.c.interest(scoped({stopIds:[T]}));await f.c.drain();
  r=await f.c.interest(scoped({cacheOnly:true,stopIds:[T]}));assert.equal(r.body.observations[0].reason,'source_invalid');
  fail=true;await f.c.interest(scoped({stopIds:[U]}));await f.c.drain();r=await f.c.interest(scoped({cacheOnly:true,stopIds:[U]}));assert.equal(r.body.observations[0].reason,'source_error');
  f.inactive(true);r=await f.c.interest(scoped({cacheOnly:true}));assert.equal(r.body.observations[0].status,'inactive');
 }finally{f.c.stop();}
});
test('auxiliary singleton admission is opt-in and coalesces to normal physical refresh',async()=>{
 let classes=[];const f=fixture({fetchEstimates:async(id,deadline,kind)=>{classes.push(kind);return{data:[],meta:{cache:'refreshed',receivedAt:iso(clock)}};}});
 try{
  const aux={admissionClass:'auxiliary'};
  assert.equal((await f.c.interest(scoped({...aux,stopIds:[S,T]}))).status,400);
  assert.equal((await f.c.interest(scoped({...aux,cacheOnly:true}))).status,400);
  assert.equal((await f.c.interest(scoped(aux))).status,429);assert.equal(classes.length,0);
  f.block({auxiliary:{limit:50,count:0,remaining:50}});
  assert.equal((await f.c.interest(scoped(aux))).status,202);
  await f.c.interest(scoped());await f.c.drain();assert.deepEqual(classes,[undefined]);
  await f.c.interest(scoped({...aux,stopIds:[T]}));await f.c.drain();assert.deepEqual(classes,[undefined,'auxiliary']);
 }finally{f.c.stop();}
});


test('newer failed refresh supersedes old empty proof, survives retry guard pruning and retains ordinary positive rows',async()=>{
 let t=clock,fail=false,calls=0;
 const f=fixture({negativeMs:1000,fetchEstimates:async stop=>{
  calls++;if(fail)throw Error('offline');
  return{data:stop===T?[{iIdParada:T,iIdLineaTrayecto:VA,iIdExpedicionOPR:'real',bReal:true,dtHora:iso(t+300000)}]:[],meta:{cache:'refreshed',receivedAt:iso(t)}};
 }});
 try{
  await f.c.interest(scoped({stopIds:[S,T]}));await f.c.drain();assert.equal(calls,2);
  let r=await f.c.interest(scoped({cacheOnly:true,stopIds:[S,T]}));assert.deepEqual(r.body.observations.map(x=>x.status),['fetched_no_eta','fresh']);
  t+=65000;f.advance(65000);fail=true;
  await f.c.interest(scoped({stopIds:[S,T]}));await f.c.drain();assert.equal(calls,4);
  const state=f.c.status();r=await f.c.interest(scoped({cacheOnly:true,stopIds:[S,T]}));
  assert.deepEqual(r.body.observations.map(x=>x.status),['unavailable','fresh']);assert.equal(r.body.observations[0].reason,'source_error');assert.equal(r.body.predictions[0].receivedAt,iso(clock));assert.deepEqual(f.c.status(),state);
  // Ordinary reads may re-materialize old receipt and prune retry guard, but
  // never turn that superseded empty into a proof again.
  t+=2000;f.advance(2000);f.block({blocked:true});await f.c.interest(scoped({stopIds:[S,T]}));
  r=await f.c.interest(scoped({cacheOnly:true,stopIds:[S,T]}));assert.equal(r.body.observations[0].status,'unavailable');assert.equal(r.body.observations[0].reason,'source_error');assert.equal(calls,4);
  f.block({});await f.c.interest(scoped({stopIds:[S,T]}));
  r=await f.c.interest(scoped({cacheOnly:true,stopIds:[S,T]}));assert.equal(r.body.observations[0].status,'pending');
  await f.c.drain();assert.equal(calls,6);
  r=await f.c.interest(scoped({cacheOnly:true,stopIds:[S,T]}));assert.equal(r.body.observations[0].status,'unavailable');assert.equal(r.body.predictions[0].receivedAt,iso(clock));
  // Only a genuinely newer successful receipt restores empty proof.
  t+=2000;f.advance(2000);fail=false;await f.c.interest(scoped());await f.c.drain();
  r=await f.c.interest(scoped({cacheOnly:true}));assert.equal(r.body.observations[0].status,'fetched_no_eta');assert.equal(r.body.observations[0].receivedAt,iso(t));
 }finally{f.c.stop();}
});

test('linked feeds are cache-only empty FULL_DATASET in disabled and shadow, token protected',async()=>{
 const {default:gtfs}=await import('gtfs-realtime-bindings');
 for(const mode of ['disabled','shadow']){const f=fixture({linkMode:mode,token:'private'});try{
  let status,headers,body;const res={writeHead:(s,h)=>{status=s;headers=h;},end:b=>{body=b;}};const respond=(s,b)=>{status=s;body=b;};
  await f.c.serveLinked({method:'GET',headers:{}},res,'trip-updates',respond);assert.equal(status,401);
  for(const kind of ['trip-updates','vehicle-positions']){
   await f.c.serveLinked({method:'GET',headers:{authorization:'Bearer private'}},res,kind,respond);
   assert.equal(status,200);assert.equal(headers['X-Linked-Mode'],mode);assert.equal(headers['X-Generation-Id'],'g');
   const msg=gtfs.transit_realtime.FeedMessage.decode(body);assert.equal(msg.header.incrementality,0);assert.equal(msg.entity.length,0);
  }
  assert.deepEqual(f.counts(),{stops:0,gps:0});
 }finally{f.c.stop();}}
});

test('rate mode prioritizes normal demand over queued auxiliary and exposes temporary 429 not daily exhaustion',async()=>{
 let dispatched=[];const f=fixture({fetchEstimates:async(id,deadline,kind)=>{dispatched.push([id,kind]);return{data:[],meta:{cache:'refreshed',receivedAt:iso(clock)}};}});
 try{
  const available={mode:'rate',remaining:{total:4,realtime:4},auxiliary:{limit:null,remaining:1},rate:{minute:{tokens:4},hour:{tokens:8},auxiliary:{normalBusy:false}}};
  f.block(available);
  assert.equal((await f.c.interest(scoped({admissionClass:'auxiliary'}))).status,202);
  assert.equal((await f.c.interest(scoped({stopIds:[T]}))).status,202);
  await f.c.drain();assert.deepEqual(dispatched,[[T,undefined],[S,'auxiliary']]);
  const retryAt=iso(clock+5000);f.block({...available,remaining:{total:0,realtime:0},rate:{...available.rate,nextAvailableAt:retryAt}});
  let r=await f.c.interest(scoped({stopIds:[U]}));assert.equal(r.status,429);assert.equal(r.body.error,'origin_rate_limited');assert.equal(r.body.retryAt,retryAt);
  r=await f.c.interest(scoped({cacheOnly:true,stopIds:[U]}));assert.equal(r.body.observations[0].reason,'origin_rate_limited');assert.equal(dispatched.length,2);
  f.block({...available,auxiliary:{limit:null,remaining:0},rate:{...available.rate,auxiliary:{normalBusy:true}}});
  r=await f.c.interest(scoped({stopIds:[U],admissionClass:'auxiliary'}));assert.equal(r.status,429);assert.equal(r.body.error,'origin_auxiliary_priority');assert.equal(dispatched.length,2);
 }finally{f.c.stop();}
});

const cachedGps=(route=A,shape=VA,extras={})=>({...gps(route,[shape]),cacheOnly:true,...extras});
test('scoped GPS cache-only is pure, exact and current generation only; no queues or physical reads',async()=>{
 const f=fixture();try{
  const before=f.c.status();let r=await f.c.interest(cachedGps());assert.equal(r.status,200);assert.equal(r.body.cacheOnly,true);assert.equal(r.body.status,'unavailable');assert.deepEqual(r.body.positions,[]);assert.deepEqual(r.body.coverage.unavailableShapeIds,[VA]);assert.deepEqual(f.c.status(),before);
  for(const extras of [{staticSha256:undefined},{shapeIds:undefined},{shapeIds:[VA,VB]},{shapeIds:[VA,VA]},{cacheOnly:false},{admissionClass:'auxiliary'}])assert.equal((await f.c.interest(cachedGps(A,VA,extras))).status,400);
  assert.equal((await f.c.interest(cachedGps(A,VB))).status,400);assert.equal((await f.c.interest(cachedGps(B,VA))).status,400);assert.equal((await f.c.interest(cachedGps(id(999),VA))).status,404);assert.equal((await f.c.interest(cachedGps(A,VA,{staticSha256:'b'.repeat(64)}))).status,409);
  assert.deepEqual(f.c.status(),before);assert.deepEqual(f.counts(),{stops:0,gps:0});
  const normal=await f.c.interest(gps(A,[VA]));assert.equal(normal.status,202);const pending=f.c.status();
  await Promise.all(Array.from({length:100},async()=>{const q=await f.c.interest(cachedGps());assert.equal(q.body.status,'pending');assert.deepEqual(q.body.coverage.pendingShapeIds,[VA]);}));assert.deepEqual(f.c.status(),pending);assert.equal(f.counts().gps,0);
  assert.equal((await f.c.interest(cachedGps(B,VB))).body.status,'unavailable');await f.c.drain();const materialized=f.c.status();
  r=await f.c.interest(cachedGps());assert.equal(r.status,200);assert.equal(r.body.status,'fresh');assert.equal(r.body.receivedAt,iso(clock));assert.deepEqual(r.body.coverage.availableShapeIds,[VA]);assert.deepEqual(r.body.positions,[{routeId:A,shapeId:VA,vehicleId:'vehicle-'+VA,latitude:41,longitude:-4,receivedAt:iso(clock),ageSeconds:0}]);assert.deepEqual(f.c.status(),materialized);
  f.advance(89000);r=await f.c.interest(cachedGps());assert.equal(r.body.positions[0].ageSeconds,89);assert.equal(r.body.receivedAt,iso(clock));assert.deepEqual(f.c.status(),materialized);f.advance(2000);r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.equal(r.body.receivedAt,undefined);assert.deepEqual(r.body.positions,[]);assert.deepEqual(f.c.status(),materialized);
  f.change();r=await f.c.interest(cachedGps(A,VA,{staticSha256:'b'.repeat(64)}));assert.equal(r.body.status,'unavailable');assert.deepEqual(f.c.status(),materialized);assert.deepEqual(f.counts(),{stops:0,gps:1});
 }finally{f.c.stop();}
});
test('scoped GPS genuine empty receipt has original receivedAt; malformed and conflicting responses do not prove absence; ordinary semantics preserved',async()=>{
 let t=clock,payload=[],calls=0;
 const f=fixture({now:()=>t,fetchPositions:async variants=>{calls++;return{data:Object.fromEntries(variants.map(v=>[v,payload])),meta:{cache:'refreshed',receivedAt:iso(t)}};}});
 try{
  await f.c.interest(gps(A,[VA]));await f.c.drain();let r=await f.c.interest(cachedGps());assert.equal(r.body.status,'fresh');assert.equal(r.body.receivedAt,iso(t));assert.deepEqual(r.body.positions,[]);assert.deepEqual(r.body.coverage.availableShapeIds,[VA]);
  const n=await f.c.interest(gps(A,[VA]));assert.equal(n.body.status,'fresh');assert.equal(n.body.receivedAt,iso(t));const legacy=await f.c.interest(gps(A));assert.equal(legacy.body.status,'fresh');assert.equal(legacy.body.receivedAt,undefined);assert.equal(calls,1);
  for(const rows of [[{sCostado:'bad',dLat:999,dLong:-4}],[{sCostado:'same',dLat:41,dLong:-4},{sCostado:'same',dLat:42,dLong:-4}]]){
   t+=61000;payload=rows;await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.equal(r.body.receivedAt,undefined);assert.deepEqual(r.body.positions,[]);
   const normal=await f.c.interest(gps(A,[VA]));assert.equal(normal.body.status,'fresh');assert.equal(normal.body.receivedAt,undefined);assert.deepEqual(normal.body.positions,[]);
  }
  t+=61000;payload=[{sCostado:'same',dLat:41,dLong:-4},{sCostado:'same',dLat:41,dLong:-4}];await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'fresh');assert.equal(r.body.positions.length,1);assert.equal(r.body.receivedAt,iso(t));
 }finally{f.c.stop();}
});
test('GPS cache-only respects newer failure, pending and cross-context conflicts; valid receipt never re-aged',async()=>{
 let t=clock,fail=false,calls=0;
 const f=fixture({now:()=>t,fetchPositions:async variants=>{calls++;if(fail)throw Error('offline');return{data:Object.fromEntries(variants.map(v=>[v,[{sCostado:'shared',dLat:v===VA?41:42,dLong:-4}]])),meta:{cache:'refreshed',receivedAt:iso(t)}};}});
 try{
  await f.c.interest(gps(A,[VA]));await f.c.drain();let r=await f.c.interest(cachedGps());assert.equal(r.body.status,'fresh');assert.equal(r.body.receivedAt,iso(t));
  t+=61000;fail=true;await f.c.interest(gps(A,[VA]));r=await f.c.interest(cachedGps());assert.equal(r.body.status,'pending');assert.equal(r.body.receivedAt,iso(clock));assert.equal(r.body.positions[0].ageSeconds,61);await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.equal(r.body.receivedAt,undefined);assert.deepEqual(r.body.positions,[]);
  t+=31000;fail=false;await Promise.all([f.c.interest(gps(A,[VA])),f.c.interest(gps(B,[VB]))]);await f.c.drain();const count=calls,state=f.c.status();
  for(const [route,shape] of [[A,VA],[B,VB]]){r=await f.c.interest(cachedGps(route,shape));assert.equal(r.body.status,'unavailable');assert.equal(r.body.receivedAt,undefined);assert.deepEqual(r.body.positions,[]);}assert.equal(calls,count);assert.deepEqual(f.c.status(),state);
  f.inactive(true);assert.equal((await f.c.interest(cachedGps())).body.status,'unavailable');assert.deepEqual(f.c.status(),state);
 }finally{f.c.stop();}
});
test('scoped GPS uses exact per-shape receivedAt/presence rather than legacy batch oldest or omitted key',async()=>{
 let t=clock+10000,calls=0;
 const f=fixture({now:()=>t,fetchPositions:async variants=>{calls++;return{data:Object.fromEntries(variants.map(v=>[v,v===VA?[{sCostado:'exact',dLat:41,dLong:-4}]:[]])),meta:{cache:'refreshed',receivedAt:iso(clock),shapeReceipts:{[VA]:{present:true,receivedAt:iso(clock+5000),cache:'fresh'},[VB]:{present:false,receivedAt:iso(clock+10000),cache:'refreshed'}}}};}});
 try{
  await Promise.all([f.c.interest(gps(A,[VA])),f.c.interest(gps(B,[VB]))]);await f.c.drain();const state=f.c.status();assert.equal(calls,1);
  let r=await f.c.interest(cachedGps(A,VA));assert.equal(r.body.status,'fresh');assert.equal(r.body.receivedAt,iso(clock+5000));assert.equal(r.body.positions[0].receivedAt,iso(clock+5000));assert.equal(r.body.positions[0].ageSeconds,5);
  r=await f.c.interest(cachedGps(B,VB));assert.equal(r.body.status,'unavailable');assert.equal(r.body.receivedAt,undefined);assert.deepEqual(r.body.positions,[]);assert.deepEqual(f.c.status(),state);
  const normal=await f.c.interest(gps(A,[VA]));assert.equal(normal.body.positions[0].receivedAt,iso(clock));assert.equal(normal.body.receivedAt,undefined);const normalMissing=await f.c.interest(gps(B,[VB]));assert.equal(normalMissing.body.status,'fresh');assert.deepEqual(normalMissing.body.positions,[]);assert.equal(normalMissing.body.receivedAt,undefined);
  t=clock+91000;r=await f.c.interest(cachedGps(A,VA));assert.equal(r.body.status,'fresh');assert.equal(r.body.positions[0].ageSeconds,86);assert.equal(r.body.receivedAt,iso(clock+5000));t=clock+96000;r=await f.c.interest(cachedGps(A,VA));assert.equal(r.body.status,'unavailable');assert.equal(calls,1);
 }finally{f.c.stop();}
});

test('typed transient GPS failure retains exact positive only through original 90s, normal exact and pure cache agree',async()=>{
 let t=clock,calls=0,mode='positive';const {markTransientOrigin}=await import('../feeds/transient-origin.mjs');
 const f=fixture({now:()=>t,fetchPositions:async variants=>{calls++;if(mode==='transient')throw markTransientOrigin(Error('transport deadline'),'network');return{data:Object.fromEntries(variants.map(v=>[v,[{sCostado:'positive',dLat:41,dLong:-4}]])),meta:{cache:'refreshed',receivedAt:iso(t)}};}});
 try{
  await f.c.interest(gps(A,[VA]));await f.c.drain();let r=await f.c.interest(cachedGps());assert.equal(r.body.status,'fresh');assert.equal(r.body.coverage.retained,undefined);assert.equal(r.body.receivedAt,iso(clock));
  t+=61000;mode='transient';r=await f.c.interest(gps(A,[VA]));assert.equal(r.status,202);assert.equal(r.body.status,'pending');assert.equal(r.body.coverage.retained,true);assert.equal(r.body.coverage.retainedReason,'pending');assert.equal(r.body.receivedAt,iso(clock));await f.c.drain();const state=f.c.status();
  for(let i=0;i<100;i++){r=await f.c.interest(cachedGps());assert.equal(r.status,200);assert.equal(r.body.status,'unavailable');assert.equal(r.body.coverage.retained,true);assert.equal(r.body.coverage.retainedReason,'network');assert.equal(r.body.coverage.partial,true);assert.deepEqual(r.body.coverage.availableShapeIds,[VA]);assert.equal(r.body.receivedAt,iso(clock));assert.equal(r.body.positions[0].receivedAt,iso(clock));assert.equal(r.body.positions[0].ageSeconds,61);}
  assert.deepEqual(f.c.status(),state);assert.equal(calls,2);r=await f.c.interest(gps(A,[VA]));assert.equal(r.body.status,'unavailable');assert.equal(r.body.coverage.retained,true);assert.equal(r.body.receivedAt,iso(clock));const legacy=await f.c.interest(gps(A));assert.equal(legacy.body.status,'fresh');assert.equal(legacy.body.coverage.retained,undefined);assert.equal(legacy.body.positions[0].receivedAt,iso(clock));assert.equal(calls,2);
  t=clock+90000;r=await f.c.interest(cachedGps());assert.equal(r.body.positions[0].ageSeconds,90);assert.equal(r.body.coverage.retained,true);t++;r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.equal(r.body.coverage.retained,undefined);assert.equal(r.body.receivedAt,undefined);assert.deepEqual(r.body.positions,[]);assert.equal(calls,2);
 }finally{f.c.stop();}
});
test('unsafe GPS evidence remains sticky across subsequent typed transient, but newer authoritative [] clears',async()=>{
 let t=clock,mode='positive',calls=0;const {markTransientOrigin}=await import('../feeds/transient-origin.mjs');
 const f=fixture({now:()=>t,ttlMs:1000,negativeMs:1000,fetchPositions:async variants=>{calls++;if(mode==='denied')throw Object.assign(Error('forbidden'),{status:403});if(mode==='transient')throw markTransientOrigin(Error('retry'),'http');return{data:Object.fromEntries(variants.map(v=>[v,mode==='empty'?[]:[{sCostado:'positive',dLat:41,dLong:-4}]])),meta:{cache:'refreshed',receivedAt:iso(t)}};}});
 try{
  await f.c.interest(gps(A,[VA]));await f.c.drain();t+=2000;mode='denied';await f.c.interest(gps(A,[VA]));await f.c.drain();let r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.deepEqual(r.body.positions,[]);assert.equal(r.body.coverage.retained,undefined);
  t+=1100;mode='transient';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.deepEqual(r.body.positions,[]);assert.equal(r.body.coverage.retained,undefined);assert.equal(r.body.receivedAt,undefined);
  t+=1100;mode='empty';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'fresh');assert.deepEqual(r.body.positions,[]);assert.equal(r.body.receivedAt,iso(t));assert.equal(r.body.coverage.retained,undefined);
  t+=1100;mode='transient';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.equal(r.body.receivedAt,undefined);assert.equal(r.body.coverage.retained,undefined);assert.equal(calls,5);
 }finally{f.c.stop();}
});
test('GPS stale fallback needs typed provenance, exact positive receipt and unchanged raw body; unknown stale/mismatch fail closed',async()=>{
 let t=clock,mode='positive',calls=0;const positive=[{sCostado:'positive',dLat:41,dLong:-4}];
 const f=fixture({now:()=>t,ttlMs:1000,negativeMs:1000,fetchPositions:async()=>{calls++;if(mode==='positive')return{data:{[VA]:positive},meta:{cache:'refreshed',receivedAt:iso(t)}};return{data:{[VA]:mode==='contradictory'?[{sCostado:'positive',dLat:42,dLong:-4}]:positive},meta:{cache:'stale',receivedAt:iso(clock),shapeReceipts:{[VA]:{present:true,receivedAt:iso(clock),cache:'stale',transientFailure:mode==='unknown'?undefined:'network'}}}};}});
 try{
  await f.c.interest(gps(A,[VA]));await f.c.drain();t+=2000;mode='trusted';await f.c.interest(gps(A,[VA]));await f.c.drain();let r=await f.c.interest(cachedGps());assert.equal(r.body.coverage.retained,true);assert.equal(r.body.receivedAt,iso(clock));assert.equal(r.body.positions[0].ageSeconds,2);
  t+=1100;mode='contradictory';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.coverage.retained,undefined);assert.deepEqual(r.body.positions,[]);
  t+=1100;mode='trusted';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.coverage.retained,undefined);assert.deepEqual(r.body.positions,[]);assert.equal(calls,4);
 }finally{f.c.stop();}
 // A stale flag alone is never provenance, even when body/receipt match.
 let now=clock,stale=false;const q=fixture({now:()=>now,ttlMs:1000,fetchPositions:async()=>({data:{[VA]:positive},meta:{cache:stale?'stale':'refreshed',receivedAt:iso(clock),shapeReceipts:{[VA]:{present:true,receivedAt:iso(clock),cache:stale?'stale':'refreshed'}}}})});
 try{await q.c.interest(gps(A,[VA]));await q.c.drain();now+=2000;stale=true;await q.c.interest(gps(A,[VA]));await q.c.drain();const r=await q.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.equal(r.body.coverage.retained,undefined);assert.deepEqual(r.body.positions,[]);}finally{q.c.stop();}
});
test('GPS omitted/malformed or contradictory same receipt cannot revive; local rate refusal retains and generation clears',async()=>{
 let t=clock,mode='positive',calls=0;const positive=[{sCostado:'positive',dLat:41,dLong:-4}];
 const f=fixture({now:()=>t,ttlMs:1000,negativeMs:1000,fetchPositions:async()=>{calls++;const meta={cache:'refreshed',receivedAt:iso(mode==='old'||mode==='contradictory'?clock:t)};if(mode==='missing')return{data:{[VA]:[]},meta:{...meta,shapeReceipts:{[VA]:{present:false,receivedAt:iso(t),cache:'refreshed'}}}};return{data:{[VA]:mode==='contradictory'?[{sCostado:'positive',dLat:42,dLong:-4}]:positive},meta};}});
 try{
  await f.c.interest(gps(A,[VA]));await f.c.drain();t+=1100;f.block({mode:'rate',remaining:{total:0,realtime:0}});let r=await f.c.interest(gps(A,[VA]));assert.equal(r.status,200);assert.equal(r.body.status,'unavailable');assert.equal(r.body.coverage.retainedReason,'budget');assert.equal(r.body.receivedAt,iso(clock));assert.equal(calls,1);f.block({});
  mode='contradictory';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.coverage.retained,undefined);assert.deepEqual(r.body.positions,[]);
  t+=1100;mode='old';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.deepEqual(r.body.positions,[]);
  t+=1100;mode='positive';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'fresh');assert.equal(r.body.receivedAt,iso(t));
  t+=1100;mode='missing';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.equal(r.body.receivedAt,undefined);assert.deepEqual(r.body.positions,[]);
  t+=1100;mode='old';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.equal(r.body.receivedAt,undefined);assert.deepEqual(r.body.positions,[]);
  f.change();r=await f.c.interest(cachedGps(A,VA,{staticSha256:'b'.repeat(64)}));assert.equal(r.body.status,'unavailable');assert.equal(r.body.receivedAt,undefined);assert.equal(calls,6);
 }finally{f.c.stop();}
});

test('retained GPS is suppressed by cross-shape vehicle conflict; queue expiry retains without transport; generation change clears',async()=>{
 let t=clock,calls=0,mode='positive';const {markTransientOrigin}=await import('../feeds/transient-origin.mjs');
 const f=fixture({now:()=>t,ttlMs:1000,negativeMs:1000,queueExpiryMs:1000,fetchPositions:async variants=>{calls++;if(mode==='transient')throw markTransientOrigin(Error('transport'),'network');return{data:Object.fromEntries(variants.map(v=>[v,[{sCostado:'same',dLat:v===VA?41:42,dLong:-4}]])),meta:{cache:'refreshed',receivedAt:iso(t)}};}});
 try{
  await f.c.interest(gps(A,[VA]));await f.c.drain();t+=1100;await f.c.interest(gps(A,[VA]));t+=1100;await f.c.drain();let r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.equal(r.body.coverage.retainedReason,'queue');assert.equal(r.body.receivedAt,iso(clock));assert.equal(calls,1);
  mode='transient';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.coverage.retainedReason,'network');assert.equal(calls,2);
  mode='positive';await f.c.interest(gps(B,[VB]));await f.c.drain();for(const [route,shape] of [[A,VA],[B,VB]]){r=await f.c.interest(cachedGps(route,shape));assert.equal(r.body.coverage.retained,undefined);assert.deepEqual(r.body.positions,[]);}assert.equal(calls,3);
  f.change();r=await f.c.interest(cachedGps(A,VA,{staticSha256:'b'.repeat(64)}));assert.equal(r.body.status,'unavailable');assert.equal(r.body.receivedAt,undefined);assert.equal(calls,3);
 }finally{f.c.stop();}
});
test('private failure classifications reject unknown, authority mismatch and access denial even if network-like',async()=>{
 const {classifyTransportFailure,markTransientOrigin,transientOriginKind}=await import('../feeds/transient-origin.mjs');
 assert.equal(classifyTransportFailure(Error('timeout'),{}),null);
 assert.equal(classifyTransportFailure(Object.assign(Error('forbidden'),{status:403,code:'ECONNRESET'}),{}),null);
 assert.equal(classifyTransportFailure(Object.assign(Error('authority'),{code:'origin_authority_unavailable',cause:{code:'ECONNRESET'}}),{}),null);
 assert.equal(classifyTransportFailure(Object.assign(Error('timeout'),{name:'TimeoutError'}),{aborted:false}),null);
 assert.equal(classifyTransportFailure(Object.assign(Error('timeout'),{name:'TimeoutError'}),{aborted:true}), 'network');
 assert.equal(classifyTransportFailure(Object.assign(Error('socket'),{cause:{code:'UND_ERR_SOCKET'}}),{}),'network');
 const e=Error('arbitrary HTTP status');e.status=503;assert.equal(transientOriginKind(e),null);assert.equal(transientOriginKind(markTransientOrigin(e,'http')),'http');
});

test('new verified empty supersedes late older positive and subsequent transient within original lifetime',async()=>{
 let t=clock,mode='positive',calls=0;const {markTransientOrigin}=await import('../feeds/transient-origin.mjs');const row={sCostado:'positive',dLat:41,dLong:-4};
 const f=fixture({now:()=>t,ttlMs:1000,negativeMs:1000,fetchPositions:async()=>{calls++;if(mode==='transient')throw markTransientOrigin(Error('transport'),'network');return{data:{[VA]:mode==='empty'?[]:[row]},meta:{cache:'refreshed',receivedAt:iso(mode==='late'?clock:t)}};}});
 try{
  await f.c.interest(gps(A,[VA]));await f.c.drain();assert.equal((await f.c.interest(cachedGps())).body.status,'fresh');
  t+=1100;mode='empty';await f.c.interest(gps(A,[VA]));await f.c.drain();let r=await f.c.interest(cachedGps());assert.equal(r.body.status,'fresh');assert.deepEqual(r.body.positions,[]);assert.equal(r.body.receivedAt,iso(t));
  t+=1100;mode='late';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.deepEqual(r.body.positions,[]);assert.equal(r.body.receivedAt,undefined);
  t+=1100;mode='transient';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.equal(r.body.coverage.retained,undefined);assert.equal(r.body.receivedAt,undefined);assert.deepEqual(r.body.positions,[]);
  t+=1100;mode='positive';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'fresh');assert.equal(r.body.receivedAt,iso(t));assert.equal(calls,5);
 }finally{f.c.stop();}
});
test('same receipt semantic conflict after raw eviction is rejected by generation-scoped high-water proof',async()=>{
 let t=clock,mode='first',calls=0;const {markTransientOrigin}=await import('../feeds/transient-origin.mjs');
 const f=fixture({now:()=>t,ttlMs:1000,negativeMs:1000,maxQueue:1,maxEntries:1,maxContexts:2,fetchPositions:async variants=>{calls++;const v=variants[0];if(mode==='transient')throw markTransientOrigin(Error('transport'),'network');return{data:{[v]:[{sCostado:'vehicle-'+v,dLat:v===VA&&mode==='conflict'?42:41,dLong:-4}]},meta:{cache:'refreshed',receivedAt:iso(v===VA&&mode==='conflict'?clock:t)}};}});
 try{
  await f.c.interest(gps(A,[VA]));await f.c.drain();assert.equal((await f.c.interest(cachedGps())).body.status,'fresh');
  t+=100;await f.c.interest(gps(B,[VB]));await f.c.drain();assert.equal(calls,2); // raw VA evicted, materialized VA still exact
  t+=1100;mode='conflict';await f.c.interest(gps(A,[VA]));await f.c.drain();let r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.deepEqual(r.body.positions,[]);assert.equal(r.body.receivedAt,undefined);
  t+=1100;mode='transient';await f.c.interest(gps(A,[VA]));await f.c.drain();r=await f.c.interest(cachedGps());assert.equal(r.body.status,'unavailable');assert.equal(r.body.coverage.retained,undefined);assert.deepEqual(r.body.positions,[]);assert.equal(calls,4);
 }finally{f.c.stop();}
});
