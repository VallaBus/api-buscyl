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
    const known=ids.filter(i=>req.kind==='stop-predictions'?[S,T,U].includes(i):i===(route===A?VA:VB));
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
