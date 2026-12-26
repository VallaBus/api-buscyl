import {test} from 'node:test';import assert from 'node:assert/strict';import gtfs from 'gtfs-realtime-bindings';import {createDemandLinker} from '../feeds/demand-linker.mjs';import {id} from '../fixtures/synthetic.mjs';
const codec=gtfs.transit_realtime.FeedMessage;const d='2030-01-01',base=Date.parse(d+'T09:00:00Z');const route=id(1),shapeId=id(11),trip=id(31),op=id(90),cohort={generationId:'g',staticSha256:'a'.repeat(64),expected:[route]};
const stops=[0.01,0.02,0.03].map((x,i)=>({iIdParada:id(21+i),dLat:0,dLong:x}));const times=[60000,180000,300000].map(t=>base+t);const shape=[{dLat:0,dLong:0},...stops];const arrivals=stops.map((s,i)=>({iIdParada:s.iIdParada,iOrden:i,dtHora:new Date(times[i]).toISOString()}));const plan={snapshot:{date:d,line:{iIdLinea:route},stops,trips:[{trip:{iIdExpedicion:trip,iIdLineaTrayecto:shapeId,dtHora:arrivals[0].dtHora,dtHoraLlegada:arrivals[2].dtHora},arrivals,shape}]},checked:{stopCodes:new Map(stops.map(s=>[s.iIdParada,s.iIdParada]))}};
const round=(t,delay,lon)=>[...stops.map((s,i)=>({kind:'stop-predictions',id:s.iIdParada,at:t,data:[{iIdParada:s.iIdParada,iIdLineaTrayecto:shapeId,iIdExpedicionOPR:op,bReal:true,dtHora:new Date(times[i]+delay*1000).toISOString(),iMetros:Math.round((s.dLong-lon)*111194.93)}]})),{kind:'vehicle-positions',id:shapeId,at:t,data:[{sCostado:'bus',dLat:0,dLong:lon}]}];
test('synthetic two independent demanded rounds certify native exact identities; shadow always empty',()=>{let clock=base+100000;const link=createDemandLinker({mode:'publish',now:()=>clock});const first=round(clock,-60,.005);link.observe(cohort,route,plan,first);assert.equal(codec.decode(link.feed(cohort,'trip-updates')).entity.length,0);link.observe(cohort,route,plan,first);assert.equal(link.status().rounds,1);clock=base+130000;const second=round(clock,90,.006);link.observe(cohort,route,plan,[...first.slice(0,3),second[3]]);assert.equal(codec.decode(link.feed(cohort,'trip-updates')).entity.length,0);link.observe(cohort,route,plan,second);const tu=codec.decode(link.feed(cohort,'trip-updates'));const vp=codec.decode(link.feed(cohort,'vehicle-positions'));assert.equal(tu.entity.length,1);assert.equal(tu.entity[0].tripUpdate.trip.tripId,trip+'@20300101');assert.equal(tu.entity[0].tripUpdate.trip.routeId,route);assert.equal(tu.entity[0].tripUpdate.trip.startDate,'20300101');assert.equal(tu.entity[0].tripUpdate.stopTimeUpdate.length,3);assert.equal(vp.entity[0].vehicle.trip.tripId,trip+'@20300101');assert.equal(Object.hasOwn(vp.entity[0].vehicle,'timestamp'),false);clock+=1000;link.invalidate(route,true);assert.equal(codec.decode(link.feed(cohort,'trip-updates')).entity.length,0);const sh=createDemandLinker({mode:'shadow',now:()=>clock});clock=base+100000;sh.observe(cohort,route,plan,first);clock=base+130000;sh.observe(cohort,route,plan,second);assert.equal(sh.status().confirmed,1);assert.equal(codec.decode(sh.feed(cohort,'trip-updates')).entity.length,0);});
test('synthetic one-stop, repeated GPS, stale generation and expiry fail closed',()=>{let clock=base+100000;const link=createDemandLinker({mode:'publish',now:()=>clock});const a=round(clock,-60,.005);link.observe(cohort,route,plan,[a[0],a[3]]);assert.equal(link.status().rounds,0);link.observe(cohort,route,plan,a);clock=base+130000;link.observe(cohort,route,plan,round(clock,90,.005));assert.equal(codec.decode(link.feed(cohort,'vehicle-positions')).entity.length,0);link.reset({...cohort,generationId:'new'});assert.equal(codec.decode(link.feed(cohort,'vehicle-positions')).entity.length,0);});

test('synthetic shared-key failure invalidates all prior proof; contradiction and expired ETA never publish',()=>{let clock=base+100000;const link=createDemandLinker({mode:'publish',now:()=>clock});const first=round(clock,-60,.005);link.observe(cohort,route,plan,first);clock=base+130000;const second=round(clock,90,.006);link.observe(cohort,route,plan,second);assert.equal(codec.decode(link.feed(cohort,'trip-updates')).entity.length,1);
 clock=base+151000;const rows=codec.decode(link.feed(cohort,'trip-updates')).entity[0].tripUpdate.stopTimeUpdate;assert.equal(rows.length,2,'first forecast already elapsed, never treat as actual');
 link.invalidateSource('stop-predictions',stops[0].iIdParada);assert.equal(codec.decode(link.feed(cohort,'trip-updates')).entity.length,0);link.observe(cohort,route,plan,second);assert.equal(codec.decode(link.feed(cohort,'vehicle-positions')).entity.length,0);
 const changed={...second[0],data:second[0].data.map(e=>({...e,iMetros:e.iMetros+20}))};assert.equal(link.sourceChanged(changed.kind,changed.id,changed,second[0]),false);assert.equal(codec.decode(link.feed(cohort,'trip-updates')).entity.length,0);
});

import {createDemandRT} from '../feeds/demand-rt.mjs';
test('synthetic combined demand: native two normal physical rounds, auxiliary cannot certify, cache-only reads enqueue nothing',async()=>{
 for(const scenario of ['normal','auxiliary','wrong_scope']){const aux=scenario==='auxiliary',wrongScope=scenario==='wrong_scope';let clock=base+100000,delta=-60,lon=.005,physical=0;
  const p={...cohort,lineGenerations:{[route]:'linegen'}};
  const demand=createDemandRT({linkMode:'publish',now:()=>clock,batchMs:1000,getPublishedInputs:async()=>p,getLineFeed:async()=>({directory:'/data/linegen',feed:{
   certificationPlan:async()=>plan,interestPlan:async r=>({known:r.kind==='stop-predictions'?r.stopIds:r.shapeIds,active:r.kind==='stop-predictions'?r.stopIds:r.shapeIds,predictions:()=>[]})}}),
   getBudgetStatus:()=>({auxiliary:{remaining:50}}),fetchEstimates:async stop=>{physical++;return {data:round(clock,delta,lon).find(x=>x.id===stop).data,meta:{cache:'refreshed',receivedAt:new Date(clock).toISOString()}};},
   fetchPositions:async()=>{physical++;return {data:{[shapeId]:round(clock,delta,lon).at(-1).data},meta:{cache:'refreshed',receivedAt:new Date(clock).toISOString()}};}});
  const eta=(stopIds,additional={})=>({version:1,kind:'stop-predictions',routeId:route,stopIds,staticSha256:p.staticSha256,...additional});
  const gps=()=>({version:1,kind:'vehicle-positions',routeId:route,shapeIds:[shapeId],staticSha256:p.staticSha256});
  const output=async()=>{let response;await demand.serveLinked({method:'GET',headers:{}},{writeHead:()=>{},end:b=>{response=b;}},'trip-updates',()=>assert.fail('linked failed'));return codec.decode(response).entity;};
  try{await demand.interest(eta(stops.map(s=>s.iIdParada)));await demand.interest(gps());await demand.drain();assert.equal(physical,4);assert.equal((await output()).length,0);
   const before=demand.status();await demand.interest(eta([stops[0].iIdParada],{shapeIds:[shapeId],cacheOnly:true}));assert.deepEqual(demand.status(),before);assert.equal(physical,4);
   clock+=61000;delta=120;lon=.006;
   if(aux){await demand.interest(eta([stops[0].iIdParada],{shapeIds:[shapeId],admissionClass:'auxiliary'}));await demand.interest(eta(stops.slice(1).map(s=>s.iIdParada)));}else await demand.interest(eta(stops.map(s=>s.iIdParada),wrongScope?{shapeIds:[id(999)]}:{}));
   await demand.interest(gps());await demand.drain();assert.equal(physical,8);assert.equal((await output()).length,scenario==='normal'?1:0);assert.equal(physical,8);
  }finally{demand.stop();}
 }
});

test('synthetic late join cannot relabel physical auxiliary transport or broaden an in-flight wrong-shape scope',async()=>{
 for(const scenario of ['auxiliary','wrong_scope']){let clock=base+100000,delta=-60,lon=.005,physical=0,auxCalls=0,gate=null,started,release;
  const p={...cohort,lineGenerations:{[route]:'linegen'}};
  const demand=createDemandRT({linkMode:'publish',now:()=>clock,batchMs:1000,getPublishedInputs:async()=>p,getLineFeed:async()=>({directory:'/data/linegen',feed:{
   certificationPlan:async()=>plan,interestPlan:async r=>({known:r.kind==='stop-predictions'?r.stopIds:r.shapeIds,active:r.kind==='stop-predictions'?r.stopIds:r.shapeIds,predictions:()=>[]})}}),
   getBudgetStatus:()=>({auxiliary:{remaining:50}}),fetchEstimates:async(stop,deadline,admissionClass)=>{physical++;if(admissionClass==='auxiliary')auxCalls++;if(gate&&stop===stops[0].iIdParada){started();await gate;gate=null;}return {data:round(clock,delta,lon).find(x=>x.id===stop).data,meta:{cache:'refreshed',receivedAt:new Date(clock).toISOString()}};},
   fetchPositions:async()=>{physical++;return {data:{[shapeId]:round(clock,delta,lon).at(-1).data},meta:{cache:'refreshed',receivedAt:new Date(clock).toISOString()}};}});
  const eta=(stopIds,additional={})=>({version:1,kind:'stop-predictions',routeId:route,stopIds,staticSha256:p.staticSha256,...additional});
  const gps=()=>({version:1,kind:'vehicle-positions',routeId:route,shapeIds:[shapeId],staticSha256:p.staticSha256});
  const output=async()=>{let response;await demand.serveLinked({method:'GET',headers:{}},{writeHead:()=>{},end:b=>{response=b;}},'trip-updates',()=>assert.fail('linked failed'));return codec.decode(response).entity;};
  try{await demand.interest(eta(stops.map(s=>s.iIdParada)));await demand.interest(gps());await demand.drain();assert.equal(physical,4);assert.equal((await output()).length,0);
   clock+=61000;delta=120;lon=.006;
   const first=stops[0].iIdParada;const inflight=new Promise(r=>started=r);gate=new Promise(r=>release=r);
   await demand.interest(eta([first],scenario==='auxiliary'?{shapeIds:[shapeId],admissionClass:'auxiliary'}:{shapeIds:[id(999)]}));
   await demand.interest(eta(stops.slice(1).map(s=>s.iIdParada)));await demand.interest(gps());
   const draining=demand.drain();await inflight;assert.equal(physical,5);
   const late=await demand.interest(eta([first],{shapeIds:[shapeId]}));assert.equal(late.status,202);
   release();await draining;assert.equal(physical,8);assert.equal(auxCalls,scenario==='auxiliary'?1:0);assert.equal((await output()).length,0,'late normal client cannot create a new linked round or shape scope');
  }finally{if(release)release();demand.stop();}
 }
});
