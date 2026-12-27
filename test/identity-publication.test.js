import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp,writeFile,rm} from 'node:fs/promises';
import {execFileSync} from 'node:child_process';
import {tmpdir} from 'node:os';
import path from 'node:path';
import gtfs from 'gtfs-realtime-bindings';
import {createLineFeed,associate,matchVehicles} from '../feeds/line-feed.mjs';
import {createInferenceTracker} from '../feeds/inference.mjs';
import {project,alignStops} from '../feeds/match-geometry.mjs';
import {reconcileLinkedFeeds} from '../feeds/realtime-merge.mjs';

const codec=gtfs.transit_realtime.FeedMessage;
const date='2030-01-01',base=Date.parse(date+'T10:02:00Z');
const stops=[.02,.03,.04,.05].map((n,i)=>({iIdParada:'s'+i,dLat:40+n,dLong:-3}));
const shape=[{dLat:40,dLong:-3},...stops];
const arrivals=stops.map((s,i)=>({iIdParada:s.iIdParada,iOrden:i,
  dtHora:date+'T'+['10:05:00','10:10:00','10:15:00','10:30:00'][i]+'Z'}));
const trip={iIdExpedicion:'trip',iIdLineaTrayecto:'variant',dtHora:arrivals[0].dtHora,dtHoraLlegada:arrivals[3].dtHoraLlegada||arrivals[3].dtHora};
const snapshot={date,line:{iIdLinea:'line'},stops,trips:[{trip,arrivals,shape}]};
function evidence(at,step=0){
  const lat=40.01+step*.0001;
  const estimates=stops.slice(0,3).map((s,i)=>({iIdParada:s.iIdParada,iIdLineaTrayecto:'variant',
    iIdExpedicionOPR:'opr',bReal:true,dtHora:new Date(Date.parse(arrivals[i].dtHora)+step*1000).toISOString(),
    iMetros:Math.round((s.dLat-lat)*6371000*Math.PI/180),receivedAt:at}));
  return {estimates,positions:{variant:[{sCostado:'bus',dLat:lat,dLong:-3}]}};
}
function matches(e,s=snapshot){
  const m=associate(s,e.estimates);matchVehicles(m,e.positions,s);return m;
}
async function fixture(dir){
  await writeFile(path.join(dir,date+'.json'),JSON.stringify(snapshot));
  const files={
    'routes.txt':'route_id,route_color,route_text_color\nline,112233,FFFFFF\n',
    'trips.txt':'route_id,service_id,trip_id,shape_id\nline,20300101,trip@20300101,variant\n',
    'calendar_dates.txt':'service_id,date,exception_type\n20300101,20300101,1\n',
    'stops.txt':'stop_id,stop_name,stop_lat,stop_lon\n'+stops.map(s=>s.iIdParada+',x,'+s.dLat+',-3').join('\n')+'\n',
    'stop_times.txt':'trip_id,arrival_time,departure_time,stop_id,stop_sequence\n'+stops.map((s,i)=>
      'trip@20300101,11:'+['05','10','15','30'][i]+':00,11:'+['05','10','15','30'][i]+':00,'+s.iIdParada+','+(i+1)).join('\n')+'\n'};
  execFileSync('python3',['-c','import json,sys,zipfile; d=json.load(sys.stdin); z=zipfile.ZipFile(sys.argv[1],"w",zipfile.ZIP_DEFLATED); [z.writestr(k,v) for k,v in d.items()]; z.close()',path.join(dir,'static.zip')],{input:JSON.stringify(files)});
}
test('synthetic known truth: same static identity in decoded TU and VP, shadow abstains',async()=>{
 const dir=await mkdtemp(path.join(tmpdir(),'identity-'));await fixture(dir);
 try{
  for(const mode of ['shadow','publish']){
   let at=base,step=0,etaCalls=0,positionCalls=0;
   const receipt=()=>new Date(at).toISOString();
   const feed=createLineFeed({snapshotDir:dir,staticZip:path.join(dir,'static.zip'),routes:['variant'],
    now:()=>at,inferenceMode:mode,responseCacheMs:1000,
    cached:async(k,t,load)=>load(),
    upstream:async(_,params)=>{etaCalls++;const e=evidence(at,step).estimates.find(x=>x.iIdParada===params.routePointAppId);return {data:e?[e]:[],meta:{cache:'refreshed',receivedAt:receipt()}};},
    positionsFor:async()=>{positionCalls++;return {data:evidence(at,step).positions,meta:{cache:'refreshed',receivedAt:receipt()}};}
   });
   // The VP entry point must not invoke the ETA lane, even before a record exists.
   const vp0=await feed.positionPlan();feed.positionOutput(vp0,{data:evidence(at).positions,meta:{cache:'fresh',receivedAt:receipt()}});
   assert.equal(etaCalls,0);assert.equal(positionCalls,0);
   const first=await feed.current();assert.equal(first.matches[0].inference.status,'awaiting_independent_round');
   at+=20000;step=1;
   const second=await feed.current();assert.equal(second.matches[0].inference.status,'confirmed_in_shadow');
   let bytes;await feed.serve({method:'GET'},{writeHead:s=>assert.equal(s,200),end:b=>bytes=b},'trip-updates');
   const tu=codec.decode(bytes).entity;
   const plan=await feed.positionPlan();const out=feed.positionOutput(plan,{data:evidence(at,step).positions,meta:{cache:'fresh',receivedAt:receipt()}});
   const vp=codec.decode(out.buffer).entity;
   assert.equal(etaCalls,6);assert.equal(positionCalls,2);
   assert.equal(vp.length,1);assert.equal(Object.hasOwn(vp[0].vehicle,'timestamp'),false);
   if(mode==='shadow'){assert.equal(tu.length,0);assert.ok(!vp[0].vehicle.trip.tripId);}
   else{
    assert.equal(tu.length,1);
    const t=tu[0].tripUpdate,v=vp[0].vehicle;
    for(const obj of [t,v]){assert.equal(obj.trip.tripId,'trip@20300101');assert.equal(obj.trip.routeId,'line');assert.equal(obj.trip.startDate,'20300101');assert.equal(obj.vehicle.id,'bus');}
    assert.deepEqual(t.stopTimeUpdate.map(u=>u.stopSequence),[1,2,3,4]);
    assert.deepEqual(t.stopTimeUpdate.map(u=>u.stopId),['s0','s1','s2','s3']);
    assert.equal(t.stopTimeUpdate[3].scheduleRelationship,2);
    assert.equal(Number(t.stopTimeUpdate[0].arrival.delay),1);
    assert.equal(Number(t.stopTimeUpdate[0].arrival.time),Date.parse(arrivals[0].dtHora)/1000+1);
    const wrong=feed.positionOutput(plan,{data:{variant:[{sCostado:'bus',dLat:40.04,dLong:-3}]},meta:{cache:'fresh',receivedAt:receipt()}});
    assert.ok(!codec.decode(wrong.buffer).entity[0].vehicle.trip.tripId);
    console.log('SYNTHETIC decoded positive',JSON.stringify({trip:t.trip.tripId,route:t.trip.routeId,vehicle:t.vehicle.id,stopSequences:t.stopTimeUpdate.map(u=>u.stopSequence),etaCalls,positionCalls}));
   }
  }
 }finally{await rm(dir,{recursive:true,force:true});}
});
test('negative evidence never becomes a link',()=>{
 const cases={
  sameGPS: ()=>{},changedGPSOldETA:e=>{e.estimates.forEach((x,i)=>x.dtHora=arrivals[i].dtHora);},
  negativeDistance:e=>{e.estimates[0].iMetros=-1;},
  foreignGPS:e=>{e.positions={foreign:e.positions.variant};},
  malformedGPS:e=>{e.positions.variant[0].dLat=NaN;},
  outOfOrder:e=>{e.estimates[1].iMetros=1;},
  conflictingStop:e=>{e.estimates.push({...e.estimates[0],iMetros:1});},
  missingGPS:e=>{e.positions={};},
  duplicateVehicles:e=>{e.positions.variant.push({...e.positions.variant[0],sCostado:'other'});},
  holdout:e=>{e.estimates[2].dtHora=new Date(Date.parse(e.estimates[2].dtHora)+400000).toISOString();}
 };
 for(const [name,mutate] of Object.entries(cases)){
  const tracker=createInferenceTracker(),a=matches(evidence(base));
  tracker.observe(a,{now:base,positionReceivedAt:base,generation:'g'});
  const e=evidence(base+20000,name==='sameGPS'?0:1);mutate(e);
  const b=matches(e);tracker.observe(b,{now:base+20000,positionReceivedAt:base+20000,generation:'g'});
  assert.ok(b.every(m=>m.inference.status!=='confirmed_in_shadow'),name);
 }
 for(const [now,receipt,generation] of [[base+100000,base,'g'],[base,base+1,'g'],[base+20000,base-20000,'g'],[base+20000,base+20000,'other']]){
  const t=createInferenceTracker();t.observe(matches(evidence(base)),{now:base,positionReceivedAt:base,generation:'g'});
  const b=matches(evidence(now,1));t.observe(b,{now,positionReceivedAt:receipt,generation});
  assert.notEqual(b[0].inference.status,'confirmed_in_shadow');
 }
 const duplicate=structuredClone(snapshot.trips[0]);duplicate.trip.iIdExpedicion='next';
 const ambiguous=associate({...snapshot,trips:[...snapshot.trips,duplicate]},evidence(base).estimates);
 assert.equal(ambiguous[0].status,'ambiguous');
 const shared=matches(evidence(base));const other=structuredClone(shared[0]);other.operationalTripId='other';other.key='other';
 const tr=createInferenceTracker();tr.observe([...shared,other],{now:base,positionReceivedAt:base});
 assert.ok(shared[0].inference.reasons.includes('shared_trip_candidate'));
});
test('circular occurrences, self intersections, missing geometry and midnight fail safely',()=>{
 const loop=[{dLat:0,dLong:0},{dLat:0,dLong:.01},{dLat:.01,dLong:.01},{dLat:0,dLong:0}];
 assert.equal(project(loop[0],loop).length,2);
 const t={arrivals:[{iIdParada:'a',iOrden:0},{iIdParada:'b',iOrden:1},{iIdParada:'a',iOrden:2}],shape:loop};
 const aligned=alignStops(t,new Map([['a',loop[0]],['b',loop[1]]]));
 assert.equal(aligned.paths.length,1);
 assert.equal(alignStops({...t,shape:[]},new Map()).paths.length,0);
 const overnight=structuredClone(snapshot);overnight.trips[0].trip.dtHoraLlegada='2030-01-02T00:01:00Z';
 const m=matches(evidence(base),overnight);assert.equal(m[0].candidates[0].serviceDaySafe,false);
});
test('aggregate race and global duplicate identities remove linked records',()=>{
 const enc=entity=>codec.encode({header:{gtfsRealtimeVersion:'2.0'},entity}).finish();
 const trip={tripId:'t',routeId:'line',startDate:'20300101'},vehicle={id:'bus'};
 const vp={id:'v',vehicle:{trip,vehicle,position:{latitude:40,longitude:-3}}};
 const tu={id:'t',tripUpdate:{trip,vehicle}};
 const run=s=>reconcileLinkedFeeds(s.map(x=>({...x,associations:x.associations??new Map([['v','record'],['t','record'],['other','record']]),isAssociationCurrent:x.isAssociationCurrent??(()=>true)})),{decode:b=>codec.decode(b),encode:f=>codec.encode(f).finish()});
 const a=run([{lineId:'line',buffer:enc([vp])},{lineId:'line',buffer:enc([tu])}]);
 assert.equal(codec.decode(a[0].buffer).entity[0].vehicle.trip.tripId,'t');
 const race=run([{lineId:'line',buffer:enc([vp])},{lineId:'line',buffer:enc([])}]);
 assert.ok(!codec.decode(race[0].buffer).entity[0].vehicle.trip.tripId);
 const conflict={id:'other',tripUpdate:{trip:{...trip,tripId:'other'},vehicle}};
 const bad=run([{lineId:'line',buffer:enc([vp])},{lineId:'line',buffer:enc([tu,conflict])}]);
 assert.ok(!codec.decode(bad[0].buffer).entity[0].vehicle.trip.tripId);
 assert.equal(codec.decode(bad[1].buffer).entity.length,0);
});
test('headway, late prior/early next, timestamp skew and expired evidence',()=>{
 for(const shift of [-120,120]){
  const other=structuredClone(snapshot.trips[0]);other.trip.iIdExpedicion='competitor';
  for(const a of other.arrivals)a.dtHora=new Date(Date.parse(a.dtHora)+shift*1000).toISOString();
  other.trip.dtHora=other.arrivals[0].dtHora;other.trip.dtHoraLlegada=other.arrivals.at(-1).dtHora;
  const e=evidence(base);for(const x of e.estimates)x.dtHora=new Date(Date.parse(x.dtHora)+shift*500).toISOString();
  const m=associate({...snapshot,trips:[...snapshot.trips,other]},e.estimates);
  assert.equal(m[0].status,'ambiguous','both headway hypotheses remain competitive');
 }
 for(const change of [e=>e.estimates[0].receivedAt=base-91000,
   e=>e.estimates[0].receivedAt=base+1,e=>e.estimates[0].receivedAt=base-31000]){
  const e=evidence(base);change(e);const m=matches(e);
  createInferenceTracker().observe(m,{now:base,positionReceivedAt:base,generation:'g'});
  assert.ok(m[0].inference.reasons.includes('stale_or_unsynchronised_receipts'));
 }
 const e=evidence(base);e.estimates.push({...e.estimates[0]});
 assert.equal(associate(snapshot,e.estimates)[0].distinctStops,3,'repeat query is not independent');
});
test('partial upstream and dated crosswalk never infer a vehicle from an OPR',async()=>{
 const dir=await mkdtemp(path.join(tmpdir(),'identity-crosswalk-'));await fixture(dir);
 try{
  for(const [dateScope,partial,expected] of [[date,false,1],['2030-01-02',false,0],[date,true,0]]){
   const f=createLineFeed({snapshotDir:dir,staticZip:path.join(dir,'static.zip'),routes:['variant'],now:()=>base,
    inferenceMode:'shadow',verifiedLinks:[{date:dateScope,routeId:'variant',operationalId:'opr',
      tripId:'trip@20300101',evidence:'explicit synthetic dated crosswalk'}],
    cached:async(k,t,load)=>load(),upstream:async(_,p)=>{
      if(partial&&p.routePointAppId==='s1')throw Error('offline');
      const e=evidence(base).estimates.find(x=>x.iIdParada===p.routePointAppId);
      return {data:e?[e]:[],meta:{cache:'fresh',receivedAt:new Date(base).toISOString()}};
    },positionsFor:async()=>({data:evidence(base).positions,meta:{cache:'fresh',receivedAt:new Date(base).toISOString()}})});
   await f.current();let body;await f.serve({method:'GET'},{writeHead:()=>{},end:b=>body=b},'trip-updates');
   assert.equal(codec.decode(body).entity.length,expected);
   if(expected)assert.ok(!codec.decode(body).entity[0].tripUpdate.vehicle?.id);
   const p=await f.positionPlan(),out=f.positionOutput(p,{data:evidence(base).positions,meta:{cache:'fresh',receivedAt:new Date(base).toISOString()}});
   assert.ok(!codec.decode(out.buffer).entity[0].vehicle.trip.tripId);
  }
 }finally{await rm(dir,{recursive:true,force:true});}
});

test('held-out time cannot change the fitted winner or promote its runner-up',()=>{
 const e=evidence(base),a=structuredClone(snapshot),b=structuredClone(snapshot.trips[0]);
 for(let i=1;i<3;i++)e.estimates[i].dtHora=new Date(Date.parse(e.estimates[i].dtHora)+i*600000).toISOString();
 const setDelays=(trip,delays)=>{for(let i=0;i<3;i++)
   trip.arrivals[i].dtHora=new Date(Date.parse(e.estimates[i].dtHora)-delays[i]*1000).toISOString();};
 setDelays(a.trips[0],[-100,100,500]);
 setDelays(b,[-400,20,0]);b.trip.iIdExpedicion='runner';
 a.trips.push(b);
 const m=associate(a,e.estimates)[0];
 assert.equal(m.candidates[0].tripId,'trip@20300101');
 assert.equal(m.candidates[0].score,0);
 assert.equal(m.candidates[1].score,190);
 assert.equal(m.candidates[0].holdout.pass,false);
 assert.equal(m.status,'validation_failed');
 matchVehicles([m],e.positions,a);
 assert.equal(m.inferredVehicleId,undefined);
});

test('held-out distance cannot select between otherwise feasible GPS hypotheses',()=>{
 const e=evidence(base);
 e.positions.variant.push({...e.positions.variant[0],sCostado:'other',dLat:e.positions.variant[0].dLat+700/111194.93});
 e.estimates[2].iMetros+=200;
 const m=associate(snapshot,e.estimates);matchVehicles(m,e.positions,snapshot);
 assert.equal(m[0].geometryReason,'ambiguous_position_or_occurrence');
 assert.equal(m[0].inferredVehicleId,undefined);
});

test('common GPS displacement and repeated or expired receipts never authorize a link',()=>{
 const a=evidence(base),b=evidence(base+20000,1);
 for(const e of [a,b])for(const x of e.estimates)x.iMetros+=1500;
 const t=createInferenceTracker();
 for(const [e,at] of [[a,base],[b,base+20000]]){
   const m=associate(snapshot,e.estimates);matchVehicles(m,e.positions,snapshot);
   t.observe(m,{now:at,positionReceivedAt:at});
   assert.notEqual(m[0].inference.status,'confirmed_in_shadow');
 }
 const fresh=matches(evidence(base)),repeat=matches(evidence(base,1));
 const t2=createInferenceTracker();t2.observe(fresh,{now:base,positionReceivedAt:base});
 t2.observe(repeat,{now:base+100000,positionReceivedAt:base});
 assert.equal(repeat[0].inference.status,'abstained');
 assert.equal(Object.hasOwn(repeat[0].positionEvidence,'timestamp'),false);
});

test('record revisions, invalidation, duplicate crosswalks and route-only vehicle claims fail closed',()=>{
 const enc=entity=>codec.encode({header:{gtfsRealtimeVersion:'2.0'},entity}).finish();
 const trip={tripId:'t',routeId:'line',startDate:'20300101'},vehicle={id:'bus'};
 const vp={id:'v',vehicle:{trip,vehicle,position:{latitude:40,longitude:-3}}};
 const tu={id:'t',tripUpdate:{trip,vehicle}};
 const source=(lineId,entities,ids,current=()=>true)=>({lineId,buffer:enc(entities),
   associations:new Map(ids),isAssociationCurrent:current});
 const reconcile=s=>reconcileLinkedFeeds(s,{decode:b=>codec.decode(b),encode:f=>codec.encode(f).finish()}).map(x=>codec.decode(x.buffer).entity);
 const v=source('line',[vp],[['v','old']]),u=source('line',[tu],[['t','new']]);
 let r=reconcile([v,u]);assert.equal(r[0][0].vehicle.trip.tripId,'');assert.equal(r[1].length,0);
 v.associations.set('v','new');v.isAssociationCurrent=()=>false;
 r=reconcile([v,u]);assert.equal(r[0][0].vehicle.trip.tripId,'');assert.equal(r[1].length,0);
 const cross={id:'cross',tripUpdate:{trip}};
 const cross2={id:'cross2',tripUpdate:{trip}};
 r=reconcile([source('line',[cross,cross2],[['cross','r'],['cross2','r']])]);assert.equal(r[0].length,0);
 const other={id:'other',vehicle:{trip:{routeId:'other-line'},vehicle,position:{latitude:40,longitude:-3}}};
 r=reconcile([source('line',[vp],[['v','r']]),source('line',[tu],[['t','r']]),source('other-line',[other],[])]);
 assert.equal(r[0][0].vehicle.trip.tripId,'');assert.equal(r[1].length,0);
});

test('line refresh and failure invalidate previously materialized record IDs',async()=>{
 const dir=await mkdtemp(path.join(tmpdir(),'identity-revision-'));await fixture(dir);
 try{
  let fail=false;
  const f=createLineFeed({snapshotDir:dir,staticZip:path.join(dir,'static.zip'),routes:['variant'],
    now:()=>base,verifiedLinks:[{date,routeId:'variant',operationalId:'opr',tripId:'trip@20300101',evidence:'fixture'}],
    cached:async(k,t,load)=>load(),upstream:async(_,p)=>{
      if(fail&&p.routePointAppId==='s1')throw Error('offline');
      const e=evidence(base).estimates.find(x=>x.iIdParada===p.routePointAppId);
      return {data:e?[e]:[],meta:{cache:'fresh',receivedAt:new Date(base).toISOString()}};
    },positionsFor:async()=>({data:evidence(base).positions,meta:{cache:'fresh',receivedAt:new Date(base).toISOString()}})});
  const first=(await f.current()).matches[0].association.id;assert.equal(f.isAssociationCurrent(first),true);
  const second=(await f.current()).matches[0].association.id;assert.notEqual(first,second);
  assert.equal(f.isAssociationCurrent(first),false);assert.equal(f.isAssociationCurrent(second),true);
  fail=true;await f.current();assert.equal(f.isAssociationCurrent(second),false);
  let body;await f.serve({method:'GET'},{writeHead:()=>{},end:b=>body=b},'trip-updates');
  assert.equal(codec.decode(body).entity.length,0);
 }finally{await rm(dir,{recursive:true,force:true});}
});

test('fresh receipts cannot revive an expired independent baseline',()=>{
 const t=createInferenceTracker(),a=matches(evidence(base)),b=matches(evidence(base+100000,1));
 t.observe(a,{now:base,positionReceivedAt:base});
 t.observe(b,{now:base+100000,positionReceivedAt:base+100000});
 assert.equal(b[0].inference.status,'awaiting_independent_round');
 assert.ok(b[0].inference.reasons.includes('expired_baseline'));
});

test('VP keeps the compatible projection of a multi-projection shape',async()=>{
 const dir=await mkdtemp(path.join(tmpdir(),'identity-projection-'));await fixture(dir);
 try{
  const s=structuredClone(snapshot);
  const shape=[{dLat:40.0101,dLong:-3.02},{dLat:40.0101,dLong:-3},
    {dLat:40.0101,dLong:-3.02},{dLat:40,dLong:-3},...stops];
  s.trips[0].shape=shape;await writeFile(path.join(dir,date+'.json'),JSON.stringify(s));
  let at=base,step=0;
  const f=createLineFeed({snapshotDir:dir,staticZip:path.join(dir,'static.zip'),routes:['variant'],
   now:()=>at,inferenceMode:'publish',cached:async(k,t,load)=>load(),
   upstream:async(_,p)=>{const e=evidence(at,step).estimates.find(x=>x.iIdParada===p.routePointAppId);
     return {data:e?[e]:[],meta:{cache:'fresh',receivedAt:new Date(at).toISOString()}};},
   positionsFor:async()=>({data:evidence(at,step).positions,meta:{cache:'fresh',receivedAt:new Date(at).toISOString()}})});
  await f.current();at+=20000;step=1;const state=await f.current();
  assert.equal(state.matches[0].inference.status,'confirmed_in_shadow');
  const v=evidence(at,step).positions.variant[0];assert.ok(project(v,shape).length>1);
  const out=f.positionOutput(await f.positionPlan(),{data:{variant:[v]},meta:{cache:'fresh',receivedAt:new Date(at).toISOString()}});
  assert.equal(codec.decode(out.buffer).entity[0].vehicle.trip.tripId,'trip@20300101');
  assert.equal(out.associations.size,1);
 }finally{await rm(dir,{recursive:true,force:true});}
});
