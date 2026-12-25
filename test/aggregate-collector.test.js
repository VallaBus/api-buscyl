import test from 'node:test';
import assert from 'node:assert/strict';
import gtfs from 'gtfs-realtime-bindings';
import { createAggregateRT } from '../feeds/aggregate-rt.mjs';
const codec=gtfs.transit_realtime.FeedMessage;
const vp='vehicle-positions', tu='trip-updates';
let clock=Date.parse('2026-12-24T12:00:00Z');
function response(res,kind,id,{partial=false,empty=false,at=clock}={}) {
 const entity=empty?[]:[kind===vp?{id,vehicle:{vehicle:{id},position:{latitude:41.5,longitude:-4.6}}}:{id,tripUpdate:{trip:{tripId:`actual-${id}`,routeId:id,startDate:'20261224'}}}];
 res.writeHead(200,{'X-Received-At':new Date(at).toISOString(),'X-Coverage':partial?'partial':'unknown','X-Observation-Type':'reception'});
 res.setAssociations?.(new Map([[id,'record-'+id]]));
 res.end(codec.encode({header:{gtfsRealtimeVersion:'2.0',incrementality:0,timestamp:Math.floor(at/1000)},entity}).finish());
}
function config(){return{generationId:'g-1',expected:['a','b','c'],lineGenerations:{a:'ga',b:'gb',c:'gc'}}}
test('bounded round robin, no collection on client read, stale lines excluded and no fresh source returns 503',async()=>{
 let calls=[];const p=config();
 const collector=createAggregateRT({now:()=>clock,getPublishedInputs:async()=>p,getLineFeed:async id=>({directory:`/test/g${id}`,feed:{serve:async(req,res,kind)=>{calls.push([kind,id]);response(res,kind,id,{empty:true});}}})});
 assert.equal((await collector.snapshot(vp)).status,503); assert.equal(calls.length,0);
 await collector.collect(vp); const one=await collector.snapshot(vp);assert.equal(one.status,200);assert.equal(one.coverage.partial,true);assert.equal(calls.length,1);
 await collector.collect(vp);await collector.collect(vp);const all=await collector.snapshot(vp);assert.equal(all.coverage.partial,false);assert.equal(codec.decode(all.body).entity.length,0);assert.equal(calls.length,3);
 clock+=91000;assert.equal((await collector.snapshot(vp)).status,503);assert.equal(calls.length,3);
});
test('TU cannot block VP, prevents overlapping cycles, retains only compatible generation',async()=>{
 let release;let vpCalls=0,tuCalls=0;const p=config();
 const c=createAggregateRT({now:()=>clock,getPublishedInputs:async()=>p,getLineFeed:async id=>({directory:`/test/g${id}`,feed:{serve:async(req,res,kind)=>{if(kind===tu){tuCalls++;await new Promise(r=>release=r);}else vpCalls++;response(res,kind,id);}}})});
 const t=c.collect(tu);await new Promise(r=>setImmediate(r));assert.equal(tuCalls,1);
 assert.equal(await c.collect(tu),false);await c.collect(vp);assert.equal(vpCalls,1);const v=await c.snapshot(vp);assert.equal(v.status,200);
 release();await t;assert.equal((await c.snapshot(tu)).status,200);
 p.generationId='g-2';assert.equal((await c.snapshot(vp)).status,503);
 p.lineGenerations.a='different';p.expected=['a'];await c.collect(vp);assert.equal((await c.snapshot(vp)).status,503);
});
test('partial per-line source propagates, preserves original trip ID and invalid old receipts rejected',async()=>{
 const p=config();p.expected=['a'];let at=clock;
 const c=createAggregateRT({now:()=>clock,getPublishedInputs:async()=>p,getLineFeed:async id=>({directory:`/test/g${id}`,feed:{isAssociationCurrent:()=>true,serve:async(req,res,kind)=>response(res,kind,id,{partial:true,at})}})});
 await c.collect(vp);await c.collect(tu);const r=await c.snapshot(tu);assert.equal(r.status,200);assert.equal(r.coverage.partial,true);assert.equal(codec.decode(r.body).entity[0].tripUpdate.trip.tripId,'actual-a');
 at-=91000;await c.collect(tu);assert.equal((await c.snapshot(tu)).status,503);
});
test('batch GPS combines fourteen active variants into one bounded request, no ETA calls',async()=>{
 const p={generationId:'g-1',expected:['a','b','c'],lineGenerations:{a:'ga',b:'gb',c:'gc'}}, calls=[];
 const routes={a:Array.from({length:7},(_,i)=>'a'+i),b:Array.from({length:7},(_,i)=>'b'+i),c:[]};
 const c=createAggregateRT({now:()=>clock,getPublishedInputs:async()=>p,
   batchedPositionsFor:async ids=>{calls.push(ids);return {data:Object.fromEntries(ids.map(id=>[id,[]])),meta:{receivedAt:new Date(clock).toISOString(),cache:'refreshed'}}},
   getLineFeed:async id=>({directory:'/data/g'+id,feed:{
     positionPlan:async()=>({lineId:id,activeRoutes:routes[id]}),
     positionOutput:(plan,result)=>({buffer:codec.encode({header:{gtfsRealtimeVersion:'2.0',incrementality:0,timestamp:clock/1000},entity:[]}).finish(),
       headers:{'X-Received-At':result?.meta.receivedAt||new Date(clock).toISOString(),'X-Observation-Type':result?'reception':'schedule-inactive'}}),
     serve:async()=>{throw Error('must not fetch individual lines or ETA');}
   }})
 });
 assert.equal(await c.collect(vp),true);
 assert.equal(calls.length,1);assert.equal(calls[0].length,14);
 assert.equal((await c.snapshot(vp)).coverage.available.length,3);
 assert.equal((await c.snapshot(vp)).coverage.scheduleInactiveLines,1);
 assert.equal(calls.length,1);
});

test('failed collection invalidates both previously materialized lanes',async()=>{
 const p={generationId:'g',expected:['a'],lineGenerations:{a:'ga'}};
 let current=true,fail=false;
 const feed={isAssociationCurrent:()=>current,invalidateAssociations:()=>{current=false;},
  serve:async(req,res,kind)=>{if(fail)throw Error('offline');response(res,kind,'a');}};
 const c=createAggregateRT({now:()=>clock,getPublishedInputs:async()=>p,
   getLineFeed:async()=>({feed,directory:'/test/ga'})});
 await c.collect(vp);await c.collect(tu);
 assert.equal((await c.snapshot(tu)).status,200);
 fail=true;await c.collect(vp);
 assert.equal(current,false);
 assert.equal((await c.snapshot(vp)).status,503);
 assert.equal((await c.snapshot(tu)).status,503);
});
