import test from 'node:test';
import assert from 'node:assert/strict';
import { makeStopPredictions, freshStopPredictions } from '../feeds/stop-predictions.mjs';
import { createAggregateRT } from '../feeds/aggregate-rt.mjs';
import gtfs from 'gtfs-realtime-bindings';
const clock=Date.parse('2026-12-24T17:00:00Z');
const iso=t=>new Date(t).toISOString();
const snapshot={line:{iIdLinea:'a'},trips:[{trip:{iIdLineaTrayecto:'v'},arrivals:[{iIdParada:'s'}]}]};
const checked={stopCodes:new Map([['s','s'],['other','other']])};
const e={iIdLineaTrayecto:'v',iIdParada:'s',iIdExpedicionOPR:'op',bReal:true,dtHora:iso(clock+60000),receivedAt:clock-10000};
test('real independent estimates retain only valid route-stop without assigning trips',()=>{
  const results=makeStopPredictions(snapshot,[e,{...e,bReal:false},{...e,iIdParada:'other'},{...e,iIdLineaTrayecto:'wrong'}],checked);
  assert.deepEqual(results,[{routeId:'a',stopId:'s',predictionId:'v:op',shapeId:'v',arrivalTime:iso(clock+60000),receivedAt:iso(clock-10000)}]);
  assert.equal(freshStopPredictions(results,clock,90000)[0].ageSeconds,10);
  assert.equal(freshStopPredictions(results,clock+91000,90000).length,0);
  assert.equal(freshStopPredictions(results,clock-20000,90000).length,0);
  assert.equal(makeStopPredictions(snapshot,[e,{...e,dtHora:iso(clock+120000)}],checked).length,0);
});
test('opt-in prediction snapshot is materialized by same TU lane and generation; no origin calls on read',async()=>{
  let t=clock, calls=0;
  const p={generationId:'gen',expected:['a'],lineGenerations:{a:'ga'}};
  const get=async()=>({directory:'/data/ga',feed:{
    async serve(req,res,kind){
      assert.equal(kind,'trip-updates');
      calls++;
      res.writeHead(200,{'X-Received-At':iso(clock),'X-Coverage':'unknown','X-Observation-Type':'reception'});
      res.end(gtfs.transit_realtime.FeedMessage.encode({header:{gtfsRealtimeVersion:'2.0',incrementality:0,timestamp:clock/1000},entity:[]}).finish());
    },
    cachedStopPredictions:()=>makeStopPredictions(snapshot,[e],checked)
  }});
  const c=createAggregateRT({now:()=>t,getPublishedInputs:async()=>p,getLineFeed:get,predictionsEnabled:true});
  assert.equal((await c.snapshotPredictions()).status,503);
  assert.equal(calls,0);
  await c.collect('trip-updates');
  const r=await c.snapshotPredictions();
  assert.equal(r.status,200);assert.equal(r.body.predictions[0].predictionId,'v:op');
  assert.equal((await c.snapshot('trip-updates')).status,200);
  assert.equal(calls,1);
  p.generationId='new';assert.equal((await c.snapshotPredictions()).status,503);
  p.generationId='gen';t+=91000;assert.equal((await c.snapshotPredictions()).status,503);
  const off=createAggregateRT({now:()=>clock,getPublishedInputs:async()=>p,getLineFeed:get});
  assert.equal((await off.snapshotPredictions()).status,404);
});

test('destination consensus is exact by validated variant and served stop across service dates',()=>{
 const trip=(id,day,stop='s')=>({trip:{iIdExpedicion:id,iIdLineaTrayecto:'v'},serviceDate:day,arrivals:[{iIdParada:stop}]});
 const s={line:{iIdLinea:'a'},trips:[trip('t1','2026-12-24'),trip('t2','2026-12-25'),trip('t3','2026-12-24','other')]};
 const h=new Map([['t1@20261224','VALLADOLID'],['t2@20261225','VALLADOLID'],['t3@20261224','OTHER']]);
 assert.equal(makeStopPredictions(s,[e],{...checked,tripHeadsigns:h})[0].destination,'VALLADOLID');
 h.set('t2@20261225','OTHER');
 assert.equal(makeStopPredictions(s,[e],{...checked,tripHeadsigns:h})[0].destination,undefined);
 h.delete('t2@20261225');
 assert.equal(makeStopPredictions(s,[e],{...checked,tripHeadsigns:h})[0].destination,undefined);
});
test('disabled aggregate TU and predictions cannot collect even if explicitly invoked',async()=>{
 let calls=0;
 const c=createAggregateRT({now:()=>clock,getPublishedInputs:async()=>{calls++;throw Error('must not fetch')},tuEnabled:false,predictionsEnabled:true});
 assert.equal(await c.collect('trip-updates'),false);
 assert.equal((await c.snapshot('trip-updates')).status,404);
 assert.equal((await c.snapshotPredictions()).status,404);
 assert.equal(calls,0);
});
