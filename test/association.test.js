import { test } from 'node:test';
import assert from 'node:assert/strict';
import { associate } from '../feeds/line-feed.mjs';
import { id, routes, stops, trips, arrivals } from '../fixtures/synthetic.mjs';

const date='2030-01-01';
const sourceArrivals=arrivals(date);
const third={...sourceArrivals[1],iIdParada:id(23),iOrden:2,dtHora:date+'T10:20:00Z'};
const snapshot={date,trips:[{trip:{...trips(routes[0].iIdLineaTrayecto,date)[0],dtHoraLlegada:third.dtHora},arrivals:[...sourceArrivals,third]}]};
const estimates=snapshot.trips[0].arrivals.map(a=>({iIdParada:a.iIdParada,iIdLineaTrayecto:routes[0].iIdLineaTrayecto,
  iIdExpedicionOPR:id(90),bReal:true,dtHora:a.dtHora}));
test('shadow candidates require independent stops and reject conflicting observations',()=>{
  assert.equal(associate(snapshot,estimates.slice(0,1))[0].status,'insufficient_evidence');
  const conflict={...estimates[0],dtHora:date+'T10:01:00Z'};
  assert.equal(associate(snapshot,[...estimates,conflict])[0].reason,'conflicting_stop_estimates');
  assert.equal(associate(snapshot,estimates)[0].status,'candidate');
});
test('equal candidates remain ambiguous and service dates are preserved',()=>{
  const duplicate={...snapshot.trips[0],serviceDate:'2029-12-31',
    trip:{...snapshot.trips[0].trip,iIdExpedicion:id(99)}};
  assert.equal(associate({...snapshot,trips:[...snapshot.trips,duplicate]},estimates)[0].status,'ambiguous');
  const match=associate({...snapshot,trips:[duplicate]},estimates)[0];
  assert.equal(match.candidates[0].serviceDate,'2029-12-31');
  assert.equal(match.candidates[0].tripId,id(99)+'@20291231');
});

import { matchVehicles } from '../feeds/line-feed.mjs';
import { createInferenceTracker } from '../feeds/inference.mjs';

function spatialRound(now, delay, longitude) {
  const d='1970-01-01',route='r';
  const stops=[0.01,0.02,0.03].map((x,i)=>({iIdParada:String.fromCharCode(97+i),dLat:0,dLong:x}));
  const shape=[{dLat:0,dLong:0},...stops];
  const times=[60000,180000,300000];
  const arrivals=stops.map((s,i)=>({iIdParada:s.iIdParada,iOrden:i,dtHora:new Date(times[i]).toISOString()}));
  const snapshot={date:d,stops,trips:[{trip:{iIdExpedicion:'trip',iIdLineaTrayecto:route,dtHora:new Date(times[0]).toISOString(),dtHoraLlegada:new Date(times[2]).toISOString()},arrivals,shape}]};
  const estimates=stops.map((s,i)=>({iIdParada:s.iIdParada,iIdLineaTrayecto:route,iIdExpedicionOPR:'op',
    bReal:true,dtHora:new Date(times[i]+delay*1000).toISOString(),receivedAt:now,
    iMetros:Math.round((s.dLong-longitude)*111194.93)}));
  const matches=associate(snapshot,estimates);
  matchVehicles(matches,{r:[{sCostado:'bus',dLat:0,dLong:longitude}]},snapshot,400);
  return matches;
}

test('inference needs two changing fresh rounds with spatial evidence',()=>{
  const tracker=createInferenceTracker();
  const first=spatialRound(100000,-60,0.005);
  tracker.observe(first,{now:100000,positionReceivedAt:100000});
  assert.equal(first[0].inference.status,'awaiting_independent_round');
  const repeated=spatialRound(120000,-60,0.005);
  tracker.observe(repeated,{now:120000,positionReceivedAt:120000});
  assert.equal(repeated[0].inference.status,'awaiting_independent_round');
  const next=spatialRound(130000,90,0.006);
  tracker.observe(next,{now:130000,positionReceivedAt:130000});
  assert.equal(next[0].inference.status,'confirmed_in_shadow');
  const stale=spatialRound(160000,100,0.007);
  tracker.observe(stale,{now:160000,positionReceipts:new Map()});
  assert.equal(stale[0].inference.status,'abstained');
});
test('nearby itineraries and competing vehicles do not authorize inference',()=>{
  const now=100000, tracker=createInferenceTracker(), matches=spatialRound(now,0,0.005);
  const duplicate=structuredClone(matches[0].candidates[0]);
  duplicate.tripId='other';duplicate.score=30;
  matches[0].candidates.push(duplicate);
  tracker.observe(matches,{now,positionReceivedAt:now});
  assert.ok(matches[0].inference.reasons.includes('small_margin'));
  const early=spatialRound(now,-120,0.005), late=spatialRound(now,120,0.005);
  assert.equal(early[0].candidates[0].updates[0].delay,-120);
  assert.equal(late[0].candidates[0].updates[0].delay,120);
  const competing=structuredClone(early[0]);competing.key='r:other';competing.candidates[0].tripId='other';
  const both=[early[0],competing];
  tracker.observe(both,{now,positionReceivedAt:now});
  // A vehicle shared by two operational groups is rejected by matchVehicles
  // before the tracker receives a proposal.
  delete both[0].inferredVehicleId;
  tracker.observe(both,{now,positionReceivedAt:now});
  assert.equal(both[0].inference.status,'abstained');
});

test('overnight service and competing spatial proposals abstain',()=>{
  const matches=spatialRound(100000,0,0.005);
  matches[0].candidates[0].serviceDaySafe=false;
  createInferenceTracker().observe(matches,{now:100000,positionReceivedAt:100000});
  assert.ok(matches[0].inference.reasons.includes('service_day_boundary'));
});

test('one spatial vehicle cannot support two operational trips',()=>{
  const now=100000;
  const matches=spatialRound(now,0,0.005);
  const snapshot={date:'2030-01-01',stops:[
    {iIdParada:'a',dLat:0,dLong:0.01},{iIdParada:'b',dLat:0,dLong:0.02}],
    trips:[{trip:{iIdExpedicion:'trip',iIdLineaTrayecto:'r'},
      shape:[{dLat:0,dLong:0},{dLat:0,dLong:0.01},{dLat:0,dLong:0.02}]}]};
  const other=structuredClone(matches[0]);
  delete matches[0].inferredVehicleId; delete other.inferredVehicleId;
  other.key='r:second'; matches.push(other);
  matchVehicles(matches,{r:[{sCostado:'bus',dLat:0,dLong:0.005}]},snapshot,400);
  assert.ok(matches.every(m=>!m.inferredVehicleId));
  createInferenceTracker().observe(matches,{now,positionReceivedAt:now});
  assert.ok(matches.every(m=>m.inference.status==='abstained'));
});
