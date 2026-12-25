import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm, readlink, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import gtfs from 'gtfs-realtime-bindings';
import { createService } from '../fixtures/mock-service.mjs';
import { createLineFeed, selectEstimationStops } from '../feeds/line-feed.mjs';
import { id, lines, routes, stops, operator, shape, trips, arrivals } from '../fixtures/synthetic.mjs';

const run = (args, env) => new Promise((resolve,reject)=>{
  const child=spawn('python3',[fileURLToPath(new URL('../feeds/line-scheduler.py',import.meta.url)),...args],{env});
  let error='';child.stderr.on('data',x=>error+=x);
  child.on('error',reject);child.on('close',code=>resolve({code,error}));
});
test('real-time sampling bounds many routes, deduplicates shared stops, and skips no-service windows',()=>{
  const base=Date.parse('2026-12-24T10:00:00Z'), ids=Array.from({length:17},(_,i)=>id(100+i));
  const shared=id(500), snapshot={trips:ids.map((route,i)=>({trip:{iIdLineaTrayecto:route,
    dtHora:new Date(base-300000).toISOString(),dtHoraLlegada:new Date(base+900000).toISOString()},
    arrivals:[{iIdParada:shared,iOrden:0,dtHora:new Date(base-60000).toISOString()},
      {iIdParada:id(600+i),iOrden:1,dtHora:new Date(base+300000).toISOString()},
      {iIdParada:id(700+i),iOrden:2,dtHora:new Date(base+600000).toISOString()}]}))};
  const sampled=selectEstimationStops(snapshot,ids,base,{maxStopsPerRoute:4,maxStopsTotal:36});
  assert.equal(sampled.activeRoutes.length,17);
  assert.ok(sampled.stopIds.length<=36);
  assert.ok(sampled.stopIds.includes(shared));
  assert.equal(sampled.stopIds.filter(x=>x===shared).length,1);
  const inactive=selectEstimationStops(snapshot,ids,base+7200000,{maxStopsPerRoute:4,maxStopsTotal:36});
  assert.deepEqual(inactive,{stopIds:[],activeRoutes:[]});
});

test('multi-line generation, static and RT feeds, empty results and failures',async()=>{
  const directory=await mkdtemp(path.join(tmpdir(),'transit-feed-'));
  let mode='normal', offset=0, estimateCalls=0;
  const testNow=()=>Date.parse(new Intl.DateTimeFormat('en-CA',{timeZone:'Europe/Madrid',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date())+'T10:05:00Z')+offset;
  const today=new Intl.DateTimeFormat('en-CA',{timeZone:'Europe/Madrid',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date());
  const reply=(data,status=200)=>({ok:status===200,status,headers:new Headers(status===429?{'retry-after':'60'}:{}),json:async()=>data});
  const fetchFn=async url=>{
    const u=new URL(url), resource=u.pathname.split('/api/').at(-1);
    if(mode==='limited')return reply({},429);
    if(mode==='failed')throw Error('offline');
    if(resource==='topology/lines')return reply(lines);
    if(resource==='topology/routes')return reply(routes);
    if(resource==='topology/stops')return reply(stops);
    if(resource==='cartography/operators')return reply([operator]);
    if(resource==='cartography/routeCoordinates')return reply(shape);
    if(resource==='timetable/trips')return reply(trips(u.searchParams.get('routeAppId'),u.searchParams.get('date')));
    if(resource==='timetable/theoreticalarrivaltimes')return reply(arrivals(u.searchParams.get('date')));
    if(resource==='estimations'){
      estimateCalls++;
      if(mode==='estimate-failed')throw Error('estimate endpoint offline');
      if(mode==='empty')return reply([]);
      const stop=stops.findIndex(s=>s.iIdParada===u.searchParams.get('routePointAppId'));
      return reply([1,2].map(n=>({iIdParada:stops[stop].iIdParada,iIdLineaTrayecto:id(10+n),
        iIdExpedicionOPR:id(30+n),bReal:true,dtHora:arrivals(today)[stop].dtHora})));
    }
    if(resource==='vehiclestatus/vehiclepositions'){
      if(mode==='empty')return reply({});
      return reply(Object.fromEntries(routes.map(r=>[r.iIdLineaTrayecto,[{sCostado:'TEST-'+r.iIdLinea,dLat:40.015,dLong:-3}]])));
    }
    throw Error(resource);
  };
  const previous=process.env.LINE_DATA_DIR,previousMode=process.env.LINE_AGGREGATE_RT_MODE; process.env.LINE_DATA_DIR=directory;process.env.LINE_AGGREGATE_RT_MODE='periodic';
  const verifiedLinks=[1,2].map(n=>({date:today,routeId:id(10+n),operationalId:id(30+n),
    tripId:id(30+n)+'@'+today.replaceAll('-',''),evidence:'synthetic verified crosswalk'}));
  const app=createService({fetchFn,verifiedLinks,now:testNow,ttl:{static:0,schedule:0,realtime:0},staleMs:0});
  await new Promise((r,j)=>{app.once('error',j);app.listen(0,'127.0.0.1',r);});
  if(previous===undefined)delete process.env.LINE_DATA_DIR;else process.env.LINE_DATA_DIR=previous;
  const base='http://127.0.0.1:'+app.address().port;
  const env={PATH:process.env.PATH,HOME:process.env.HOME,LINE_DATA_DIR:directory,LINE_SOURCE_URL:base,
    LINE_UPDATE_DAYS:'1',LINE_AGGREGATE_ENABLED:'true',LINE_LIST_JSON:JSON.stringify(lines.map(l=>({lineId:l.iIdLinea,operatorId:'TEST'})))};
  try{
    const generated=await run(['--once'],env);assert.equal(generated.code,0,generated.error);
    // Exercise real ZIP/date validation under 100 simultaneous cold HTTP
    // interests, not only the isolated mocked demand queue.
    const saveEnv={...process.env};let demandManifestReads=0,demandOriginCalls=0,sourceReads=new Map();
    Object.assign(process.env,{LINE_DATA_DIR:directory,LINE_LIST_JSON:env.LINE_LIST_JSON,
      LINE_AGGREGATE_ENABLED:'true',LINE_AGGREGATE_RT_ENABLED:'true',LINE_AGGREGATE_RT_MODE:'demand'});
    const demandApp=createService({now:testNow,fetchFn:async(...a)=>{demandOriginCalls++;return fetchFn(...a);},
      readLineManifest:async(...a)=>{demandManifestReads++;return readFile(...a);},
      readSnapshotFile:async(...a)=>{sourceReads.set(path.basename(a[0]),(sourceReads.get(path.basename(a[0]))||0)+1);return readFile(...a);}});
    process.env.LINE_AGGREGATE_RT_ENABLED='false';
    const disabledApp=createService({now:testNow,fetchFn:async()=>{demandOriginCalls++;throw Error('disabled must not call origin');}});
    for(const k of Object.keys(process.env))if(!(k in saveEnv))delete process.env[k];Object.assign(process.env,saveEnv);
    await new Promise(r=>demandApp.listen(0,'127.0.0.1',r));await new Promise(r=>disabledApp.listen(0,'127.0.0.1',r));
    try{
      const demandBase='http://127.0.0.1:'+demandApp.address().port, disabledBase='http://127.0.0.1:'+disabledApp.address().port;
      const linePath='/v1/gtfs/lines/'+lines[0].iIdLinea+'/';
      assert.equal((await fetch(disabledBase+linePath+'vehicle-positions')).status,404);
      assert.equal((await fetch(disabledBase+linePath+'trip-updates')).status,404);
      assert.equal((await fetch(disabledBase+linePath+'gtfs-static.zip')).status,200);
      assert.equal(demandOriginCalls,0);
      // Aggregate verifier resolves configuredIds dynamically; keep the same
      // validated catalogue environment while exercising this test.
      Object.assign(process.env,{LINE_DATA_DIR:directory,LINE_LIST_JSON:env.LINE_LIST_JSON});
      const interest={version:1,kind:'stop-predictions',routeId:lines[0].iIdLinea,stopIds:[stops[0].iIdParada]};
      const responses=await Promise.all(Array.from({length:100},()=>fetch(demandBase+'/v1/realtime/interest',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(interest)})));
      assert.ok(responses.every(r=>[200,202].includes(r.status)));
      for(const r of responses)await r.json();
      // One demand queue dispatch after the debounce; no repeated physical fetch
      // despite a hundred concurrent cold plan lookups.
      await new Promise(r=>setTimeout(r,350));
      assert.equal(demandOriginCalls,1);assert.equal(demandManifestReads,1);
      assert.equal(sourceReads.get('gtfs-static.zip'),1);assert.equal(sourceReads.get(today+'.json'),1);
      const pred=await fetch(demandBase+'/v1/gtfs/aggregate/stop-predictions');assert.equal(pred.status,200);
      assert.equal((await fetch(demandBase+linePath+'vehicle-positions')).status,503);
      assert.equal(demandOriginCalls,1);
    }finally{
      for(const k of Object.keys(process.env))if(!(k in saveEnv))delete process.env[k];Object.assign(process.env,saveEnv);
      demandApp.closeAllConnections();disabledApp.closeAllConnections();
      await Promise.all([new Promise(r=>demandApp.close(r)),new Promise(r=>disabledApp.close(r))]);
    }

    for(const l of lines){
      const prefix=base+'/gtfs/lines/'+l.iIdLinea+'/';
      const alias=await fetch(prefix.replace('/gtfs/lines/','/experimental/lines/')+'gtfs-static.zip');assert.equal(alias.status,200);
      const zip=await fetch(prefix+'gtfs-static.zip');assert.equal(zip.status,200);
      assert.equal(Buffer.from(await zip.arrayBuffer()).subarray(0,2).toString(),'PK');
      for(const endpoint of ['trip-updates','vehicle-positions']){
        const res=await fetch(prefix+endpoint);assert.equal(res.status,200);
        const feed=gtfs.transit_realtime.FeedMessage.decode(new Uint8Array(await res.arrayBuffer()));
        assert.equal(feed.entity.length,1);
        if(endpoint==='vehicle-positions'){assert.equal(Object.hasOwn(feed.entity[0].vehicle,'timestamp'),false);assert.equal(feed.entity[0].vehicle.trip.routeId,l.iIdLinea,'known source route is safe without inventing a trip_id');}
      }
    }
    // Exercise automatic inference against the generated static feed, with no crosswalk.
    for (const inferenceMode of ['shadow','publish']) {
      let clock=Date.parse(today+"T10:05:00Z"), round=0;
      const receipt=()=>new Date(clock).toISOString();
      const lat=()=>40.01 + round*0.0001;
      const feed=createLineFeed({
        now:()=>clock, inferenceMode, routes:[id(11)],
        snapshotDir:path.join(directory,lines[0].iIdLinea,'current'),
        staticZip:path.join(directory,lines[0].iIdLinea,'current','gtfs-static.zip'),
        cached:async (_key,_type,load)=>({data:await load(),meta:{cache:'refreshed',receivedAt:receipt()}}),
        upstream:async (_resource,params)=>{
          const i=stops.findIndex(s=>s.iIdParada===params.routePointAppId);
          return [{iIdParada:stops[i].iIdParada,iIdLineaTrayecto:id(11),iIdExpedicionOPR:id(90),
            bReal:true,dtHora:new Date(Date.parse(arrivals(today)[i].dtHora)+round*30000).toISOString(),
            iMetros:Math.round(Math.max(0,stops[i].dLat-lat())*111194.93)}];
        },
        positionsFor:async()=>({data:{[id(11)]:[{sCostado:'synthetic-bus',dLat:lat(),dLong:-3}]},
          meta:{cache:'refreshed',receivedAt:receipt()}})
      });
      assert.deepEqual(feed.cachedStopPredictions(),[]);
      const first=await feed.current();
      assert.equal(first.stopCount,2,'only the two scheduled stops are sampled');
      assert.equal(first.matches[0].inference.status,'abstained','two stops cannot provide a holdout');
      clock+=20000;round++;
      const second=await feed.current();
      assert.equal(feed.cachedStopPredictions().length,2);
      assert.ok(feed.cachedStopPredictions().every(p=>p.routeId===lines[0].iIdLinea&&!Object.hasOwn(p,'tripId')));
      assert.equal(second.matches[0].inference.status,'abstained','two stops remain insufficient');
      assert.equal(second.matches[0].status,'insufficient_evidence');
      let body;
      await feed.serve({method:'GET'},{writeHead:status=>assert.equal(status,200),end:b=>body=b},'trip-updates');
      const decoded=gtfs.transit_realtime.FeedMessage.decode(body);
      assert.equal(decoded.entity.length,0);

    }
    // Without an independently verified crosswalk, estimates remain diagnostic only.
    process.env.LINE_DATA_DIR=directory;
    const unlinked=createService({fetchFn,verifiedLinks:[],now:testNow,ttl:{static:0,schedule:0,realtime:0}});
    if(previous===undefined)delete process.env.LINE_DATA_DIR;else process.env.LINE_DATA_DIR=previous;
    await new Promise((r,j)=>{unlinked.once('error',j);unlinked.listen(0,'127.0.0.1',r);});
    try {
      const url='http://127.0.0.1:'+unlinked.address().port+'/gtfs/lines/'+lines[0].iIdLinea+'/';
      estimateCalls=0;
      const positions=await fetch(url+'vehicle-positions');
      assert.equal(positions.status,200);assert.equal(estimateCalls,0,'position endpoint is independent of estimate requests');
      const updates=await fetch(url+'trip-updates');
      assert.equal(gtfs.transit_realtime.FeedMessage.decode(new Uint8Array(await updates.arrayBuffer())).entity.length,0);
      const diagnostic=await fetch(url+'diagnostics').then(r=>r.json());
      assert.equal(diagnostic.coverage,'unknown');assert.equal(diagnostic.tripUpdatesPublished,0);
      assert.ok(diagnostic.stops.some(s=>s.estimates?.length));
      assert.ok(diagnostic.matches.some(m=>m.status==='insufficient_evidence'));
      mode='estimate-failed'; offset+=16000;
      assert.equal((await fetch(url+'trip-updates')).status,503);
      estimateCalls=0;
      assert.equal((await fetch(url+'vehicle-positions')).status,200);
      assert.equal(estimateCalls,0); mode='normal';
    } finally {unlinked.closeAllConnections();await new Promise(r=>unlinked.close(r));}
    // Outside all scheduled service windows, neither estimates nor positions are requested.
    let idleEstimates=0,idlePositions=0;
    const idle=createLineFeed({now:()=>Date.parse(today+'T22:00:00Z'),routes:[id(11),id(12)],
      snapshotDir:path.join(directory,lines[0].iIdLinea,'current'),
      staticZip:path.join(directory,lines[0].iIdLinea,'current','gtfs-static.zip'),
      cached:async (_key,_type,load)=>({data:await load(),meta:{cache:'refreshed',receivedAt:new Date(Date.parse(today+'T22:00:00Z')).toISOString()}}),
      upstream:async()=>{idleEstimates++;return {data:[],meta:{cache:'refreshed',receivedAt:new Date().toISOString()}};},
      positionsFor:async()=>{idlePositions++;return {data:{},meta:{cache:'refreshed',receivedAt:new Date().toISOString()}};}});
    const idleState=await idle.current(); assert.equal(idleState.stopCount,0); assert.equal(idleState.activeRouteCount,0);
    let idleBody;
    await idle.serve({method:'GET'},{writeHead:status=>assert.equal(status,200),end:b=>idleBody=b},'vehicle-positions');
    assert.equal(gtfs.transit_realtime.FeedMessage.decode(idleBody).entity.length,0);
    assert.equal(idleEstimates,0);assert.equal(idlePositions,0);
    const prefix=base+'/gtfs/lines/'+lines[0].iIdLinea+'/';
    mode='empty';offset+=100000;
    for(const endpoint of ['trip-updates','vehicle-positions']){
      const res=await fetch(prefix+endpoint);assert.equal(res.status,200);
      assert.equal(gtfs.transit_realtime.FeedMessage.decode(new Uint8Array(await res.arrayBuffer())).entity.length,0);
    }
    mode='failed';offset+=16000;
    for(const endpoint of ['trip-updates','vehicle-positions'])assert.equal((await fetch(prefix+endpoint)).status,503);
    const pointer=path.join(directory,lines[0].iIdLinea,'current');
    const before=await readlink(pointer);
    mode='limited';
    const failed=await run(['--once','--force'],env);assert.notEqual(failed.code,0);
    assert.equal(await readlink(pointer),before);
    assert.ok(JSON.parse(await readFile(path.join(directory,'.origin-cooldown.json'))).until>Date.now()/1000);
  }finally{if(previousMode===undefined)delete process.env.LINE_AGGREGATE_RT_MODE;else process.env.LINE_AGGREGATE_RT_MODE=previousMode;app.closeAllConnections();await new Promise(r=>app.close(r));await rm(directory,{recursive:true,force:true});}
});
