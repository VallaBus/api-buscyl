import { readFile } from 'node:fs/promises';
import path from 'node:path';
import gtfs from 'gtfs-realtime-bindings';
import { mergeRealtimeFeeds, reconcileLinkedFeeds } from './realtime-merge.mjs';
import { createAggregateVerifier } from './aggregate-serve.mjs';
import { freshStopPredictions } from './stop-predictions.mjs';
const kinds=['vehicle-positions','trip-updates'];
const codec=gtfs.transit_realtime.FeedMessage;
const json=async file=>JSON.parse(await readFile(file,'utf8'));

// Snapshot the *published* aggregate identity. Never associate RT from a new
// per-line generation with the previous aggregate's static IDs.
export async function publishedInputs(lineDataDir,verifier=createAggregateVerifier({lineDataDir})){
  const v=await verifier.current();
  if(!v.operational)throw Error(v.status==='not_yet_valid'?'aggregate_not_yet_valid':'aggregate_expired');
  return {generationId:v.generationId,staticSha256:v.manifest.sha256,expected:v.expected,lineGenerations:v.manifest.inputs.lineGenerations};
}

// Use the very same per-line materializer and shared origin caches as direct
// endpoints. This is an in-memory response sink, not HTTP loopback.
export async function materialize(feed, kind) {
  let status, headers, body, associations=new Map();
  const res={writeHead(code,h={}){status=code;headers=h;},end(bytes){body=bytes;},setAssociations(m){associations=m;}};
  await feed.serve({method:'GET'},res,kind);
  if(status!==200 || !body) throw Error('line_feed_unavailable');
  const at=Date.parse(headers?.['X-Received-At']);
  if(!Number.isFinite(at)) throw Error('line_receipt_unavailable');
  // Decode now so broken buffers are not retained. Timestamp of the source feed
  // is a publication time, *not* a vehicle measurement time.
  codec.decode(body);
  return {buffer:Buffer.from(body),at,associations,isAssociationCurrent:feed.isAssociationCurrent,
    invalidateAssociations:feed.invalidateAssociations,partial:headers?.['X-Coverage']==='partial', observationType:headers?.['X-Observation-Type']};
}

export function createAggregateRT({getPublishedInputs, getLineFeed, now=Date.now,
  vpIntervalMs=5000, tuIntervalMs=30000, vpBatch=1, tuBatch=1, maxAgeMs=90000, predictionsEnabled=false, batchedPositionsFor=null, vpEnabled=true, tuEnabled=true}={}) {
  if(!Number.isInteger(maxAgeMs)||maxAgeMs<1000||maxAgeMs>90000||
      !Number.isInteger(vpIntervalMs)||vpIntervalMs<5000||vpIntervalMs>90000||
      !Number.isInteger(tuIntervalMs)||tuIntervalMs<15000||tuIntervalMs>300000||
      !Number.isInteger(vpBatch)||vpBatch<1||vpBatch>4||!Number.isInteger(tuBatch)||tuBatch<1||tuBatch>2)
    throw Error('unsafe_aggregate_realtime_limits');
  const lanes=Object.fromEntries(kinds.map(kind=>[kind,{entries:new Map(), cursor:0, busy:false, timer:null}]));
  const laneEnabled=kind=>kind==='vehicle-positions'?vpEnabled:tuEnabled;
  let enabled=false;
  function invalidateLine(lineId,feed) {
    feed?.invalidateAssociations?.();
    for(const lane of Object.values(lanes)){
      const entry=lane.entries.get(lineId);
      entry?.invalidateAssociations?.();lane.entries.delete(lineId);
    }
  }
  const cfg=(kind)=>kind==='vehicle-positions'?{interval:batchedPositionsFor?Math.max(30000,vpIntervalMs):vpIntervalMs,batch:vpBatch}:{interval:tuIntervalMs,batch:tuBatch};
  async function collectPositionBatches(p,lane) {
    // At most four 16-variant upstream requests per >=30 s VP cycle.
    // The existing per-route cache also avoids redundant calls overlapping TU.
    const plans=[];
    for(const lineId of p.expected) {
      try {
        const {feed,directory}=await getLineFeed(lineId);
        if(path.basename(directory)!==p.lineGenerations[lineId]) {invalidateLine(lineId,feed);continue;}
        const plan=await feed.positionPlan();
        if(plan.lineId!==lineId) throw Error('incorrect_position_plan');
        plans.push({lineId,feed,plan});
      } catch {invalidateLine(lineId);}
    }
    const ids=[...new Set(plans.flatMap(x=>x.plan.activeRoutes))];
    if(ids.length>64) {lane.entries.clear();lane.reason='active_variant_scope_exceeds_limit';return false;}
    lane.reason=null;
    const received=new Map();
    for(let i=0;i<ids.length;i+=16) {
      const chunk=ids.slice(i,i+16);
      try {
        const result=await batchedPositionsFor(chunk);
        const at=Date.parse(result.meta.receivedAt);
        if(!Number.isFinite(at)||at>now()||now()-at>maxAgeMs||result.meta.cache==='stale')continue;
        for(const id of chunk) if(Array.isArray(result.data?.[id])) received.set(id,{data:result.data[id],at});
      } catch {} // No retries or stale data in this bounded cycle.
    }
    for(const {lineId,feed,plan} of plans) {
      try {
        if(plan.activeRoutes.some(id=>!received.has(id))) {invalidateLine(lineId,feed);continue;}
        const values=plan.activeRoutes.map(id=>[id,received.get(id)]);
        const result=values.length?{data:Object.fromEntries(values.map(([id,item])=>[id,item.data])),meta:{
          receivedAt:new Date(Math.min(...values.map(([,item])=>item.at))).toISOString(),cache:'fresh'
        }}:null;
        const {buffer,headers,associations}=feed.positionOutput(plan,result),at=Date.parse(headers['X-Received-At']);
        codec.decode(buffer);
        if(!Number.isFinite(at)||at>now()||now()-at>maxAgeMs) throw Error('invalid_position_receipt');
        lane.entries.set(lineId,{buffer,at,associations,isAssociationCurrent:feed.isAssociationCurrent,
          invalidateAssociations:feed.invalidateAssociations,partial:false,generationId:p.generationId,observationType:headers['X-Observation-Type']});
      } catch {invalidateLine(lineId,feed);}
    }
    return true;
  }
  async function collect(kind) {
    const lane=lanes[kind]; if(!lane||!laneEnabled(kind)||lane.busy) return false;
    lane.busy=true;
    try {
      const p=await getPublishedInputs();
      for(const [id,entry] of lane.entries) if(!p.expected.includes(id)||entry.generationId!==p.generationId||now()-entry.at>maxAgeMs) lane.entries.delete(id);
      if(kind==='vehicle-positions'&&batchedPositionsFor) return await collectPositionBatches(p,lane);
      const count=Math.min(cfg(kind).batch,p.expected.length);
      // Sequential within each bounded lane. Independent VP lane is never held
      // waiting for all estimation requests in the TU lane.
      for(let step=0;step<count;step++) {
        const lineId=p.expected[lane.cursor++ % p.expected.length];
        let feed;
        try {
          const result=await getLineFeed(lineId);feed=result.feed;const {directory}=result;
          if(path.basename(directory)!==p.lineGenerations[lineId]) {invalidateLine(lineId,feed);continue;}
          const out=await materialize(feed,kind);
          if(out.at>now()||now()-out.at>maxAgeMs) {invalidateLine(lineId,feed);continue;}
          lane.entries.set(lineId,{...out,generationId:p.generationId, ...(kind==='trip-updates'&&predictionsEnabled?{predictions:feed.cachedStopPredictions()}: {})});
        } catch { invalidateLine(lineId,feed); }
      }
      return true;
    } catch { for(const id of [...lane.entries.keys()])invalidateLine(id);return false; }
    finally {lane.busy=false;}
  }
  function start() {
    if(enabled)return; enabled=true;
    for(const kind of kinds) {
      if(!laneEnabled(kind))continue;
      const lane=lanes[kind];
      const loop=async()=>{if(!enabled)return;await collect(kind);if(enabled){lane.timer=setTimeout(loop,cfg(kind).interval);lane.timer.unref?.();}};
      // Deferred startup means server construction does not call the origin.
      lane.timer=setTimeout(loop,kind==='vehicle-positions'?0:1000);lane.timer.unref?.();
    }
  }
  function stop(){enabled=false;for(const lane of Object.values(lanes)){clearTimeout(lane.timer);lane.timer=null;}}
  async function snapshot(kind) {
    const lane=lanes[kind]; if(!lane||!laneEnabled(kind))return {status:404,body:{error:'rt_lane_disabled'}};
    const p=await getPublishedInputs();
    const inputs=p.expected.flatMap(lineId=>{
      const item=lane.entries.get(lineId);
      return item&&item.generationId===p.generationId&&item.at<=now()&&now()-item.at<=maxAgeMs?[{lineId,...item}]:[];
    });
    // Snapshot both lanes without collecting or making origin calls. A race
    // degrades to route-only VP / omitted linked TU until both agree.
    const all=[];
    for(const k of kinds)for(const lineId of p.expected){
      const item=lanes[k].entries.get(lineId);
      if(item&&item.generationId===p.generationId&&item.at<=now()&&now()-item.at<=maxAgeMs)
        all.push({lineId,kind:k,...item});
    }
    const reconciled=reconcileLinkedFeeds(all,{decode:b=>codec.decode(b),encode:f=>codec.encode(f).finish()});
    const safe=reconciled.filter(x=>x.kind===kind);
    const result=mergeRealtimeFeeds(safe,{requestedLineIds:p.expected,decode:b=>codec.decode(b),encode:f=>codec.encode(f).finish()});
    result.coverage=result.coverage||result.body.coverage;
    result.coverage.partial = result.coverage.available.length !== result.coverage.requested.length || inputs.some(x=>x.partial);
    if(lane.reason)result.coverage.reason=lane.reason;
    result.coverage.sourceCoverage='unknown'; // actual upstream completeness isn't known
    result.coverage.oldestReceivedAt=inputs.length?new Date(Math.min(...inputs.map(x=>x.at))).toISOString():null;
    result.coverage.scheduleInactiveLines=inputs.filter(x=>x.observationType==='schedule-inactive').length;
    result.generationId=p.generationId;
    return result;
  }
  async function snapshotPredictions() {
    if(!predictionsEnabled||!tuEnabled)return {status:404,body:{error:'stop_predictions_disabled'}};
    const p=await getPublishedInputs(), at=now();
    const available=p.expected.flatMap(lineId=>{
      const item=lanes['trip-updates'].entries.get(lineId);
      return item&&item.generationId===p.generationId&&item.at<=at&&at-item.at<=maxAgeMs&&Array.isArray(item.predictions)?[{lineId,...item}]:[];
    });
    const coverage={sourceCoverage:'unknown',partial:available.length!==p.expected.length||available.some(x=>x.partial),
      availableLineIds:available.map(x=>x.lineId),expectedLineIds:p.expected};
    if(!available.length)return {status:503,body:{error:'stop_predictions_unavailable',coverage}};
    const predictions=freshStopPredictions(available.flatMap(x=>x.predictions),at,maxAgeMs);
    return {status:200,body:{version:1,generationId:p.generationId,coverage,predictions}};
  }
  async function serve(req,res,kind,respond) {
    if(req.method!=='GET')return respond(405,{error:'method_not_allowed'});
    try {
      if(kind==='stop-predictions') { const r=await snapshotPredictions(); return respond(r.status,r.body); }
      const r=await snapshot(kind);
      if(r.status!==200)return respond(r.status,{error:'aggregate_realtime_unavailable',coverage:r.coverage});
      res.writeHead(200,{'content-type':'application/x-protobuf','cache-control':'no-store',
        'X-Generation-Id':r.generationId,'X-Aggregate-Coverage':r.coverage.partial?'partial':'complete-lines',
        'X-Available-Lines':String(r.coverage.available.length),'X-Expected-Lines':String(r.coverage.requested.length),
        'X-Oldest-Received-At':r.coverage.oldestReceivedAt,'X-Coverage':'unknown','X-Vehicle-Timestamp-Source':'unknown'});
      res.end(r.body);
    } catch { return respond(503,{error:'aggregate_realtime_unavailable'}); }
  }
  function status(generationId){
    const t=now(),out={enabled:true,sourceCoverage:'unknown'};
    for(const kind of kinds){
      const entries=[...lanes[kind].entries.values()].filter(e=>e.generationId===generationId&&e.at<=t&&t-e.at<=maxAgeMs);
      const received=entries.filter(e=>e.observationType==='reception');
      out[kind]={enabled:laneEnabled(kind),reason:lanes[kind].reason||null,availableLines:entries.length,lastReceivedAt:received.length?new Date(Math.max(...received.map(e=>e.at))).toISOString():null,
        observationAgeMs:received.length?t-Math.max(...received.map(e=>e.at)):null};
    }
    return out;
  }
  return {start,stop,collect,snapshot,snapshotPredictions,serve,status};
}
