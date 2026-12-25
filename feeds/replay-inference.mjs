// Offline only. Receipt time is not vehicle measurement time.
import {readFile} from 'node:fs/promises';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
import {associate,matchVehicles,indexStatic,validateStatic,hydrateValidatedShapes} from './line-feed.mjs';
import {createInferenceTracker} from './inference.mjs';
import {project,alignStops} from './match-geometry.mjs';

// Diagnostic only. Nearest alternatives are reported without authorizing a link.
function geometryDiagnostics(snapshot,match,candidate,positions){
  if(!candidate)return [];
  const trip=snapshot.trips.find(t=>t.trip.iIdLineaTrayecto===match.routeId&&
    t.trip.iIdExpedicion+'@'+(t.serviceDate||snapshot.date).replaceAll('-','')===candidate.tripId);
  if(!trip)return [];
  const stops=new Map(snapshot.stops.map(s=>[s.iIdParada,s]));
  const aligned=alignStops(trip,stops,candidate.updates.map(u=>u.sequence));
  const out=[];
  for(const v of (Array.isArray(positions[match.routeId])?positions[match.routeId]:[]).slice(0,8)){
    for(const vp of project(v,trip.shape).slice(0,8)){
      const alternatives=candidate.updates.map(u=>{
        const ps=project(stops.get(u.stopId),trip.shape);
        return {stopId:u.stopId,sequence:u.sequence,metres:u.metres,
          projections:ps.slice(0,8).map(p=>({remaining:p.progress-vp.progress,
            residual:Number.isFinite(u.metres)?p.progress-vp.progress-u.metres:null,crossTrack:p.error}))};
      });
      const nearest=alternatives.map(a=>[...a.projections].sort((x,y)=>x.crossTrack-y.crossTrack)[0]);
      const pairs=nearest.slice(1).map((p,i)=>p&&nearest[i]&&Number.isFinite(p.residual)&&Number.isFinite(nearest[i].residual)?
        p.residual-nearest[i].residual:null);
      out.push({vehicleId:String(v.sCostado),gpsCrossTrack:vp.error,progress:vp.progress,
        alignment:aligned.reason||('paths:'+aligned.paths.length),alternatives,pairResiduals:pairs,
        nearestStopResiduals:nearest.map(p=>p?.residual??null),
        commonDisplacement:nearest.length&&nearest.every(p=>Number.isFinite(p?.residual))?
          nearest.reduce((n,p)=>n+p.residual,0)/nearest.length:null});
    }
  }
  return out;
}

export async function replay(root,rounds){
  const trackers=new Map(),snapshots=new Map(),lastAt=new Map(),previousPositions=new Map(),details=[];
  const stats={rounds:0,groups:0,ambiguous:0,abstained:0,awaiting:0,confirmed:0,holdoutPass:0,holdoutConflict:0};
  const reviewed=new Set(),reviewRoutes=new Set(),reviewDates=new Set();
  for(const round of rounds){
    const {lineId,serviceDate,capturedAt,estimates,positions}=round;
    if(!/^[0-9a-f-]{36}$/i.test(lineId)||!/^\d{4}-\d{2}-\d{2}$/.test(serviceDate))throw Error('Invalid snapshot key');
    const at=Date.parse(capturedAt),analysisOnly=round.analysisOnly===true;
    if((!analysisOnly&&!Number.isFinite(at))||!Array.isArray(estimates)||!positions)throw Error('Invalid round');
    const key=lineId+':'+serviceDate;
    if(!analysisOnly&&lastAt.has(key)&&at<=lastAt.get(key))throw Error('Rounds must be strictly chronological per line and date');
    if(!analysisOnly)lastAt.set(key,at);
    if(!snapshots.has(key)){
      const file=round.snapshotFile||path.join(root,lineId,'current',serviceDate+'.json');
      const snapshot=JSON.parse(await readFile(file,'utf8'));
      if(!analysisOnly&&snapshot.trips.length){
        const index=indexStatic(await readFile(path.join(root,lineId,'current','gtfs-static.zip')));
        validateStatic(snapshot,index);
        hydrateValidatedShapes(snapshot,index);
      }else{
        // Analysis-only archives have no verified static generation.
        const byRoute=new Map(snapshot.trips.filter(t=>t.shape?.length).map(t=>[t.trip.iIdLineaTrayecto,t.shape]));
        for(const t of snapshot.trips)if(!t.shape?.length)t.shape=byRoute.get(t.trip.iIdLineaTrayecto);
      }
      snapshots.set(key,snapshot);
    }
    const snapshot=snapshots.get(key);
    const positionChanges=[];
    if(!analysisOnly)for(const [route,values] of Object.entries(positions))for(const v of (Array.isArray(values)?values:[])){
      const k=JSON.stringify([key,route,String(v.sCostado)]),old=previousPositions.get(k);
      positionChanges.push({route,vehicleId:String(v.sCostado),moved:old?
        old.lat!==v.dLat||old.lon!==v.dLong:null,receiptIntervalMs:old?at-old.at:null,measuredAt:null});
      previousPositions.set(k,{lat:v.dLat,lon:v.dLong,at});
    }
    if(!trackers.has(key))trackers.set(key,createInferenceTracker());
    const observations=estimates.map(e=>({...e,receivedAt:analysisOnly?NaN:e.receivedAt??at}));
    const matches=associate(snapshot,observations);
    // Single-stop alternatives are useful for diagnosis but never passed to the tracker.
    const raw=associate(snapshot,observations,{minStops:1,minSpanSeconds:0,diagnostic:true});
    matchVehicles(matches,positions,snapshot);
    trackers.get(key).observe(matches,{now:analysisOnly?NaN:at,
      positionReceivedAt:analysisOnly?NaN:Date.parse(round.positionReceivedAt)});
    stats.rounds++;stats.groups+=matches.length;
    for(const m of matches){
      if(m.status==='ambiguous')stats.ambiguous++;
      if(m.inference.status==='abstained')stats.abstained++;
      if(m.inference.status==='awaiting_independent_round')stats.awaiting++;
      if(m.inference.status==='confirmed_in_shadow'){
        stats.confirmed++;
        const identity=JSON.stringify([lineId,serviceDate,m.operationalTripId]);
        if(!reviewed.has(identity)){
          reviewed.add(identity);reviewRoutes.add(m.routeId);reviewDates.add(serviceDate);
          if(m.candidates[0]?.holdout?.pass)stats.holdoutPass++;else stats.holdoutConflict++;
        }
      }
      details.push({lineId,serviceDate,capturedAt:analysisOnly?null:capturedAt,analysisOnly,
        routeId:m.routeId,operationalId:m.operationalTripId,status:m.status,reason:m.reason,
        geometryReason:m.geometryReason,vehicleHypothesis:m.inferredVehicleId,
        position:m.positionEvidence??null,
        rawHypotheses:(raw.find(r=>r.key===m.key)?.candidates||[]).slice(0,4).map(c=>({
          tripId:c.tripId,score:c.score,offset:c.offset,spread:c.spread,occurrenceAmbiguous:c.occurrenceAmbiguous,
          updates:c.updates.map(u=>({stopId:u.stopId,sequence:u.sequence,delay:u.delay,metres:u.metres})),
          chronologicalDiagnostic:(()=>{
            const ordered=[...c.updates].sort((a,b)=>a.estimated-b.estimated);
            if(ordered.length<3)return null;
            const fit=ordered.slice(0,-1).map(u=>u.delay).sort((a,b)=>a-b),n=fit.length;
            const median=n%2?fit[n>>1]:(fit[n/2-1]+fit[n/2])/2;
            return {heldStop:ordered.at(-1).stopId,fitOffset:median,residual:ordered.at(-1).delay-median};
          })(),
          geometry:geometryDiagnostics(snapshot,m,c,positions)})),
        positionChanges:positionChanges.filter(p=>p.route===m.routeId),
        receiptSkewMs:analysisOnly?null:Math.abs(at-Date.parse(round.positionReceivedAt)),
        candidates:m.candidates.slice(0,4).map(c=>({tripId:c.tripId,serviceDate:c.serviceDate,
          score:c.score,offset:c.offset,spread:c.spread,serviceDaySafe:c.serviceDaySafe,
          occurrenceAmbiguous:c.occurrenceAmbiguous,holdout:c.holdout,
          updates:c.updates.map(u=>({stopId:u.stopId,sequence:u.sequence,delay:u.delay,metres:u.metres}))})),
        inference:m.inference});
    }
  }
  const n=stats.holdoutPass+stats.holdoutConflict;
  const zeroConflictUpper95=n&&!stats.holdoutConflict?1-Math.pow(0.05,1/n):null;
  const eligibleForReview=n>=600&&reviewDates.size>=7&&reviewRoutes.size>=3&&
    zeroConflictUpper95!==null&&zeroConflictUpper95<=0.005;
  return {stats,routes:reviewRoutes.size,serviceDates:reviewDates.size,zeroConflictUpper95,eligibleForReview,publicationEnabled:false,limitation:'Archived captures are not ground-truth identity or GPS measurement timestamps.',details};
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
  if(!process.argv[2]||!process.argv[3])throw Error('Usage: replay-inference.mjs SNAPSHOT_ROOT ROUNDS_JSON');
  console.log(JSON.stringify(await replay(process.argv[2],JSON.parse(await readFile(process.argv[3],'utf8'))),null,2));
}
