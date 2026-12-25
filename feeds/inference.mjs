// Inference state is deliberately separate from timetable hypotheses.
const median=a=>{const b=[...a].sort((x,y)=>x-y);return b.length%2?b[(b.length-1)/2]:(b[b.length/2-1]+b[b.length/2])/2;};
export function createInferenceTracker({
  maxScore=300,maxSpread=180,minMargin=180,maxPositionError=400,
  minDistanceStops=2,minRoundSeconds=15,maxAgeMs=90000,maxSkewMs=30000
}={}) {
  const states=new Map();
  function observe(matches,{now,positionReceivedAt,positionReceipts,generation='unknown'}){
    const active=new Set(), trips=new Map(),vehicles=new Map();
    for(const m of matches){
      const c=m.candidates?.[0];
      if(c&&m.status==='candidate')trips.set(c.tripId,(trips.get(c.tripId)||0)+1);
      if(m.inferredVehicleId)vehicles.set(m.inferredVehicleId,(vehicles.get(m.inferredVehicleId)||0)+1);
    }
    for(const m of matches){
      const c=m.candidates?.[0], reasons=[], obs=m.observations||[];
      const key=JSON.stringify([generation,m.routeId,m.operationalTripId,c?.serviceDate]);
      const positionAt=positionReceipts?positionReceipts.get(m.inferredVehicleId):positionReceivedAt;
      const times=obs.map(o=>o.receivedAt),earliest=Math.min(...times),latest=Math.max(...times);
      if(m.status!=='candidate'||!c)reasons.push('no_unique_timetable_candidate');
      if(c&&(!c.serviceDaySafe||!Number.isFinite(c.start)||!Number.isFinite(c.end)||
          now<c.start-1200000||now>c.end+1200000))reasons.push('service_day_boundary');
      if(c&&(c.score>maxScore||c.spread>maxSpread||c.fullScore>maxScore||c.fullSpread>maxSpread))reasons.push('time_threshold');
      if(c&&m.candidates[1]&&m.candidates[1].score-c.score<minMargin)reasons.push('small_margin');
      if(c&&trips.get(c.tripId)>1)reasons.push('shared_trip_candidate');
      if(m.inferredVehicleId&&vehicles.get(m.inferredVehicleId)>1)reasons.push('shared_vehicle');
      if(!m.inferredVehicleId||!m.positionEvidence||m.distanceEvidenceCount<minDistanceStops||
          !Number.isFinite(m.positionErrorMetres)||m.positionErrorMetres>maxPositionError)
        reasons.push('insufficient_geometry_or_distance');
      if(!c?.holdout?.pass||c.fitCount<2)reasons.push('independent_stop_holdout_required');
      if(!Number.isFinite(earliest)||!Number.isFinite(positionAt)||earliest>now||latest>now||positionAt>now||
          now-earliest>maxAgeMs||now-positionAt>maxAgeMs||
          Math.max(latest,positionAt)-Math.min(earliest,positionAt)>maxSkewMs)
        reasons.push('stale_or_unsynchronised_receipts');
      if(reasons.length){
        states.delete(key);m.inference={status:'abstained',reasons};continue;
      }
      active.add(key);
      const identity=JSON.stringify([c.tripId,c.serviceDate,m.inferredVehicleId,m.positionEvidence.shapeId]);
      const signature=JSON.stringify(obs.map(o=>[o.iIdParada,Date.parse(o.dtHora),o.iMetros]).sort((a,b)=>a[0].localeCompare(b[0])));
      const distances=Object.fromEntries(obs.map(o=>[o.iIdParada,o.iMetros]));
      const etas=Object.fromEntries(obs.map(o=>[o.iIdParada,Date.parse(o.dtHora)]));
      const sample={identity,signature,at:latest,positionAt,position:{...m.positionEvidence},distances,etas};
      const old=states.get(key);
      let confirmed=false, why='new_fresh_observations_required';
      const baselineFresh=old&&now>=old.at&&now-old.at<=maxAgeMs&&now>=old.positionAt&&now-old.positionAt<=maxAgeMs;
      if(old&&!baselineFresh)why='expired_baseline';
      if(baselineFresh&&old.identity===identity&&earliest-old.at>=minRoundSeconds*1000&&positionAt-old.positionAt>=minRoundSeconds*1000){
        const dt=(positionAt-old.positionAt)/1000, advance=sample.position.progress-old.position.progress;
        const shared=Object.keys(distances).filter(id=>Object.hasOwn(old.distances,id));
        const changed=shared.filter(id=>etas[id]!==old.etas[id]&&distances[id]<old.distances[id]);
        const coherent=shared.every(id=>Math.abs((old.distances[id]-distances[id])-advance)<=100);
        const moved=sample.position.lat!==old.position.lat||sample.position.lon!==old.position.lon;
        if(moved&&advance>=5&&advance<=Math.min(2000,40*dt)&&changed.length>=2&&coherent)confirmed=true;
        else why=!moved?'identical_gps_age_unknown':!changed.length?'unchanged_eta_evidence':'incoherent_movement_or_eta';
      }
      // Never promote repeated receipt timestamps into a new baseline.
      if(!old||old.identity!==identity||earliest>old.at&&positionAt>old.positionAt&&sample.signature!==old.signature&&
          (sample.position.lat!==old.position.lat||sample.position.lon!==old.position.lon))states.set(key,sample);
      if(states.size>1024){states.delete(key);m.inference={status:'abstained',reasons:['state_limit']};continue;}
      m.inference={status:confirmed?'confirmed_in_shadow':'awaiting_independent_round',
        reasons:confirmed?[]:[why],score:c.score,spread:c.spread,positionErrorMetres:m.positionErrorMetres};
    }
    for(const key of states.keys())if(!active.has(key))states.delete(key);
  }
  return {observe,clear:()=>states.clear()};
}
