import { readFile } from 'node:fs/promises';
import { inflateRawSync } from 'node:zlib';
import gtfs from 'gtfs-realtime-bindings';
import { createInferenceTracker } from './inference.mjs';
import {project,alignStops} from './match-geometry.mjs';
import {createHash} from 'node:crypto';
import { makeStopPredictions } from './stop-predictions.mjs';

const dateFormatter = new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/Madrid', year: 'numeric', month: '2-digit', day: '2-digit' });

function unzip(buffer, wanted) {
  let end = buffer.length - 22;
  while (end >= Math.max(0, buffer.length - 65557) && buffer.readUInt32LE(end) !== 0x06054b50) end--;
  if (end < 0) throw new Error('Invalid GTFS ZIP');
  let offset = buffer.readUInt32LE(end + 16);
  const files = {};
  const count = buffer.readUInt16LE(end + 10);
  for (let i = 0; i < count; i++) {
    if (buffer.readUInt32LE(offset) !== 0x02014b50) throw new Error('Invalid ZIP directory');
    const method = buffer.readUInt16LE(offset + 10), compressed = buffer.readUInt32LE(offset + 20);
    const size = buffer.readUInt32LE(offset + 24), nameLength = buffer.readUInt16LE(offset + 28);
    const extraLength = buffer.readUInt16LE(offset + 30), commentLength = buffer.readUInt16LE(offset + 32);
    const name = buffer.toString('utf8', offset + 46, offset + 46 + nameLength);
    if (wanted.includes(name)) {
      if (size > 32 * 1024 * 1024) throw new Error('GTFS entry too large');
      const local = buffer.readUInt32LE(offset + 42);
      if (buffer.readUInt32LE(local) !== 0x04034b50) throw new Error('Invalid ZIP entry');
      const start = local + 30 + buffer.readUInt16LE(local + 26) + buffer.readUInt16LE(local + 28);
      const data = buffer.subarray(start, start + compressed);
      const output = method === 0 ? data : method === 8 ? inflateRawSync(data, { maxOutputLength: 32 * 1024 * 1024 }) : null;
      if (!output || output.length !== size) throw new Error('Unsupported or invalid ZIP entry');
      files[name] = output.toString('utf8');
    }
    offset += 46 + nameLength + extraLength + commentLength;
  }
  if (wanted.some(name => !Object.hasOwn(files, name))) throw new Error('GTFS files missing');
  return files;
}
function csv(text) {
  const rows = []; let row = [], cell = '', quoted = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (quoted) { if (c === '"' && text[i + 1] === '"') { cell += '"'; i++; } else if (c === '"') quoted = false; else cell += c; }
    else if (c === '"') quoted = true;
    else if (c === ',') { row.push(cell); cell = ''; }
    else if (c === '\n') { row.push(cell.replace(/\r$/, '')); rows.push(row); row = []; cell = ''; }
    else cell += c;
  }
  if (cell || row.length) { row.push(cell.replace(/\r$/, '')); rows.push(row); }
  const headers = rows.shift().map(x => x.replace(/^\ufeff/, ''));
  return rows.filter(x => x.length === headers.length).map(x => Object.fromEntries(headers.map((h, i) => [h, x[i]])));
}
const deepFreeze=value=>{if(value&&typeof value==='object'&&!Object.isFrozen(value)){Object.freeze(value);for(const v of Object.values(value))deepFreeze(v);}return value;};
const median=a=>{const b=[...a].sort((x,y)=>x-y);return b.length%2?b[(b.length-1)/2]:(b[b.length/2-1]+b[b.length/2])/2;};
export function associate(snapshot, estimates, {maxDelay=1200,margin=180,maxSpread=600,minStops=2,minSpanSeconds=60,diagnostic=false}={}) {
  const groups=new Map();
  for(const e of estimates){
    if(!e||e.bReal!==true||!e.iIdLineaTrayecto||!e.iIdExpedicionOPR||!e.iIdParada||!Number.isFinite(Date.parse(e.dtHora)))continue;
    const key=JSON.stringify([e.iIdLineaTrayecto,e.iIdExpedicionOPR]);
    if(!groups.has(key))groups.set(key,{stops:new Map(),conflict:false});
    const g=groups.get(key),old=g.stops.get(e.iIdParada);
    if(old&&(old.dtHora!==e.dtHora||old.iMetros!==e.iMetros))g.conflict=true;
    if(!old)g.stops.set(e.iIdParada,e);
  }
  const chronological=(a,b)=>Date.parse(a.dtHora)-Date.parse(b.dtHora)||String(a.iIdParada).localeCompare(String(b.iIdParada));
  return [...groups].map(([key,g])=>{
    const list=[...g.stops.values()].sort(chronological),candidates=[];
    const span=(Math.max(...list.map(e=>Date.parse(e.dtHora)))-Math.min(...list.map(e=>Date.parse(e.dtHora))))/1000;
    const base={key,routeId:list[0].iIdLineaTrayecto,operationalTripId:list[0].iIdExpedicionOPR,observations:list,distinctStops:list.length,spanSeconds:span};
    if(g.conflict)return {...base,status:'ambiguous',reason:'conflicting_stop_estimates',candidates};
    if(list.length<minStops||span<minSpanSeconds||(!diagnostic&&list.length<3))
      return {...base,status:'insufficient_evidence',reason:'too_few_distinct_observations',candidates};
    // Reserve by stable stop ID, before inspecting any candidate or ETA.
    const held=list.length>=3?[...list].sort((a,b)=>String(a.iIdParada).localeCompare(String(b.iIdParada))).at(-1):null;
    const fit=list.filter(e=>e!==held);
    const makeUpdate=(e,a)=>({stopId:e.iIdParada,sequence:a.iOrden+1,estimated:Date.parse(e.dtHora),
      scheduled:Date.parse(a.dtHora),delay:(Date.parse(e.dtHora)-Date.parse(a.dtHora))/1000,metres:e.iMetros});
    const ordered=(a,b)=>a.sequence<b.sequence&&a.scheduled<=b.scheduled&&a.estimated<b.estimated&&
      (!Number.isFinite(a.metres)||!Number.isFinite(b.metres)||a.metres<=b.metres);
    let overflow=false;
    for(const trip of snapshot.trips){
      if(trip.trip.iIdLineaTrayecto!==base.routeId)continue;
      let paths=[[]];
      for(const e of fit){
        const alternatives=trip.arrivals.filter(a=>a.iIdParada===e.iIdParada&&Number.isInteger(a.iOrden)&&Number.isFinite(Date.parse(a.dtHora)));
        const next=[];
        for(const path of paths)for(const a of alternatives){
          const u=makeUpdate(e,a);
          if(path.length&&!ordered(path.at(-1),u))continue;
          next.push([...path,u]);
          if(next.length>64){overflow=true;break;}
        }
        paths=next;
        if(overflow||!paths.length)break;
      }
      if(overflow)break;
      const feasible=[];
      for(const updates of paths){
        if(updates.length!==fit.length)continue;
        const delays=updates.map(u=>u.delay),offset=median(delays),score=Math.abs(offset),spread=Math.max(...delays)-Math.min(...delays);
        if(score>maxDelay||spread>maxSpread)continue;
        const start=Date.parse(trip.trip.dtHora),end=Date.parse(trip.trip.dtHoraLlegada),serviceDate=trip.serviceDate||snapshot.date;
        const serviceDaySafe=Number.isFinite(start)&&Number.isFinite(end)&&end>=start&&dateFormatter.format(new Date(start))===serviceDate&&dateFormatter.format(new Date(end))===serviceDate;
        feasible.push({tripId:trip.trip.iIdExpedicion+'@'+serviceDate.replaceAll('-',''),serviceDate,serviceDaySafe,
          start,end,score,offset,spread,updates,fitCount:updates.length,
          stops:trip.arrivals.map(a=>({stopId:a.iIdParada,sequence:a.iOrden+1})),_trip:trip});
      }
      if(feasible.length){
        feasible.sort((a,b)=>a.score-b.score);
        candidates.push({...feasible[0],occurrenceAmbiguous:feasible.length>1});
        if(candidates.length>4096){overflow=true;break;}
      }
    }
    candidates.sort((a,b)=>a.score-b.score);
    // Validation never promotes a runner-up. Attach held-out evidence only
    // after ranking, including for diagnostics of competing hypotheses.
    for(const c of candidates){
      const trip=c._trip;delete c._trip;
      let heldUpdates=held?trip.arrivals.filter(a=>a.iIdParada===held.iIdParada&&Number.isInteger(a.iOrden)&&Number.isFinite(Date.parse(a.dtHora)))
        .map(a=>makeUpdate(held,a)).filter(u=>{
          const all=[...c.updates,u].sort((a,b)=>a.sequence-b.sequence);
          return all.every((v,i)=>!i||ordered(all[i-1],v));
        }):[];
      const u=heldUpdates.length===1?heldUpdates[0]:null;
      const residual=u?u.delay-c.offset:null;
      const all=u?[...c.updates,u].sort((a,b)=>a.sequence-b.sequence):c.updates;
      const delays=all.map(v=>v.delay);
      c.fullScore=Math.abs(median(delays));c.fullSpread=Math.max(...delays)-Math.min(...delays);
      c.holdout={stopId:held?.iIdParada??null,residual,pass:!!u&&c.fitCount>=2&&Math.abs(residual)<=180&&c.spread<=180};
      c.fitSequences=c.updates.map(v=>v.sequence);
      c.updates=all;
      c.validationPassed=!!u&&c.holdout.pass&&c.fullScore<=maxDelay&&c.fullSpread<=maxSpread;
    }
    const unique=!overflow&&candidates.length&&!candidates[0].occurrenceAmbiguous&&(!candidates[1]||candidates[1].score-candidates[0].score>=margin);
    const status=unique?(diagnostic||candidates[0].validationPassed?'candidate':'validation_failed'):overflow||candidates.length?'ambiguous':'unmatched';
    return {...base,status,...(overflow?{reason:'occurrence_state_limit'}:{}),candidates};
  });
}
export function matchVehicles(matches,positions,snapshot,distanceTolerance=800){
  const stops=new Map(snapshot.stops.map(s=>[s.iIdParada,s])),proposals=[],vehicleClaims=new Map();
  for(const m of matches){
    delete m.inferredVehicleId;delete m.positionEvidence;delete m.positionErrorMetres;delete m.distanceEvidenceCount;delete m.geometryReason;
    if(m.status!=='candidate'||!m.candidates?.length)continue;
    const c=m.candidates[0],trip=snapshot.trips.find(t=>t.trip.iIdLineaTrayecto===m.routeId&&t.trip.iIdExpedicion+'@'+(t.serviceDate||snapshot.date).replaceAll('-','')===c.tripId);
    if(!trip)continue;
    const fit=c.updates.filter(u=>c.fitSequences.includes(u.sequence));
    const aligned=alignStops(trip,stops,fit.map(u=>u.sequence));
    if(!aligned.paths.length){m.geometryReason=aligned.reason;continue;}
    const possibilities=[];
    for(const v of (Array.isArray(positions[m.routeId])?positions[m.routeId]:[])){
      if(!v||!v.sCostado||!Number.isFinite(v.dLat)||!Number.isFinite(v.dLong))continue;
      for(const vp of project(v,trip.shape))for(const path of aligned.paths){
        const residuals=[];let valid=true;
        for(let i=0;i<fit.length;i++){
          const u=fit[i],stop=path[i],metres=u.metres;
          if(stop.stopId!==u.stopId||!Number.isFinite(metres)||metres<=0){valid=false;break;}
          const remaining=stop.progress-vp.progress,residual=remaining-metres;
          if(remaining<=0||Math.abs(residual)>distanceTolerance){valid=false;break;}
          residuals.push({sequence:u.sequence,remaining,metres,residual});
        }
        if(valid&&residuals.length>=2)possibilities.push({vehicle:v,progress:vp.progress,path,residuals});
        if(possibilities.length>64)break;
      }
    }
    for(const id of new Set(possibilities.map(p=>String(p.vehicle.sCostado))))
      vehicleClaims.set(id,(vehicleClaims.get(id)||0)+1);
    if(!c.holdout?.pass)continue;
    // Choose using fit stops only. A held-out stop can reject this choice,
    // never select another vehicle, projection or timetable hypothesis.
    if(possibilities.length!==1){if(possibilities.length)m.geometryReason='ambiguous_position_or_occurrence';continue;}
    const chosen=possibilities[0],held=c.updates.find(u=>!c.fitSequences.includes(u.sequence));
    const full=alignStops(trip,stops,c.updates.map(u=>u.sequence));
    const continuations=full.paths.filter(path=>path.filter(p=>c.fitSequences.includes(p.sequence))
      .every((p,i)=>Math.abs(p.progress-chosen.path[i].progress)<0.01));
    const checks=continuations.flatMap(path=>{
      const stop=path.find(p=>p.sequence===held?.sequence);
      if(!stop||stop.stopId!==held.stopId||!Number.isFinite(held.metres)||held.metres<=0)return [];
      const remaining=stop.progress-chosen.progress,residual=remaining-held.metres;
      return remaining>0&&Math.abs(residual)<=distanceTolerance?
        [{sequence:held.sequence,remaining,metres:held.metres,residual}]:[];
    });
    if(checks.length!==1){m.geometryReason=full.reason||'heldout_geometry_failed';continue;}
    const residuals=[...chosen.residuals,...checks].sort((a,b)=>a.sequence-b.sequence);
    const pairs=residuals.slice(1).map((r,i)=>(r.remaining-residuals[i].remaining)-(r.metres-residuals[i].metres));
    proposals.push({m,vehicle:chosen.vehicle,progress:chosen.progress,residuals,pairs,error:Math.max(...residuals.map(r=>Math.abs(r.residual)))});
  }
  for(const p of proposals){
    const id=String(p.vehicle.sCostado);
    if(vehicleClaims.get(id)!==1||proposals.filter(q=>String(q.vehicle.sCostado)===id).length!==1)continue;
    p.m.inferredVehicleId=id;p.m.positionErrorMetres=p.error;p.m.distanceEvidenceCount=p.residuals.length;
    p.m.positionEvidence={lat:p.vehicle.dLat,lon:p.vehicle.dLong,progress:p.progress,
      shapeId:p.m.routeId,residuals:p.residuals,pairResiduals:p.pairs};
  }
}
// Read the verified ZIP's raw stop IDs without materializing trips or stop times.
export function readStaticStopIds(zip) {
  const rows=csv(unzip(zip,['stops.txt'])['stops.txt']);
  const ids=new Set(rows.map(row=>row.stop_id));
  if(!ids.size||ids.size!==rows.length||ids.has(undefined)||ids.has(''))throw Error('invalid_static_stop_ids');
  return ids;
}
export function indexStatic(zip) {
  const files = unzip(zip, ['trips.txt', 'stop_times.txt', 'stops.txt', 'routes.txt']);
  const routes = csv(files['routes.txt']);
  const trips = new Map(csv(files['trips.txt']).map(t => [t.trip_id, t]));
  const times = new Map();
  for (const row of csv(files['stop_times.txt'])) times.set(`${row.trip_id}:${row.stop_sequence}`, row);
  const stops = new Map(csv(files['stops.txt']).map(s => [s.stop_id, s]));
  return { routes, trips, times, stops };
}
export function validateStatic(snapshot, zipOrIndex) {
  const { routes, trips, times, stops } = Buffer.isBuffer(zipOrIndex) ? indexStatic(zipOrIndex) : zipOrIndex;
  const route = routes.find(item => item.route_id === snapshot.line.iIdLinea);
  if (!route) throw new Error('GTFS route missing');
  const color = snapshot.line.iColor;
  if (Number.isInteger(color) && color >= -(2 ** 31) && color <= 0xFFFFFFFF) {
    const expected = (color & 0xFFFFFF).toString(16).toUpperCase().padStart(6, '0');
    if ((route.route_color || '').toUpperCase() !== expected || !/^[0-9A-F]{6}$/i.test(route.route_text_color || '')) throw new Error('GTFS route color mismatch');
  }
  const sourceStops = new Map(snapshot.stops.map(s => [s.iIdParada, s.iIdParada]));
  const format = new Intl.DateTimeFormat('en-GB', { timeZone: 'Europe/Madrid', year:'numeric', month:'2-digit', day:'2-digit', hour:'2-digit', minute:'2-digit', second:'2-digit', hourCycle:'h23' });
  const serviceDay = Date.parse(`${snapshot.date}T00:00:00Z`);
  const offsets = new Map(); // Offsets only change on a quarter hour.
  const offsetAt = at => {
    const quarter = Math.floor(at / 900000);
    if (offsets.has(quarter)) return offsets.get(quarter);
    const p = Object.fromEntries(format.formatToParts(new Date(at)).map(x => [x.type, x.value]));
    const offset = Date.parse(`${p.year}-${p.month}-${p.day}T${p.hour}:${p.minute}:${p.second}Z`) - Math.floor(at / 1000) * 1000;
    offsets.set(quarter, offset);
    return offset;
  };
  // 11:00 UTC is always after any clock change of that date, like local noon.
  const noonOffset = offsetAt(Date.parse(`${snapshot.date}T11:00:00Z`));
  const tripIds = new Set(), tripHeadsigns=new Map();
  for (const entry of snapshot.trips) {
    const id = `${entry.trip.iIdExpedicion}@${snapshot.date.replaceAll('-', '')}`, trip = trips.get(id);
    if (!trip || trip.route_id !== snapshot.line.iIdLinea || trip.shape_id !== entry.trip.iIdLineaTrayecto || trip.service_id !== snapshot.date.replaceAll('-', '')) throw new Error(`GTFS trip mismatch: ${id}`);
    const sequences = new Set();
    // GTFS counts from noon minus 12 h: a trip crossing a clock change uses the
    // offset at noon. Keep in step with service_seconds in exportar.py.
    const crossesChange = new Set(entry.arrivals.map(a => offsetAt(Date.parse(a.dtHora)))).size > 1;
    for (const arrival of entry.arrivals) {
      if (!Number.isInteger(arrival.iOrden) || arrival.iOrden < 0 || sequences.has(arrival.iOrden)) throw new Error(`Invalid stop sequence: ${id}`);
      sequences.add(arrival.iOrden);
      const row = times.get(`${id}:${Number(arrival.iOrden) + 1}`), code = sourceStops.get(arrival.iIdParada);
      if (!row || row.stop_id !== code || !stops.has(code)) throw new Error(`GTFS stop mismatch: ${id}`);
      const at = Date.parse(arrival.dtHora);
      const seconds = Math.floor((at + (crossesChange ? noonOffset : offsetAt(at)) - serviceDay) / 1000);
      const actual = [Math.floor(seconds / 3600), Math.floor(seconds / 60) % 60, seconds % 60].map(n => String(n).padStart(2, '0')).join(':');
      if (row.arrival_time !== actual) throw new Error(`GTFS time mismatch: ${id}`);
    }
    tripIds.add(id);
    if(typeof trip.trip_headsign==='string' && trip.trip_headsign.trim())tripHeadsigns.set(id,trip.trip_headsign.trim());
  }
  return { tripIds, stopCodes: sourceStops, tripHeadsigns };
}
// Snapshots may store a shared variant shape once. Reuse it only after
// validateStatic has checked every trip's exact static shape_id.
export function hydrateValidatedShapes(snapshot,index){
  const shapes=new Map(),conflicts=new Set();
  for(const entry of snapshot.trips){
    const id=entry.trip.iIdLineaTrayecto;
    const staticTrip=index.trips.get(entry.trip.iIdExpedicion+'@'+snapshot.date.replaceAll('-',''));
    if(!staticTrip||staticTrip.shape_id!==id||!Array.isArray(entry.shape)||entry.shape.length<2)continue;
    const signature=JSON.stringify(entry.shape);
    if(shapes.has(id)&&shapes.get(id).signature!==signature)conflicts.add(id);
    else shapes.set(id,{shape:entry.shape,signature});
  }
  for(const entry of snapshot.trips){
    const id=entry.trip.iIdLineaTrayecto,staticTrip=index.trips.get(entry.trip.iIdExpedicion+'@'+snapshot.date.replaceAll('-',''));
    if(!staticTrip||staticTrip.shape_id!==id||conflicts.has(id))entry.shape=[];
    else if(!entry.shape?.length&&shapes.has(id))entry.shape=shapes.get(id).shape;
  }
}
// Select a small, deterministic subset of scheduled stops around active service.
// This is sampling for diagnostics/inference, not a claim that omitted stops have no ETA.
export function selectEstimationStops(snapshot, routes, now, {
  maxStopsPerRoute = 4, maxStopsTotal = 36, lookAheadSeconds = 1200,
  lookBehindSeconds = 1200, preferredStops = []
} = {}) {
  if (!Number.isInteger(maxStopsPerRoute) || maxStopsPerRoute < 2 ||
      !Number.isInteger(maxStopsTotal) || maxStopsTotal < 2 ||
      !Number.isFinite(lookAheadSeconds) || lookAheadSeconds < 0 ||
      !Number.isFinite(lookBehindSeconds) || lookBehindSeconds < 0) throw Error('invalid_realtime_sampling_limits');
  const allowed = new Set(routes), perRoute = new Map(), activeRoutes = new Set(), preferred = new Set(preferredStops);
  const startWindow = now - lookBehindSeconds * 1000, endWindow = now + lookAheadSeconds * 1000;
  for (const trip of snapshot.trips) {
    const route = trip.trip.iIdLineaTrayecto;
    if (!allowed.has(route)) continue;
    const start = Date.parse(trip.trip.dtHora), end = Date.parse(trip.trip.dtHoraLlegada);
    if (!Number.isFinite(start) || !Number.isFinite(end) || end < start || start > endWindow || end < startWindow) continue;
    activeRoutes.add(route);
    const stops = [];
    for (const arrival of trip.arrivals) {
      const at = Date.parse(arrival.dtHora);
      if (!arrival.iIdParada || !Number.isFinite(at) || at < startWindow || at > endWindow) continue;
      stops.push({ id:arrival.iIdParada, at, order:Number(arrival.iOrden) });
    }
    if (!stops.length) continue;
    const list = perRoute.get(route) || new Map();
    for (const stop of stops) {
      const old = list.get(stop.id);
      if (!old || Math.abs(stop.at - now) < Math.abs(old.at - now)) list.set(stop.id, stop);
    }
    perRoute.set(route, list);
  }
  if (!activeRoutes.size) return { stopIds:[], activeRoutes:[] };
  const ranked = [];
  for (const [route, stops] of perRoute) {
    const selected = [...stops.values()].sort((a,b) => Number(preferred.has(b.id))-Number(preferred.has(a.id)) || Math.abs(a.at-now)-Math.abs(b.at-now) || a.at-b.at || String(a.id).localeCompare(String(b.id))).slice(0,maxStopsPerRoute);
    for (const stop of selected) ranked.push({ route, ...stop });
  }
  ranked.sort((a,b) => Number(preferred.has(b.id))-Number(preferred.has(a.id)) || Math.abs(a.at-now)-Math.abs(b.at-now) || String(a.route).localeCompare(String(b.route)) || String(a.id).localeCompare(String(b.id)));
  const stopIds = [...new Set(ranked.map(x=>x.id))].slice(0,maxStopsTotal);
  return { stopIds, activeRoutes:[...activeRoutes] };
}

// A dated source crosswalk is independent evidence, not an inferred winner.
// Validate only its exact static trip; never infer a vehicle from this mapping.
function verifiedCandidate(snapshot,match,link,{maxDelay,maxSpread}) {
  if(match.reason==='conflicting_stop_estimates')return null;
  const trips=snapshot.trips.filter(t=>t.trip.iIdLineaTrayecto===match.routeId&&
    t.trip.iIdExpedicion+'@'+(t.serviceDate||snapshot.date).replaceAll('-','')===link.tripId&&
    (t.serviceDate||snapshot.date)===link.date);
  if(trips.length!==1)return null;
  const t=trips[0],start=Date.parse(t.trip.dtHora),end=Date.parse(t.trip.dtHoraLlegada);
  if(!Number.isFinite(start)||!Number.isFinite(end)||end<start||
      dateFormatter.format(new Date(start))!==link.date||dateFormatter.format(new Date(end))!==link.date)return null;
  let paths=[[]];
  for(const e of match.observations){
    const next=[];
    for(const path of paths)for(const a of t.arrivals.filter(a=>a.iIdParada===e.iIdParada)){
      const estimated=Date.parse(e.dtHora),scheduled=Date.parse(a.dtHora),sequence=a.iOrden+1,prev=path.at(-1);
      if(!Number.isInteger(sequence)||!Number.isFinite(scheduled)||prev&&
        (sequence<=prev.sequence||scheduled<prev.scheduled||estimated<=prev.estimated))continue;
      next.push([...path,{stopId:e.iIdParada,sequence,estimated,scheduled,delay:(estimated-scheduled)/1000,metres:e.iMetros}]);
      if(next.length>64)return null;
    }
    paths=next;
  }
  if(paths.length!==1)return null;
  const updates=paths[0],delays=updates.map(u=>u.delay),offset=median(delays),spread=Math.max(...delays)-Math.min(...delays);
  if(!updates.length||Math.abs(offset)>maxDelay||spread>maxSpread)return null;
  return {tripId:link.tripId,serviceDate:link.date,serviceDaySafe:true,start,end,score:Math.abs(offset),offset,spread,
    updates,stops:t.arrivals.map(a=>({stopId:a.iIdParada,sequence:a.iOrden+1}))};
}
export function createLineFeed({ cached, upstream, positionsFor, now, snapshotDir, staticZip, routes = [], maxAgeMs = 90000, maxDelay = 1200, margin = 180, maxSpread = 600, distanceTolerance = 800, receptionTimestamp = false, responseCacheMs = 0, verifiedLinks = [], minStops = 2, minSpanSeconds = 60, inferenceMode = 'shadow', inferenceOptions = {}, realtimeSampling = {},readSourceFile=readFile }) {
  const snapshotCache = new Map(),pendingSnapshots=new Map(),snapshotMissing=new Set();
  let staticIndex,staticIndexFlight,generation,demandMembership, positionCache = new Map();
  if (!['shadow','publish','disabled'].includes(inferenceMode)) throw Error('invalid_inference_mode');
  const tracker = createInferenceTracker({maxAgeMs, ...inferenceOptions});
  let associationRecords=new Map(),revision=0;
  function invalidateAssociations(){associationRecords.clear();tracker.clear();}
  function isAssociationCurrent(id){
    if(!id||!last||last.date!==dateFormatter.format(new Date(now())))return false;
    return [...associationRecords.values()].some(r=>r.id===id&&r.generation===last.generation&&
      now()>=r.receivedAt&&now()-r.receivedAt<=maxAgeMs&&(!r.vehicleId||
      Number.isFinite(r.positionAt)&&now()>=r.positionAt&&now()-r.positionAt<=maxAgeMs));
  }
  let samplingHistory = null;
  async function loadStaticIndex(){
    if(staticIndex)return;
    if(!staticIndexFlight){
      staticIndexFlight=(async()=>{
        const bytes=await readSourceFile(staticZip);
        const index=indexStatic(bytes),digest=createHash('sha256').update(bytes).digest('hex');
        staticIndex=index;generation=digest;
      })();
    }
    const work=staticIndexFlight;
    try{await work;}finally{if(staticIndexFlight===work)staticIndexFlight=null;}
  }
  async function loadSnapshot(date) {
    if (!snapshotDir || !staticZip) throw new Error('feed_not_configured');
    if(snapshotMissing.has(date))throw Object.assign(Error('snapshot_missing'),{code:'ENOENT'});
    if (snapshotCache.has(date)) return snapshotCache.get(date);
    if(pendingSnapshots.has(date))return pendingSnapshots.get(date);
    const pending=(async()=>{
      let raw;
      try{raw=await readSourceFile(`${snapshotDir}/${date}.json`,'utf8');}
      catch(e){if(e.code==='ENOENT'){if(snapshotMissing.size>=64)snapshotMissing.delete(snapshotMissing.values().next().value);snapshotMissing.add(date);}throw e;}
      const snapshot=JSON.parse(raw);
      if(snapshot.date!==date)throw Error('snapshot_date_mismatch');
      await loadStaticIndex();
      const checked=validateStatic(snapshot,staticIndex);
      hydrateValidatedShapes(snapshot,staticIndex);
      const result={snapshot,checked,generation};
      if(snapshotCache.size>=3)snapshotCache.delete(snapshotCache.keys().next().value);
      snapshotCache.set(date,result);return result;
    })();
    pendingSnapshots.set(date,pending);
    try{return await pending;}finally{if(pendingSnapshots.get(date)===pending)pendingSnapshots.delete(date);}
  }
  async function loadServicePlan() {
    const date = dateFormatter.format(new Date(now()));
    const currentDay = await loadSnapshot(date);
    const days = [currentDay];
    // Service days may extend past midnight or start on the following local date.
    // Only adjacent trips overlapping the observation window are considered.
    for (const shift of [-1, 1]) {
      const adjacent = new Date(Date.parse(date + 'T12:00:00Z') + shift * 86400000).toISOString().slice(0,10);
      let day;
      try { day = await loadSnapshot(adjacent); }
      catch (error) { if (error.code === 'ENOENT') continue; throw error; }
      const trips = day.snapshot.trips.filter(t => {
        const start = Date.parse(t.trip.dtHora), end = Date.parse(t.trip.dtHoraLlegada);
        return Number.isFinite(start) && Number.isFinite(end) &&
          start <= now() + (maxDelay + maxSpread) * 1000 && end >= now() - maxDelay * 1000;
      });
      if (trips.length) days.push({...day, snapshot:{...day.snapshot, trips}});
    }
    const snapshot = {...currentDay.snapshot,
      trips:days.flatMap(day => day.snapshot.trips.map(t => ({...t, serviceDate:day.snapshot.date})))};
    const checked = {stopCodes:new Map(days.flatMap(day => [...day.checked.stopCodes])),tripHeadsigns:new Map(days.flatMap(day=>[...day.checked.tripHeadsigns]))};
    return { date, snapshot, checked, generation:currentDay.generation };
  }
  // Local-only plan for explicitly requested demand. The full line ZIP proves
  // identities; current validated service snapshots determine active service.
  async function certificationPlan(){const {snapshot,checked}=await loadServicePlan();return {snapshot,checked};}
  async function interestPlan(request) {
    const {snapshot,checked}=await loadServicePlan();
    if(snapshot.line.iIdLinea!==request.routeId)throw Error('wrong_line');
    const t=now(),ahead=(realtimeSampling.lookAheadSeconds??1200)*1000,behind=(realtimeSampling.lookBehindSeconds??1200)*1000;
    if(!demandMembership){
      const shapeIds=new Set(),stopIds=new Set(),shapeStops=new Map();
      for(const tr of staticIndex.trips.values())if(tr.route_id===snapshot.line.iIdLinea){shapeIds.add(tr.shape_id);if(!shapeStops.has(tr.shape_id))shapeStops.set(tr.shape_id,new Set());}
      for(const row of staticIndex.times.values()){
        const trip=staticIndex.trips.get(row.trip_id);
        if(trip?.route_id===snapshot.line.iIdLinea&&staticIndex.stops.has(row.stop_id)){stopIds.add(row.stop_id);shapeStops.get(trip.shape_id)?.add(row.stop_id);}
      }
      demandMembership={shapeIds,stopIds,shapeStops};
    }
    if(request.kind==='stop-predictions'){
      const variant=request.shapeIds?.[0];
      const known=request.stopIds.filter(id=>variant!==undefined?
        routes.includes(variant)&&demandMembership.shapeStops.get(variant)?.has(id):demandMembership.stopIds.has(id));
      const active=known.filter(id=>snapshot.trips.some(tr=>
        (variant===undefined||tr.trip.iIdLineaTrayecto===variant)&&
        Date.parse(tr.trip.dtHora)<=t+ahead&&Date.parse(tr.trip.dtHoraLlegada)>=t-behind&&
        tr.arrivals.some(a=>a.iIdParada===id)));
      return {known,active,predictions:(id,rows,receivedAt)=>makeStopPredictions(snapshot,
        rows.filter(e=>e?.iIdParada===id).map(e=>({...e,receivedAt})),checked)};
    }
    const selected=request.shapeIds??routes;
    const known=selected.filter(id=>routes.includes(id)&&demandMembership.shapeIds.has(id));
    const {activeRoutes}=selectEstimationStops(snapshot,routes,t,realtimeSampling);
    return {known,active:known.filter(id=>activeRoutes.includes(id))};
  }
  async function refresh() {
    const recordRevision=++revision;
    const { date, snapshot, checked, generation } = await loadServicePlan();
    const sampleNow = now();
    // Keep eligible stops stable across independent polling rounds without holding
    // the same full sample forever. Per-route and total caps remain enforced.
    const held = samplingHistory && samplingHistory.date === date && sampleNow - samplingHistory.at <= maxAgeMs
      ? samplingHistory : null;
    const sampling = selectEstimationStops(snapshot, routes, sampleNow,
      {...realtimeSampling, preferredStops:held?.stopIds ?? []});
    const stopIds = sampling.stopIds;
    samplingHistory = sampling.activeRoutes.length ? {date, at:held?.at ?? sampleNow, stopIds} : null;
    // Do not call either live endpoint when the timetable has no active or near-term service.
    const positionPromise = sampling.activeRoutes.length
      ? positionsFor(sampling.activeRoutes).then(value => ({value}), error => ({error}))
      : Promise.resolve({value:null});
    const results = new Array(stopIds.length);
    let next = 0;
    await Promise.all(Array.from({ length: Math.min(4, stopIds.length) }, async () => {
      while (next < stopIds.length) {
        const index = next++;
        try { results[index] = { status: 'fulfilled', value: await cached(`estimations:${stopIds[index]}`, 'realtime', () => upstream('estimations', { routePointAppId: stopIds[index] })) }; }
        catch (reason) { results[index] = { status: 'rejected', reason }; }
      }
    }));
    let positionResult, positionError;
    const positionOutcome = await positionPromise;
    positionResult = positionOutcome.value; positionError = positionOutcome.error;
    const estimates = [], errors = [], receiptTimes = [], stopDiagnostics = [];
    for (let i = 0; i < results.length; i++) {
      const item = results[i];
      if (item.status === 'rejected') { errors.push(stopIds[i]); stopDiagnostics.push({stopId:stopIds[i], status:'unavailable'}); continue; }
      const time = Date.parse(item.value.meta.receivedAt);
      if (item.value.meta.cache === 'stale' || !Array.isArray(item.value.data) || !Number.isFinite(time) || time > now() || now() - time > maxAgeMs) { errors.push(stopIds[i]); stopDiagnostics.push({stopId:stopIds[i], status:'stale_or_invalid'}); continue; }
      const relevant = item.value.data.filter(e => e && routes.includes(e.iIdLineaTrayecto) && e.iIdParada === stopIds[i]);
      stopDiagnostics.push({stopId:stopIds[i], status:'received', receivedAt:new Date(time).toISOString(), estimates:relevant});
      receiptTimes.push(time);
      for (const e of item.value.data) if (e && routes.includes(e.iIdLineaTrayecto) && e.iIdParada === stopIds[i]) estimates.push({ ...e, receivedAt: time });
    }
    const positionConflicts = new Set(), observedRoutes = new Map();
    if (!sampling.activeRoutes.length) positionCache.clear();
    if (positionResult && positionResult.data && typeof positionResult.data === 'object') {
      const at = Date.parse(positionResult.meta.receivedAt);
      if (Number.isFinite(at) && at <= now() && now() - at <= maxAgeMs) for (const route of routes) for (const v of (Array.isArray(positionResult.data[route]) ? positionResult.data[route] : [])) {
        if (v.sCostado && Number.isFinite(v.dLat) && Number.isFinite(v.dLong)) {
          const id = String(v.sCostado);
          if (observedRoutes.has(id) && observedRoutes.get(id) !== route) positionConflicts.add(id);
          observedRoutes.set(id, route);
          positionCache.set(id, {route, vehicle:v, at});
        }
      }
    }
    for (const id of positionConflicts) positionCache.delete(id);
    for (const [id, value] of positionCache) if (!sampling.activeRoutes.includes(value.route) || now() - value.at > maxAgeMs) positionCache.delete(id);
    const positions = {};
    for (const item of positionCache.values()) (positions[item.route] ??= []).push(item.vehicle);
    if (positionResult && (!positionResult.data || typeof positionResult.data !== 'object' ||
        Array.isArray(positionResult.data) || positionResult.meta.cache === 'stale')) {
      positionError = new Error('invalid_or_stale_positions');
      positionCache.clear();
    }
    const matches = associate(snapshot, estimates, { maxDelay, margin, maxSpread, minStops, minSpanSeconds });
    matchVehicles(matches, positions, snapshot, distanceTolerance);
    const positionReceipts = new Map();
    if (positionResult && !positionError && positionResult.meta.cache !== 'stale') {
      for (const values of Object.values(positionResult.data)) for (const v of (Array.isArray(values)?values:[])) {
        const id = String(v.sCostado), retained = positionCache.get(id);
        if (retained) positionReceipts.set(id, retained.at);
      }
    }
    if (inferenceMode !== 'disabled') {
      tracker.observe(matches,{now:now(),generation,positionReceipts});
      if(errors.length||positionError){
        tracker.clear();
        for(const m of matches)m.inference={status:'abstained',reasons:['partial_or_failed_upstream']};
      }
    }
    // One immutable record is shared by both output lanes. A verified
    // OPR crosswalk alone never authorizes a vehicle identity.
    const records=new Map();
    for(const match of matches){
      const links=verifiedLinks.filter(l=>l.routeId===match.routeId&&
        l.operationalId===match.operationalTripId&&typeof l.evidence==='string'&&l.evidence.trim());
      const direct=links.length===1?verifiedCandidate(snapshot,match,links[0],{maxDelay,maxSpread}):null;
      const c=direct||match.candidates[0];
      if(!c||!direct&&match.status!=='candidate')continue;
      const times=match.observations.map(o=>o.receivedAt);
      const fresh=!errors.length&&times.every(t=>Number.isFinite(t)&&t<=now()&&now()-t<=maxAgeMs)&&
        Math.max(...times)-Math.min(...times)<=30000&&c.serviceDaySafe;
      const verified=fresh&&!!direct;
      const inferred=links.length===0&&inferenceMode==='publish'&&match.inference?.status==='confirmed_in_shadow';
      if(!verified&&!inferred){match.status='unverified';match.reason=links.length?'conflicting_verified_links':'no_verified_crosswalk';continue;}
      if(verified){match.candidates=[c];match.status='verified_crosswalk';}
      const vehicleId=!verified&&inferenceMode==='publish'&&match.inference?.status==='confirmed_in_shadow'?match.inferredVehicleId:null;
      const record={generation,lineId:snapshot.line.iIdLinea,routeId:match.routeId,serviceDate:c.serviceDate,
        tripId:c.tripId,operationalId:match.operationalTripId,vehicleId,receivedAt:Math.min(...match.observations.map(o=>o.receivedAt)),
        positionAt:positionReceipts.get(vehicleId),position:vehicleId?structuredClone(match.positionEvidence):null};
      record.id=createHash('sha256').update(JSON.stringify([recordRevision,record])).digest('hex');
      records.set(match.key,deepFreeze(record));
      match.association=record;
    }
    const claims=new Map(),vehicles=new Map();
    for(const r of records.values()){
      claims.set(r.tripId,(claims.get(r.tripId)||0)+1);
      if(r.vehicleId)vehicles.set(r.vehicleId,(vehicles.get(r.vehicleId)||0)+1);
    }
    for(const m of matches)if(m.association&&(claims.get(m.association.tripId)>1||
        m.association.vehicleId&&vehicles.get(m.association.vehicleId)>1)){
      records.delete(m.key);delete m.association;m.status='ambiguous';m.reason='shared_identity';
    }
    associationRecords=records;
    return { date, generation, snapshot, checked, matches, positions, predictions:makeStopPredictions(snapshot, estimates, checked), errors, receiptTimes, stopDiagnostics, positionCache, positionError, stopCount: stopIds.length, activeRouteCount:sampling.activeRoutes.length, sampledStops:stopIds, lineId: snapshot.line.iIdLinea };
  }
  let inflight, last, lastAt;
  async function current() {
    if (last && responseCacheMs > 0 && now() - lastAt < Math.min(responseCacheMs,maxAgeMs) &&
        last.date === dateFormatter.format(new Date(now()))) return last;
    if (!inflight) inflight = refresh().then(data => {
      last = data; lastAt = now(); return data;
    }).catch(error=>{invalidateAssociations();last=null;throw error;}).finally(() => { inflight = null; });
    return inflight;
  }
  async function positionPlan() {
    const {snapshot}=await loadServicePlan();
    const {activeRoutes}=selectEstimationStops(snapshot,routes,now(),realtimeSampling);
    return {lineId:snapshot.line.iIdLinea,activeRoutes};
  }
  function invalidateVehicle(id){
    for(const [key,r] of associationRecords)if(r.vehicleId===id){
      associationRecords.delete(key);
      const m=last?.matches.find(x=>x.key===key);
      if(m){delete m.association;m.inference={status:'abstained',reasons:['position_conflict_or_missing']};}
    }
  }
  function positionOutput(plan,result) {
        if (result) {
          const receivedAt = Date.parse(result.meta.receivedAt);
          if (result.meta.cache === 'stale' || !Number.isFinite(receivedAt) || receivedAt > now() ||
            now() - receivedAt > maxAgeMs || !result.data || typeof result.data !== 'object' || Array.isArray(result.data))
            {for(const r of [...associationRecords.values()])if(r.vehicleId)invalidateVehicle(r.vehicleId);
              throw new Error('positions_unavailable');}
        }
        const associations=new Map();
        const vehicles=new Map(),conflicts=new Set(),linked=new Set(),at=result?Date.parse(result.meta.receivedAt):now();
        const today=dateFormatter.format(new Date(now()));
        for(const route of plan.activeRoutes)for(const v of (Array.isArray(result?.data?.[route])?result.data[route]:[])){
          if(!v||!v.sCostado||!Number.isFinite(v.dLat)||!Number.isFinite(v.dLong)||
             Math.abs(v.dLat)>90||Math.abs(v.dLong)>180)continue;
          const id=String(v.sCostado);
          if(vehicles.has(id)){conflicts.add(id);continue;}
          const vehicle={vehicle:{id},trip:{routeId:plan.lineId},position:{latitude:v.dLat,longitude:v.dLong}};
          const records=[...associationRecords.values()].filter(r=>r.vehicleId===id&&r.routeId===route&&
            r.lineId===plan.lineId&&r.serviceDate===today&&last?.date===today&&r.generation===last?.generation&&
            Number.isFinite(r.positionAt)&&r.positionAt<=at&&at-r.positionAt<=maxAgeMs&&now()-r.receivedAt<=maxAgeMs);
          if(records.length===1){
            const r=records[0],trip=last.snapshot?.trips.find(t=>t.trip.iIdLineaTrayecto===route&&
              t.trip.iIdExpedicion+'@'+(t.serviceDate||today).replaceAll('-','')===r.tripId);
            const projections=trip?project(v,trip.shape):[];
            const compatible=projections.filter(p=>r.position&&p.progress>=r.position.progress-30&&
              p.progress-r.position.progress<=Math.min(400,40*(at-r.positionAt)/1000+30));
            if(compatible.length===1&&isAssociationCurrent(r.id)){
              vehicle.trip={routeId:r.lineId,tripId:r.tripId,startDate:r.serviceDate.replaceAll('-','')};
              associations.set(id,r.id);linked.add(id);
            }
          }
          vehicles.set(id,{id,vehicle});
        }
        for(const r of [...associationRecords.values()])if(r.vehicleId&&r.lineId===plan.lineId&&
          (!plan.activeRoutes.includes(r.routeId)||!linked.has(r.vehicleId)||conflicts.has(r.vehicleId)))invalidateVehicle(r.vehicleId);
        const entity=[...vehicles.values()].filter(v=>!conflicts.has(v.id));
        const message = {header:{gtfsRealtimeVersion:'2.0', incrementality:0, timestamp:Math.floor(now()/1000)}, entity};
        const headers = {'content-type':'application/x-protobuf','cache-control':'no-store',
          'X-Coverage':'unknown','X-Vehicle-Timestamp-Source':'unknown',
          'X-Received-At':result ? result.meta.receivedAt : new Date(now()).toISOString(),
          'X-Observation-Type':result ? 'reception' : 'schedule-inactive'};

    return {buffer:Buffer.from(gtfs.transit_realtime.FeedMessage.encode(message).finish()),headers,associations};
  }
  async function serve(req, res, path) {
    if (req.method !== 'GET') { res.writeHead(405); res.end(); return; }
    try {
      // Positions are useful without a trip association. Avoid querying every stop
      // when no verified crosswalk can provide a trip link.
      if (path === 'vehicle-positions') {
        const plan=await positionPlan();
        const result=plan.activeRoutes.length?await positionsFor(plan.activeRoutes):null;
        const out=positionOutput(plan,result);
        res.setAssociations?.(out.associations);
        res.writeHead(200,out.headers);res.end(out.buffer);return;
      }
      const data = await current();
      if (path === 'diagnostics') {
        res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
        res.end(JSON.stringify({ date: data.date, coverage:'unknown',
          tripUpdatesPublished:data.matches.filter(m => m.association).length,
          inferenceMode, thresholds:{maxDelay, margin, maxSpread, minStops, minSpanSeconds, ...inferenceOptions},
          errors: data.errors, activeRouteCount:data.activeRouteCount, sampledStopCount:data.stopCount, stops:data.stopDiagnostics, matches: data.matches, positions: [...data.positionCache.values()].map(x => ({ route: x.route, vehicle: x.vehicle, receivedAt: new Date(x.at).toISOString(), measuredAt: null })) })); return;
      }
      if (path === 'trip-updates' && data.stopCount && data.errors.length === data.stopCount)
        throw new Error('estimations_unavailable');
      if (path === 'vehicle-positions' && data.positionError && !data.positionCache.size)
        throw new Error('positions_unavailable');
      const entities = [], associations=new Map();
      if (path === 'trip-updates') for (const match of data.matches.filter(m => m.association&&isAssociationCurrent(m.association.id))) {
        const candidate = match.candidates[0];
        associations.set(`${match.routeId}:${match.operationalTripId}:${candidate.serviceDate}`,match.association.id);
        entities.push({ id: `${match.routeId}:${match.operationalTripId}:${candidate.serviceDate}`, tripUpdate: { trip: { tripId: candidate.tripId, routeId: data.lineId, startDate: candidate.serviceDate.replaceAll('-', ''), scheduleRelationship: 0 }, ...(match.association.vehicleId ? {vehicle:{id:match.association.vehicleId}} : {}), stopTimeUpdate: candidate.stops.sort((a,b) => a.sequence - b.sequence).map(stop => { const u = candidate.updates.find(update => update.sequence === stop.sequence); return u ? { stopId: data.checked.stopCodes.get(stop.stopId), stopSequence: stop.sequence, arrival: { time: Math.floor(u.estimated / 1000), delay: Math.round(u.delay) } } : { stopId: data.checked.stopCodes.get(stop.stopId), stopSequence: stop.sequence, scheduleRelationship: 2 /* NO_DATA */ }; }) } });
      }
      res.setAssociations?.(associations);
      const message = { header: { gtfsRealtimeVersion: '2.0', incrementality: 0, timestamp: Math.floor(now() / 1000) }, entity: entities };
      const encoded = gtfs.transit_realtime.FeedMessage.encode(message).finish();
      res.writeHead(200, { 'content-type': 'application/x-protobuf', 'cache-control': 'no-store', 'X-Coverage': data.errors.length ? 'partial' : 'unknown', 'X-Vehicle-Timestamp-Source': receptionTimestamp ? 'reception' : 'unknown',
        'X-Received-At':new Date(data.receiptTimes.length ? Math.min(...data.receiptTimes) : lastAt).toISOString(),
        'X-Observation-Type':data.receiptTimes.length ? 'reception' : 'schedule-inactive' }); res.end(encoded);
    } catch (error) {
      invalidateAssociations();
      res.writeHead(503, { 'content-type': 'application/json', 'cache-control': 'no-store' }); res.end(JSON.stringify({ error: 'feed_unavailable', detail: error.message }));
    }
  }
  return { serve, current, interestPlan, certificationPlan, positionPlan, positionOutput, isAssociationCurrent, invalidateAssociations, cachedStopPredictions:()=>last?.predictions ?? [] };
}
