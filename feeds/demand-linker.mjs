// Experimental demand-only observation connector. No transport dependency.
import {gtfsService} from './gtfs-time.mjs';
import gtfs from 'gtfs-realtime-bindings';
import {associate,matchVehicles} from './line-feed.mjs';
import {createInferenceTracker} from './inference.mjs';
const codec=gtfs.transit_realtime.FeedMessage;
const UUID=/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const DAY=/^\d{4}-\d{2}-\d{2}$/;
const dateFormatter=new Intl.DateTimeFormat('sv-SE',{timeZone:'Europe/Madrid',year:'numeric',month:'2-digit',day:'2-digit'});
const vehicleId=v=>v&&['string','number'].includes(typeof v.sCostado)&&String(v.sCostado).length>0&&String(v.sCostado).length<=128?String(v.sCostado):null;
const ETA='stop-predictions', GPS='vehicle-positions';
const idKey=x=>JSON.stringify([x.kind,x.id]);
export function createDemandLinker({mode='disabled',now=Date.now,maxAgeMs=90000,maxLines=64}={}){
 if(!['disabled','shadow','publish'].includes(mode))throw Error('invalid_demand_link_mode');
 const lines=new Map(),failedKeys=new Map();let cohort=null,uncertainUntil=0;const counters={rounds:0,confirmed:0,abstained:0,invalidated:0};
 function reset(p){const k=p?JSON.stringify([p.generationId,p.staticSha256]):null;if(cohort!==k){cohort=k;lines.clear();failedKeys.clear();uncertainUntil=0;}}
 function fresh(x,t){return Number.isFinite(x.at)&&x.at<=t&&t-x.at<=maxAgeMs;}
 function invalidate(route,clear=false){const s=lines.get(route);if(s){s.records=[];counters.invalidated++;if(clear){s.tracker.clear();s.roundAt=null;s.keys=[];}}}
 function invalidateSource(kind,id){
  const k=idKey({kind,id}),t=now();for(const [key,at] of failedKeys)if(t-at>maxAgeMs)failedKeys.delete(key);
  if(failedKeys.size>=2048&&!failedKeys.has(k))uncertainUntil=Math.max(uncertainUntil,t+maxAgeMs);else failedKeys.set(k,t);
  for(const [route,s] of lines)if(s.latest.has(k)||s.keys.includes(k))invalidate(route,true);
 }
 function sourceChanged(kind,id,entry,prior){
  const k=idKey({kind,id});const contradiction=prior?.at===entry.at&&JSON.stringify(prior.data)!==JSON.stringify(entry.data);
  for(const [route,s] of lines)if(s.latest.has(k)&&(s.latest.get(k)!==entry.at||contradiction)){
    const negative=!entry.data.length||kind===ETA&&!entry.data.some(v=>v.bReal===true)||contradiction;
    invalidate(route,negative);
  }
  if(contradiction)invalidateSource(kind,id);
  else if(failedKeys.has(k)&&entry.at>failedKeys.get(k))failedKeys.delete(k);
  return !contradiction;
 }
 function stateFor(route){if(!lines.has(route)){if(lines.size>=maxLines){lines.delete(lines.keys().next().value);uncertainUntil=Math.max(uncertainUntil,now()+maxAgeMs); }lines.set(route,{tracker:createInferenceTracker({maxAgeMs}),latest:new Map(),claims:[],roundAt:null,keys:[],records:[]});}return lines.get(route);}
 function observe(p,route,plan,samples){
  if(mode==='disabled')return;reset(p);const t=now();const state=stateFor(route);
  if(!plan?.snapshot||plan.snapshot.line.iIdLinea!==route||!plan.checked?.stopCodes||!p.expected.includes(route)){invalidate(route,true);return;}
  if(samples.length>64||samples.reduce((n,x)=>n+(Array.isArray(x.data)?x.data.length:0),0)>1024||plan.snapshot.trips.length>4096){uncertainUntil=Math.max(uncertainUntil,t+maxAgeMs);invalidate(route,true);return;}
  const knownShapes=new Set(plan.snapshot.trips.map(x=>x.trip.iIdLineaTrayecto));
  const knownStops=new Set(plan.snapshot.trips.flatMap(x=>x.arrivals.map(a=>a.iIdParada)));
  const entries=samples.filter(x=>fresh(x,t)&&(!failedKeys.has(idKey(x))||x.at>failedKeys.get(idKey(x)))&&(x.kind===ETA?knownStops.has(x.id):x.kind===GPS&&knownShapes.has(x.id)));
  state.claims=entries.flatMap(x=>x.kind===GPS?x.data.filter(v=>vehicleId(v)&&Number.isFinite(v.dLat)&&Number.isFinite(v.dLong)).map(v=>({kind:GPS,id:vehicleId(v),shape:x.id,route,at:x.at})):x.data.filter(v=>v.bReal===true&&knownShapes.has(v.iIdLineaTrayecto)&&v.iIdExpedicionOPR).map(v=>({kind:ETA,id:v.iIdExpedicionOPR,shape:v.iIdLineaTrayecto,route,at:x.at})));
  const latest=new Map(entries.map(x=>[idKey(x),x.at]));
  // Repeated cache receipts do not make a new physical round.
  const changed=entries.some(x=>state.latest.get(idKey(x))!==x.at)||[...state.latest.keys()].some(k=>!latest.has(k));
  if(!changed)return;state.latest=latest;invalidate(route,false);
  if(state.roundAt!==null&&t-state.roundAt>maxAgeMs){state.tracker.clear();state.roundAt=null;state.keys=[];}
  // A new empty/invalid receipt replacing a baseline key is negative evidence.
  if(entries.some(x=>state.keys.includes(idKey(x))&&(!x.data.length||x.kind===ETA&&!x.data.some(v=>v.bReal===true)))){
    invalidate(route,true);return;
  }
  const times=entries.map(x=>x.at);if(!times.length||!entries.some(x=>x.kind===GPS)||entries.filter(x=>x.kind===ETA).length<3)return;
  const earliest=Math.min(...times),latestAt=Math.max(...times);
  if(latestAt-earliest>30000||state.roundAt!==null&&earliest-state.roundAt<15000)return;
  // Bound CPU and ensure one shape/vehicle claim. Reject truncated/conflicting
  // observations rather than selecting a convenient subset.
  const estimates=[],positions={},receipts=new Map(),vehicles=new Map(),bad=new Set();
  for(const x of entries){if(x.kind===ETA){for(const row of x.data)if(row.bReal===true&&row.iIdParada===x.id&&knownShapes.has(row.iIdLineaTrayecto)&&Number.isFinite(row.iMetros)&&row.iMetros>=0)estimates.push({...row,receivedAt:x.at});}
   else{positions[x.id]=[];for(const row of x.data){const vid=vehicleId(row);if(!vid||!Number.isFinite(row.dLat)||!Number.isFinite(row.dLong)||Math.abs(row.dLat)>90||Math.abs(row.dLong)>180)continue;
    if(vehicles.has(vid))bad.add(vid);vehicles.set(vid,x.id);positions[x.id].push(row);receipts.set(vid,x.at);}}}
  if(estimates.length>512||vehicles.size>256||plan.snapshot.trips.length>4096){invalidate(route,true);return;}
  for(const rows of Object.values(positions))for(let i=rows.length-1;i>=0;i--)if(bad.has(String(rows[i].sCostado)))rows.splice(i,1);
  const matches=associate(plan.snapshot,estimates);matchVehicles(matches,positions,plan.snapshot,800);
  state.tracker.observe(matches,{now:t,generation:cohort,positionReceipts:receipts});state.roundAt=latestAt;state.keys=[...latest.keys()];counters.rounds++;
  for(const m of matches){if(m.inference?.status!=='confirmed_in_shadow'){counters.abstained++;continue;}
    const c=m.candidates[0],trip=plan.snapshot.trips.find(x=>x.trip.iIdExpedicion+'@'+(x.serviceDate||plan.snapshot.date).replaceAll('-','')===c.tripId&&x.trip.iIdLineaTrayecto===m.routeId);
    if(!trip||!UUID.test(trip.trip.iIdExpedicion)||!UUID.test(route)||!DAY.test(c.serviceDate)||!c.serviceDaySafe||!m.inferredVehicleId||!m.positionEvidence)continue;
    const updates=c.updates.filter(u=>Number.isInteger(u.sequence)&&Number.isFinite(u.estimated)&&u.estimated>=t&&Number.isFinite(u.delay)&&plan.checked.stopCodes.has(u.stopId)).sort((a,b)=>a.sequence-b.sequence);
    if(updates.length<1||new Set(updates.map(x=>x.sequence)).size!==updates.length)continue;
    const descriptor={tripId:c.tripId,routeId:route,startDate:gtfsService(c.serviceDate,c.start).date,scheduleRelationship:0};
    const rec={tripId:c.tripId,routeId:route,shapeId:m.routeId,serviceDate:c.serviceDate,end:c.end,operationalId:m.operationalTripId,vehicleId:m.inferredVehicleId,at:earliest,positionAt:receipts.get(m.inferredVehicleId),descriptor,
      updates:updates.map(u=>({stopId:plan.checked.stopCodes.get(u.stopId),stopSequence:u.sequence,arrival:{time:Math.floor(u.estimated/1000),delay:Math.round(u.delay)}})),position:{latitude:m.positionEvidence.lat,longitude:m.positionEvidence.lon}};
    state.records.push(rec);counters.confirmed++;
  }
 }
 function records(p){reset(p);const t=now();if(t<uncertainUntil)return [];const all=[...lines.values()].flatMap(x=>x.records).filter(x=>fresh(x,t)&&fresh({at:x.positionAt},t)&&x.serviceDate===dateFormatter.format(new Date(t))&&t<=x.end+1200000);const trips=new Map(),vehicles=new Map(),oprs=new Map();for(const x of all){for(const [m,k] of [[trips,x.tripId],[vehicles,x.vehicleId],[oprs,x.operationalId]])m.set(k,(m.get(k)||0)+1);}
  const claims=[...lines.values()].flatMap(x=>x.claims).filter(x=>fresh(x,t));
  return all.filter(x=>trips.get(x.tripId)===1&&vehicles.get(x.vehicleId)===1&&oprs.get(x.operationalId)===1&&
    !claims.some(c=>((c.kind===GPS&&c.id===x.vehicleId)||(c.kind===ETA&&c.id===x.operationalId))&&(c.route!==x.routeId||c.shape!==x.shapeId))); }
 function feed(p,kind){const all=mode==='publish'?records(p):[];const selected=kind==='trip-updates'?all.map(x=>({...x,updates:x.updates.filter(u=>Number(u.arrival.time)*1000>=now())})).filter(x=>x.updates.length):all;const entity=selected.map(x=>kind==='trip-updates'?{id:x.tripId,tripUpdate:{trip:x.descriptor,vehicle:{id:x.vehicleId},stopTimeUpdate:x.updates}}:{id:x.tripId,vehicle:{trip:x.descriptor,vehicle:{id:x.vehicleId},position:x.position}});
  return Buffer.from(codec.encode({header:{gtfsRealtimeVersion:'2.0',incrementality:0,timestamp:Math.floor(now()/1000)},entity}).finish());}
 return {observe,reset,invalidate,invalidateSource,sourceChanged,feed,status:()=>({mode,...counters,trackedLines:lines.size})};
}
