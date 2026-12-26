import path from 'node:path';
import { timingSafeEqual } from 'node:crypto';
import gtfs from 'gtfs-realtime-bindings';
import { freshStopPredictions } from './stop-predictions.mjs';
import {createDemandLinker} from './demand-linker.mjs';

const UUID=/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const HEX=/^[0-9a-f]{64}$/;
const ETA='stop-predictions', GPS='vehicle-positions';
const codec=gtfs.transit_realtime.FeedMessage;
const key=(kind,id)=>kind+':'+id;
const contextKey=(kind,route,id)=>JSON.stringify([kind,route,id]);
const validIds=ids=>Array.isArray(ids)&&ids.length>=1&&ids.length<=8&&ids.every(id=>typeof id==='string'&&UUID.test(id))&&new Set(ids).size===ids.length;
const err=(status,error)=>({status,body:{error}});
function requestValid(r){
  if(!r||r.version!==1||typeof r.routeId!=='string'||!UUID.test(r.routeId)||
    (r.staticSha256!==undefined&&(typeof r.staticSha256!=='string'||!HEX.test(r.staticSha256))))return false;
  if(r.kind===ETA){
    const allowed=['version','kind','routeId','staticSha256','stopIds','shapeIds','cacheOnly','admissionClass'];
    if(Object.keys(r).some(k=>!allowed.includes(k))||!validIds(r.stopIds))return false;
    if(r.shapeIds!==undefined&&(!validIds(r.shapeIds)||r.shapeIds.length!==1))return false;
    if(r.cacheOnly!==undefined&&r.cacheOnly!==true)return false;
    if(r.admissionClass!==undefined&&r.admissionClass!=='auxiliary')return false;
    if((r.cacheOnly===true||r.admissionClass==='auxiliary')&&(!HEX.test(r.staticSha256||'')||!r.shapeIds))return false;
    if(r.admissionClass==='auxiliary'&&(r.cacheOnly||r.stopIds.length!==1))return false;
    return true;
  }
  const allowed=['version','kind','routeId','staticSha256','shapeIds','cacheOnly'];
  return !Object.keys(r).some(k=>!allowed.includes(k))&&r.kind===GPS&&(r.shapeIds===undefined||validIds(r.shapeIds))&&
    (r.cacheOnly===undefined||r.cacheOnly===true&&HEX.test(r.staticSha256||'')&&r.shapeIds?.length===1);
}
function tokenMatches(provided,token){
  if(!token)return true; // Deploy behind private ingress if no token configured.
  if(typeof provided!=='string')return false;
  const a=Buffer.from(provided),b=Buffer.from('Bearer '+token);
  return a.length===b.length&&timingSafeEqual(a,b);
}
function receipt(result, now, maxAgeMs){
  const at=Date.parse(result?.meta?.receivedAt);
  return ['fresh','refreshed'].includes(result?.meta?.cache)&&Number.isFinite(at)&&at<=now&&now-at<=maxAgeMs?at:null;
}
function boundedSet(map,k,v,max){
  map.delete(k);map.set(k,v);
  while(map.size>max)map.delete(map.keys().next().value);
}
function uniquePositions(rows) {
  const found=new Map(), conflict=new Set();
  for(const row of rows){
    if(found.has(row.vehicleId)){
      const old=found.get(row.vehicleId);
      if(old.routeId!==row.routeId||old.shapeId!==row.shapeId||old.latitude!==row.latitude||old.longitude!==row.longitude)conflict.add(row.vehicleId);
    }else found.set(row.vehicleId,row);
  }
  return [...found].filter(([id])=>!conflict.has(id)).map(([,row])=>row);
}
// A successful empty GPS observation is distinct from a malformed or conflicting
// payload. Ordinary GPS serving is unchanged; exact cache-only readers use this
// quality bit to avoid treating filtered invalid data as proof of absence.
function validGpsPayload(values){
  const ids=new Map();
  for(const x of values){
    if(!x||!x.sCostado||!['string','number'].includes(typeof x.sCostado)||typeof x.sCostado==='number'&&!Number.isFinite(x.sCostado)||!String(x.sCostado).trim()||String(x.sCostado).length>128||
      !Number.isFinite(x.dLat)||!Number.isFinite(x.dLong)||Math.abs(x.dLat)>90||Math.abs(x.dLong)>180)return false;
    const id=String(x.sCostado),old=ids.get(id);
    if(old&&(old.dLat!==x.dLat||old.dLong!==x.dLong))return false;
    ids.set(id,x);
  }
  return true;
}
export function createDemandRT({getPublishedInputs,getLineFeed,fetchEstimates,fetchPositions,
  getBudgetStatus=()=>({}),now=Date.now,token='',vpEnabled=true,predictionsEnabled=true,
  ttlMs=60000,maxAgeMs=90000,queueExpiryMs=20000,negativeMs=30000,batchMs=200,
  maxQueue=128,maxEntries=512,maxContexts=1024,requestRate=120,linkMode='disabled'}={}) {
  if(!Number.isInteger(ttlMs)||ttlMs<1000||ttlMs>90000||!Number.isInteger(maxAgeMs)||maxAgeMs<ttlMs||maxAgeMs>90000||
    !Number.isInteger(queueExpiryMs)||queueExpiryMs<1000||queueExpiryMs>60000||
    !Number.isInteger(negativeMs)||negativeMs<1000||negativeMs>300000||
    !Number.isInteger(maxQueue)||maxQueue<1||maxQueue>128||
    !Number.isInteger(maxEntries)||maxEntries<maxQueue||maxEntries>2048||
    !Number.isInteger(maxContexts)||maxContexts<maxQueue||maxContexts>4096||
    !Number.isInteger(requestRate)||requestRate<1||requestRate>10000||
    !Number.isInteger(batchMs)||batchMs<0||batchMs>1000)throw Error('invalid_demand_limits');
  let generation=null,stopped=false,busy=false,timer=null,rateWindow=-1,rateCount=0;
  let counters={interests:0,queued:0,coalesced:0,expired:0,failed:0,stopRefreshes:0,positionRefreshes:0};
  const linker=createDemandLinker({mode:linkMode,now,maxAgeMs});
  const raw=new Map(), materialized=new Map(), pending=new Map(), attempts=new Map();
  function same(a,b){return !!a&&!!b&&a.generationId===b.generationId&&a.staticSha256===b.staticSha256;}
  function reset(p){if(!same(generation,p)){generation=p;raw.clear();materialized.clear();pending.clear();linker.reset(p);}}
  async function current(){
    try{const p=await getPublishedInputs();
      if(!p?.generationId||!HEX.test(p.staticSha256||'')||!Array.isArray(p.expected))throw Error('invalid_generation');
      reset(p);return p;
    }catch{reset(null);throw Error('aggregate_unavailable');}
  }
  function budgetError(){
    const b=getBudgetStatus(),t=now();
    if(b.blocked)return 'origin_access_blocked';
    if(Number.isFinite(b.cooldownUntil)&&b.cooldownUntil>t)return 'origin_cooldown';
    if(b.configured===false)return 'origin_budget_unconfigured';
    if(b.available===false)return 'origin_budget_unavailable';
    if(b.remaining?.total===0||b.remaining?.realtime===0||b.limits?.total===0||b.limits?.realtime===0)return b.mode==='rate'?'origin_rate_limited':'origin_budget_exhausted';
    return null;
  }
  const throttled=code=>['origin_cooldown','origin_budget_exhausted','origin_rate_limited','origin_auxiliary_rate_limited','origin_auxiliary_priority','origin_auxiliary_budget_exhausted'].includes(code);
  function auxError(){const b=getBudgetStatus();if((b.auxiliary?.remaining??0)>0)return null;
    return b.mode==='rate'?(b.rate?.auxiliary?.normalBusy?'origin_auxiliary_priority':'origin_auxiliary_rate_limited'):'origin_auxiliary_budget_exhausted';}
  function throttleMetadata(code){
    const b=getBudgetStatus();if(b.mode!=='rate')return {};
    const value=code==='origin_auxiliary_priority'?null:code==='origin_auxiliary_rate_limited'?b.rate?.auxiliaryNextAvailableAt:
      code==='origin_rate_limited'?b.rate?.nextAvailableAt:null;
    return typeof value==='string'?{retryAt:value}:{};
  }
  async function planFor(p,request){
    if(!p.expected.includes(request.routeId))return null;
    const {feed,directory}=await getLineFeed(request.routeId);
    if(path.basename(directory)!==p.lineGenerations[request.routeId])throw Error('line_generation_mismatch');
    return await feed.interestPlan(request);
  }
  const ageOk=x=>x&&Number.isFinite(x.at)&&x.at<=now()&&now()-x.at<=maxAgeMs;
  function rowsFor(kind,route,id,plan,entry){
    if(!ageOk(entry))return [];
    if(kind===ETA)return freshStopPredictions(plan.predictions(id,entry.data,entry.at),now(),maxAgeMs);
    const rows=[];
    for(const v of entry.data){
      if(!v||!v.sCostado||!Number.isFinite(v.dLat)||!Number.isFinite(v.dLong)||Math.abs(v.dLat)>90||Math.abs(v.dLong)>180)continue;
      rows.push({routeId:route,shapeId:id,vehicleId:String(v.sCostado),latitude:v.dLat,longitude:v.dLong,receivedAt:new Date(entry.at).toISOString(),ageSeconds:Math.floor((now()-entry.at)/1000)});
    }
    return uniquePositions(rows);
  }
  function materialize(kind,route,id,plan,entry){
    const rows=rowsFor(kind,route,id,plan,entry);
    boundedSet(materialized,contextKey(kind,route,id),{kind,route,id,at:entry.at,rows,sourceValid:entry.sourceValid,realShapes:entry.realShapes,scopedAt:entry.scopedAt,failureAt:entry.failureAt,failureReason:entry.failureReason},maxContexts);
    return rows;
  }
  function schedule(){
    if(stopped||busy||timer||!pending.size)return;
    timer=setTimeout(()=>{timer=null;void drain();},batchMs);timer.unref?.();
  }
  function failure(k,reason='source_error'){
    const at=now();guard(k,at+negativeMs,reason);counters.failed++;
    // A newer failed refresh supersedes a successful empty receipt as proof
    // for auxiliary admission, even after the negative retry guard expires or
    // another normal read re-materializes the still-age-valid raw receipt.
    const mark=entry=>{if(entry&&entry.at<=at){entry.failureAt=at;entry.failureReason=reason;}};
    mark(raw.get(k));
    for(const entry of materialized.values())if(key(entry.kind,entry.id)===k)mark(entry);
    if(linkMode!=='disabled'){const split=k.indexOf(':');linker.invalidateSource(k.slice(0,split),k.slice(split+1));}
  }
  function preserveFailure(k,entry){
    const keep=old=>{if(Number.isFinite(old?.failureAt)&&old.failureAt>=entry.at&&
      (!Number.isFinite(entry.failureAt)||old.failureAt>entry.failureAt)){
      entry.failureAt=old.failureAt;entry.failureReason=old.failureReason;
    }};
    keep(raw.get(k));
    for(const old of materialized.values())if(key(old.kind,old.id)===k)keep(old);
  }
  // Distinct keys cannot be silently evicted from the admission guard before
  // their minimum retry interval. Saturation fails closed rather than bypassing TTL.
  function pruneAttempts(){for(const [k,v] of attempts)if(v.next<=now())attempts.delete(k);}
  function guard(k,until,reason='retry_guard'){
    pruneAttempts();
    if(!attempts.has(k)&&attempts.size>=maxEntries*4)return false;
    attempts.set(k,{next:until,reason});return true;
  }
  async function drain(){
    if(busy||stopped)return;busy=true;
    try{
      while(!stopped&&pending.size){
        const p=await current().catch(()=>null);
        if(!p)break;
        const blocked=budgetError();
        if(blocked){for(const [k] of pending)failure(k,blocked);pending.clear();break;}
        const rateMode=getBudgetStatus().mode==='rate',all=[...pending.values()];
        // In rate mode ordinary stop/GPS demand always precedes a queued
        // auxiliary. Legacy daily mode retains its original FIFO behavior.
        const first=(rateMode?all.find(j=>j.admissionClass!=='auxiliary'):null)??all[0];if(!first)break;
        const group=all.filter(j=>j.kind===first.kind&&(!rateMode||first.admissionClass==='auxiliary'||j.admissionClass!=='auxiliary')).slice(0,first.kind===GPS?16:1);
        const active=[];
        for(const j of group){
          if(j.expiry<=now()){pending.delete(j.key);counters.expired++;continue;}
          const valid=[];
          for(const context of j.contexts.values()){
            const req={kind:j.kind,routeId:context.route,...(j.kind===ETA?{stopIds:[j.id],...(context.shapeIds?{shapeIds:context.shapeIds}:{})}:{shapeIds:[j.id]})};
            try{const plan=await planFor(p,req);if(plan?.active.includes(j.id))valid.push({...context,plan});}catch{}
          }
          if(!valid.length){pending.delete(j.key);continue;}
          j.contexts=new Map(valid.map(x=>[x.route,x]));active.push(j);
        }
        if(!active.length)continue;
        if(!same(p,await current().catch(()=>null)))continue;
        if(stopped)break;
        const dispatch=active.filter(j=>{
          if(j.expiry>now())return true;
          pending.delete(j.key);counters.expired++;return false;
        });
        if(!dispatch.length)continue;
        const denied=budgetError();if(denied){for(const j of dispatch){failure(j.key,denied);pending.delete(j.key);}continue;}
        // A normal request may have arrived while local scope validation was
        // awaiting; let it dispatch first before freezing auxiliary evidence.
        if(rateMode&&dispatch.every(j=>j.admissionClass==='auxiliary')&&[...pending.values()].some(j=>j.admissionClass!=='auxiliary'))continue;
        if(dispatch.every(j=>j.admissionClass==='auxiliary')){const deniedAux=auxError();if(deniedAux){for(const j of dispatch){failure(j.key,deniedAux);pending.delete(j.key);}continue;}}

        try{
          let result;
          const deadline=Math.min(...dispatch.map(j=>j.expiry));
          // Freeze the class and actual normal scopes before the physical call.
          // Late joiners may receive the shared response but cannot create or
          // widen matcher evidence, or relabel an already-started auxiliary call.
          const dispatchProof=new Map(dispatch.map(j=>[j.key,{admissionClass:j.admissionClass,
            scopes:linkMode==='disabled'?null:new Map([...j.contexts.values()].filter(c=>c.normalInterest).map(c=>[c.route,c.linkShapeIds===null||c.linkShapeIds===undefined?null:[...c.linkShapeIds]]))}]));
          if(first.kind===ETA){counters.stopRefreshes++;result=await fetchEstimates(dispatch[0].id,deadline,dispatchProof.get(dispatch[0].key).admissionClass);}
          else{counters.positionRefreshes++;result=await fetchPositions(dispatch.map(j=>j.id),deadline);}
          if(stopped||!same(p,await current().catch(()=>null)))continue;
          const at=receipt(result,now(),maxAgeMs);
          if(at===null)throw Error('invalid_source_receipt');
          for(const j of dispatch){
            const values=j.kind===ETA?result.data:result.data?.[j.id];
            if(!Array.isArray(values)||values.length>(j.kind===ETA?256:128))throw Error('invalid_source_payload');
            // Keep only bounded public source fields; never retain arbitrary
            // response objects from the origin in demand entries.
            const data=j.kind===ETA?values.filter(x=>x&&x.iIdParada===j.id&&typeof x.iIdLineaTrayecto==='string'&&UUID.test(x.iIdLineaTrayecto)&&typeof x.iIdExpedicionOPR==='string'&&x.iIdExpedicionOPR.length<=128&&typeof x.dtHora==='string'&&x.dtHora.length<=64)
              .map(x=>({iIdParada:x.iIdParada,iIdLineaTrayecto:x.iIdLineaTrayecto,iIdExpedicionOPR:x.iIdExpedicionOPR,dtHora:x.dtHora,bReal:x.bReal===true,...(linkMode!=='disabled'&&Number.isFinite(x.iMetros)?{iMetros:x.iMetros}:{}),...(linkMode!=='disabled'&&Number.isFinite(x.iMinutos)?{iMinutos:x.iMinutos}:{})}))
              :values.filter(x=>x&&['string','number'].includes(typeof x.sCostado)&&String(x.sCostado).length<=128&&Number.isFinite(x.dLat)&&Number.isFinite(x.dLong))
              .map(x=>({sCostado:x.sCostado,dLat:x.dLat,dLong:x.dLong}));
            // Carry exact per-shape presence and receivedAt from the private
            // transport metadata. Direct injected mocks can use the existing
            // exact shape payload + receipt; live positionsFor always supplies
            // this metadata, including negative presence evidence.
            const shapeMeta=j.kind===GPS?result.meta.shapeReceipts?.[j.id]:null;
            const scopedAt=j.kind===GPS?(result.meta.shapeReceipts===undefined?at:
              shapeMeta?.present===true?receipt({meta:shapeMeta},now(),maxAgeMs):null):undefined;
            // Lookback no-ETA proof must retain full stop-response quality.
            const sourceValid=j.kind===ETA?values.every(x=>x&&x.iIdParada===j.id&&typeof x.iIdLineaTrayecto==='string'&&UUID.test(x.iIdLineaTrayecto)&&
              typeof x.bReal==='boolean'&&typeof x.dtHora==='string'&&x.dtHora.length<=64&&Number.isFinite(Date.parse(x.dtHora))&&
              typeof x.iIdExpedicionOPR==='string'&&(!x.bReal||x.iIdExpedicionOPR.trim())&&x.iIdExpedicionOPR.length<=128):scopedAt!==null&&validGpsPayload(values);
            const realShapes=j.kind===ETA?[...new Set(data.filter(x=>x.bReal).map(x=>x.iIdLineaTrayecto))]:undefined;
            const entry={data,at,sourceValid,realShapes,scopedAt};
            preserveFailure(j.key,entry);
            if(linkMode!=='disabled'){
              const prior=raw.get(j.key),valid=j.kind===ETA?sourceValid===true:data.length===values.length&&data.every(v=>String(v.sCostado).trim()&&Math.abs(v.dLat)<=90&&Math.abs(v.dLong)<=180);
              const sameReceipt=prior?.at===entry.at,contradiction=sameReceipt&&JSON.stringify(prior.data)!==JSON.stringify(entry.data);
              if(contradiction){linker.invalidateSource(j.kind,j.id);raw.delete(j.key);for(const [k,v] of materialized)if(v.kind===j.kind&&v.id===j.id)materialized.delete(k);throw Error('contradictory_source_receipt');}
              const superseded=Number.isFinite(entry.failureAt)&&entry.failureAt>=entry.at;
              // Auxiliary lookback never supplies a new positive linker round.
              // A repeat may retain eligibility, but cannot renew receipt time.
              const proof=dispatchProof.get(j.key);
              entry.linkEligible=valid&&!superseded&&proof.admissionClass!=='auxiliary'&&proof.scopes.size>0&&
                (result.meta.cache==='refreshed'&&(!prior||entry.at>prior.at)||sameReceipt&&prior.linkEligible===true);
              if(entry.linkEligible){entry.linkScopes=sameReceipt?prior.linkScopes:proof.scopes;}
              if(entry.linkEligible&&result.meta.cache==='refreshed'&&!sameReceipt)linker.sourceChanged(j.kind,j.id,entry,prior);
              else if(!entry.linkEligible||!valid||superseded)linker.invalidateSource(j.kind,j.id);
            }
            boundedSet(raw,j.key,entry,maxEntries);
            guard(j.key,at+ttlMs);
            // Context additions during transport share this receipt.
            for(const context of j.contexts.values())materialize(j.kind,context.route,j.id,context.plan,entry);
          }
          if(linkMode!=='disabled'){
            const affected=new Set([...dispatchProof.values()].filter(j=>j.admissionClass!=='auxiliary').flatMap(j=>[...j.scopes.keys()]));
            for(const route of affected){try{
              const {feed,directory}=await getLineFeed(route);
              if(path.basename(directory)!==p.lineGenerations[route]||!same(p,await current())){linker.invalidate(route,true);continue;}
              const plan=await feed.certificationPlan();if(!same(p,await current()))continue;
              const samples=[...materialized.values()].filter(x=>x.route===route).flatMap(x=>{const e=raw.get(key(x.kind,x.id));if(!e?.linkEligible||!e.linkScopes?.has(route)||Number.isFinite(e.failureAt)&&e.failureAt>=e.at)return [];const scope=e.linkScopes.get(route);return [{kind:x.kind,id:x.id,...e,data:x.kind===ETA&&scope?e.data.filter(v=>scope.includes(v.iIdLineaTrayecto)):e.data}];});
              linker.observe(p,route,plan,samples);
            }catch{linker.invalidate(route,true);}}
          }
        }catch(error){for(const j of dispatch)failure(j.key,throttled(error?.code)?error.code:'source_error');}
        finally{for(const j of dispatch)if(pending.get(j.key)===j)pending.delete(j.key);}
      }
    }finally{busy=false;schedule();}
  }
  function scopedObservations(r,p,plan){
    const shapeId=r.shapeIds[0],active=new Set(plan.active),observations=[],predictions=[];
    const matching=same(generation,p);
    for(const stopId of r.stopIds){
      const k=key(ETA,stopId),base={stopId,shapeId};
      if(!active.has(stopId)){observations.push({...base,status:'inactive',reason:'inactive_service'});continue;}
      const entry=matching?materialized.get(contextKey(ETA,r.routeId,stopId)):null;
      const job=matching?pending.get(k):null;
      const queued=job?.contexts.has(r.routeId)&&job.expiry>now();
      if(ageOk(entry)){
        const rows=freshStopPredictions(entry.rows.filter(x=>x.shapeId===shapeId&&x.stopId===stopId&&x.routeId===r.routeId),now(),maxAgeMs);
        const receivedAt=new Date(entry.at).toISOString();
        if(rows.length){predictions.push(...rows);observations.push({...base,status:'fresh',receivedAt});continue;}
        if(queued){observations.push({...base,status:'pending',reason:'queued'});continue;}
        if(Number.isFinite(entry.failureAt)&&entry.failureAt>=entry.at){
          observations.push({...base,status:'unavailable',reason:entry.failureReason||'source_error'});continue;
        }
        if(entry.sourceValid===true&&!entry.realShapes?.includes(shapeId)){
          observations.push({...base,status:'fetched_no_eta',receivedAt});continue;
        }
        observations.push({...base,status:'unavailable',reason:entry.sourceValid===true?'eta_unusable_or_expired':'source_invalid'});continue;
      }
      if(queued){observations.push({...base,status:'pending',reason:'queued'});continue;}
      const prior=matching?attempts.get(k):null;
      const auxReason=r.admissionClass==='auxiliary'?auxError():null;
      const reason=budgetError()||auxReason||(prior?.next>now()?prior.reason:null)||(entry?'cache_expired':'cache_miss');
      observations.push({...base,status:'unavailable',reason});
    }
    return {observations,predictions};
  }
  function scopedPositions(r,p,plan){
    const id=r.shapeIds[0],active=plan.active.includes(id),matching=same(generation,p);
    const entry=active&&matching?materialized.get(contextKey(GPS,r.routeId,id)):null;
    const job=active&&matching?pending.get(key(GPS,id)):null;
    const queued=!!(job?.contexts.has(r.routeId)&&job.expiry>now());
    let positions=[],receivedAt;
    if(ageOk({at:entry?.scopedAt})&&entry.sourceValid===true&&!(Number.isFinite(entry.failureAt)&&entry.failureAt>=entry.scopedAt)){
      // Check the existing global vehicle conflict rule before narrowing to the
      // exact context. Never materialize another context or select one of two
      // conflicting observations. A true empty receipt stays distinguishable.
      const unique=uniquePositions([...materialized.values()].filter(x=>x.kind===GPS&&(ageOk(x)||ageOk({at:x.scopedAt}))).flatMap(x=>x.rows));
      const exact=unique.filter(x=>x.routeId===r.routeId&&x.shapeId===id);
      if(exact.length===entry.rows.length){
        receivedAt=new Date(entry.scopedAt).toISOString();
        positions=exact.map(x=>({...x,receivedAt,ageSeconds:Math.floor((now()-entry.scopedAt)/1000)}));
      }
    }
    const available=receivedAt!==undefined;
    return {status:queued?'pending':available?'fresh':'unavailable',coverage:{sourceCoverage:'unknown',partial:!available,
      requestedShapeIds:[id],availableShapeIds:available?[id]:[],pendingShapeIds:queued?[id]:[],unavailableShapeIds:!queued&&!available?[id]:[]},
      positions,...(available?{receivedAt}:{})};
  }
  async function cacheInterest(r){
    let p,plan;
    try{
      p=await getPublishedInputs();if(!p?.generationId||!HEX.test(p.staticSha256||'')||!Array.isArray(p.expected))throw Error('invalid_generation');
      if(r.staticSha256!==p.staticSha256)return err(409,'static_generation_mismatch');
      plan=await planFor(p,r);if(!plan)return err(404,'unknown_route');
      if(!same(p,await getPublishedInputs()))return err(409,'static_generation_mismatch');
    }catch{return err(503,'aggregate_unavailable');}
    const requested=r.kind===ETA?r.stopIds:r.shapeIds;
    if(requested.some(id=>!plan.known.includes(id)))return err(400,'unknown_route_stop_or_shape');
    if(r.kind===GPS)return {status:200,body:{version:1,kind:GPS,routeId:r.routeId,staticSha256:p.staticSha256,generationId:p.generationId,cacheOnly:true,...scopedPositions(r,p,plan)}};
    const {observations,predictions}=scopedObservations(r,p,plan);
    const availableStopIds=observations.filter(o=>['fresh','fetched_no_eta'].includes(o.status)).map(o=>o.stopId);
    const pendingStopIds=observations.filter(o=>o.status==='pending').map(o=>o.stopId);
    const unavailableStopIds=observations.filter(o=>['unavailable','inactive'].includes(o.status)).map(o=>o.stopId);
    return {status:200,body:{version:1,kind:ETA,routeId:r.routeId,staticSha256:p.staticSha256,generationId:p.generationId,cacheOnly:true,
      status:pendingStopIds.length?'pending':availableStopIds.length?'fresh':'unavailable',coverage:{sourceCoverage:'unknown',partial:availableStopIds.length!==r.stopIds.length,requestedStopIds:r.stopIds,availableStopIds,pendingStopIds,unavailableStopIds},observations,predictions}};
  }
  async function interest(r){
    if(!requestValid(r))return err(400,'invalid_interest');
    if(stopped||r.kind===ETA&&!predictionsEnabled||r.kind===GPS&&!vpEnabled)return err(404,'demand_kind_disabled');
    if(r.cacheOnly)return cacheInterest(r);
    let p,plan;
    try{
      p=await current();if(r.staticSha256&&r.staticSha256!==p.staticSha256)return err(409,'static_generation_mismatch');
      plan=await planFor(p,r);if(!plan)return err(404,'unknown_route');
      if(!same(p,await current()))return err(409,'static_generation_mismatch');
    }catch{return err(503,'aggregate_unavailable');}
    const requested=r.kind===ETA?r.stopIds:r.shapeIds??plan.known;
    if(requested.some(id=>!plan.known.includes(id)))return err(400,'unknown_route_stop_or_shape');
    const pendingIds=[],availableIds=[],unavailableIds=[],rows=[];let queueFull=false;
    const active=new Set(plan.active);
    const blocked=budgetError();
    const auxBlocked=r.admissionClass==='auxiliary'?auxError():null;
    pruneAttempts();
    for(const id of requested){
      if(!active.has(id)){unavailableIds.push(id);continue;}
      const k=key(r.kind,id),entry=raw.get(k);
      if(ageOk(entry)){availableIds.push(id);rows.push(...materialize(r.kind,r.routeId,id,plan,entry));}
      if(entry&&ageOk(entry)&&now()-entry.at<ttlMs)continue;
      if(blocked||auxBlocked){unavailableIds.push(id);continue;}
      const job=pending.get(k);
      const pendingContexts=[...pending.values()].reduce((n,j)=>n+j.contexts.size,0);
      if(job){if(job.contexts.has(r.routeId)||job.contexts.size<128&&pendingContexts<maxContexts){const priorContext=job.contexts.get(r.routeId),normal=r.admissionClass!=='auxiliary';const linkShapeIds=normal?(priorContext?.normalInterest?(priorContext.linkShapeIds===null||!r.shapeIds?null:[...new Set([...priorContext.linkShapeIds,...r.shapeIds])]):r.shapeIds??null):priorContext?.linkShapeIds;job.contexts.set(r.routeId,{route:r.routeId,plan,shapeIds:r.shapeIds,normalInterest:normal||priorContext?.normalInterest===true,linkShapeIds});if(r.admissionClass!=='auxiliary')job.admissionClass=undefined;pendingIds.push(id);counters.coalesced++;}else{unavailableIds.push(id);queueFull=true;}continue;}
      if(attempts.has(k)){unavailableIds.push(id);continue;}
      if(pending.size>=maxQueue||pendingContexts>=maxContexts||!guard(k,now()+Math.max(ttlMs,queueExpiryMs))){unavailableIds.push(id);queueFull=true;continue;}
      pending.set(k,{key:k,kind:r.kind,id,expiry:now()+queueExpiryMs,admissionClass:r.admissionClass,contexts:new Map([[r.routeId,{route:r.routeId,plan,shapeIds:r.kind===ETA?r.shapeIds:undefined,normalInterest:r.admissionClass!=='auxiliary',linkShapeIds:r.admissionClass!=='auxiliary'?r.shapeIds??null:undefined}]])});pendingIds.push(id);counters.queued++;
    }
    counters.interests++;schedule();
    const status=pendingIds.length?'pending':availableIds.length?'fresh':'unavailable';
    const coverage={sourceCoverage:'unknown',partial:availableIds.length!==requested.length,
      ...(r.kind===ETA?{requestedStopIds:requested,pendingStopIds:pendingIds,availableStopIds:availableIds,unavailableStopIds:unavailableIds}:
        {requestedShapeIds:requested,pendingShapeIds:pendingIds,availableShapeIds:availableIds,unavailableShapeIds:unavailableIds})};
    const body={version:1,kind:r.kind,routeId:r.routeId,status,generationId:p.generationId,staticSha256:p.staticSha256,coverage,
      ...(r.kind===ETA?{predictions:rows}:{positions:uniquePositions([...materialized.values()].filter(x=>x.kind===GPS&&ageOk(x)).flatMap(x=>x.rows)).filter(x=>x.routeId===r.routeId&&requested.includes(x.shapeId)&&active.has(x.shapeId)).map(x=>({...x,ageSeconds:Math.floor((now()-Date.parse(x.receivedAt))/1000)}))})};
    if(r.kind===ETA&&r.shapeIds){const scoped=scopedObservations(r,p,plan);body.predictions=scoped.predictions;body.observations=scoped.observations;}
    if(r.kind===GPS&&r.shapeIds?.length===1&&r.staticSha256){const scoped=scopedPositions(r,p,plan);if(scoped.receivedAt&&body.positions.every(x=>x.receivedAt===scoped.receivedAt))body.receivedAt=scoped.receivedAt;}
    if(auxBlocked&&!availableIds.length&&!pendingIds.length&&active.size)return {status:429,body:{...body,error:auxBlocked,...throttleMetadata(auxBlocked)}};
    if(queueFull&&!availableIds.length&&!pendingIds.length)return {status:429,body:{...body,error:'interest_queue_full'}};
    if(blocked&&!availableIds.length&&!pendingIds.length&&active.size)return {status:throttled(blocked)?429:503,body:{...body,error:blocked,...throttleMetadata(blocked)}};
    return {status:pendingIds.length?202:200,body};
  }
  async function serveInterest(req,res,respond){
    if(req.method!=='POST')return respond(405,{error:'method_not_allowed'});
    if(!tokenMatches(req.headers?.authorization,token))return respond(401,{error:'unauthorized_interest'});
    if(!String(req.headers?.['content-type']||'').toLowerCase().startsWith('application/json'))return respond(415,{error:'json_required'});
    const window=Math.floor(now()/60000);if(window!==rateWindow){rateWindow=window;rateCount=0;}
    if(++rateCount>requestRate)return respond(429,{error:'interest_rate_limited'});
    let body='',size=0;
    try{for await(const chunk of req){size+=Buffer.byteLength(chunk);if(size>4096)return respond(413,{error:'body_too_large'});body+=chunk;}
      const result=await interest(JSON.parse(body));
      if(result.status===429&&result.body?.retryAt){const ms=Date.parse(result.body.retryAt)-now();if(Number.isFinite(ms))res?.setHeader?.('Retry-After',String(Math.max(1,Math.ceil(ms/1000))));}
      else if(result.status===429&&result.body?.error==='origin_auxiliary_priority')res?.setHeader?.('Retry-After','1');
      return respond(result.status,result.body);
    }catch{return respond(400,{error:'invalid_interest'});}
  }
  async function snapshot(kind,routeId=null){
    if(kind===ETA&&!predictionsEnabled||kind===GPS&&!vpEnabled)return err(404,'demand_kind_disabled');
    let p;try{p=await current();}catch{return err(503,'aggregate_unavailable');}
    if(routeId&&!p.expected.includes(routeId))return err(404,'unknown_route');
    const items=[...materialized.values()].filter(x=>ageOk(x)&&x.kind===(kind===GPS?GPS:ETA));
    const selected=routeId?items.filter(x=>x.route===routeId):items;
    const lines=[...new Set(selected.map(x=>x.route))],coverage={sourceCoverage:'unknown',partial:true,availableLineIds:lines,expectedLineIds:routeId?[routeId]:p.expected};
    if(!selected.length)return {status:503,body:{error:'demand_realtime_unavailable',coverage}};
    if(kind===ETA)return {status:200,body:{version:1,generationId:p.generationId,staticSha256:p.staticSha256,coverage,predictions:freshStopPredictions(selected.flatMap(x=>x.rows),now(),maxAgeMs)}};
    const rows=kind===GPS?uniquePositions(items.flatMap(x=>x.rows)).filter(x=>!routeId||x.routeId===routeId):[]; // No fabricated TripUpdates.
    const msg={header:{gtfsRealtimeVersion:'2.0',incrementality:0,timestamp:Math.floor(now()/1000)},entity:rows.map(v=>({
      id:v.vehicleId,vehicle:{vehicle:{id:v.vehicleId},trip:{routeId:v.routeId},position:{latitude:v.latitude,longitude:v.longitude}}}))};
    return {status:200,body:Buffer.from(codec.encode(msg).finish()),generationId:p.generationId,coverage,oldestReceipt:new Date(Math.min(...selected.map(x=>x.at))).toISOString()};
  }
  async function serve(req,res,kind,respond,routeId=null){
    if(req.method!=='GET')return respond(405,{error:'method_not_allowed'});
    const r=await snapshot(kind,routeId);
    if(r.status!==200||kind===ETA)return respond(r.status,r.body);
    res.writeHead(200,{'content-type':'application/x-protobuf','cache-control':'no-store','X-Generation-Id':r.generationId,
      'X-Aggregate-Coverage':'partial','X-Available-Lines':String(r.coverage.availableLineIds.length),'X-Expected-Lines':String(r.coverage.expectedLineIds.length),
      'X-Oldest-Received-At':r.oldestReceipt,'X-Coverage':'unknown','X-Vehicle-Timestamp-Source':'unknown'});
    res.end(r.body);
  }
  async function serveLinked(req,res,kind,respond){
    if(req.method!=='GET')return respond(405,{error:'method_not_allowed'});
    if(!tokenMatches(req.headers?.authorization,token))return respond(401,{error:'unauthorized_interest'});
    let p;try{p=await current();}catch{return respond(503,{error:'aggregate_unavailable'});}
    const body=linker.feed(p,kind);
    res.writeHead(200,{'content-type':'application/x-protobuf','cache-control':'no-store','X-Generation-Id':p.generationId,'X-Static-Sha256':p.staticSha256,'X-Linked-Mode':linkMode});res.end(body);
  }
  function status(){return {enabled:true,mode:'demand',pending:pending.size,materialized:materialized.size,counters:{...counters},...(linkMode!=='disabled'?{linked:linker.status()}:{})};}
  function stop(){stopped=true;clearTimeout(timer);timer=null;pending.clear();}
  return {interest,serveInterest,serve,serveLinked,snapshot,status,drain,stop};
}
