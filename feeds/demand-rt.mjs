import path from 'node:path';
import { timingSafeEqual } from 'node:crypto';
import gtfs from 'gtfs-realtime-bindings';
import { freshStopPredictions } from './stop-predictions.mjs';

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
  const allowed=['version','kind','routeId','staticSha256',r.kind===ETA?'stopIds':'shapeIds'];
  if(Object.keys(r).some(k=>!allowed.includes(k)))return false;
  return r.kind===ETA?validIds(r.stopIds):r.kind===GPS&&(r.shapeIds===undefined||validIds(r.shapeIds));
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
export function createDemandRT({getPublishedInputs,getLineFeed,fetchEstimates,fetchPositions,
  getBudgetStatus=()=>({}),now=Date.now,token='',vpEnabled=true,predictionsEnabled=true,
  ttlMs=60000,maxAgeMs=90000,queueExpiryMs=20000,negativeMs=30000,batchMs=200,
  maxQueue=128,maxEntries=512,maxContexts=1024,requestRate=120}={}) {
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
  const raw=new Map(), materialized=new Map(), pending=new Map(), attempts=new Map();
  function same(a,b){return !!a&&!!b&&a.generationId===b.generationId&&a.staticSha256===b.staticSha256;}
  function reset(p){if(!same(generation,p)){generation=p;raw.clear();materialized.clear();pending.clear();}}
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
    if(b.remaining?.total===0||b.remaining?.realtime===0||b.limits?.total===0||b.limits?.realtime===0)return 'origin_budget_exhausted';
    return null;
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
    boundedSet(materialized,contextKey(kind,route,id),{kind,route,id,at:entry.at,rows},maxContexts);
    return rows;
  }
  function schedule(){
    if(stopped||busy||timer||!pending.size)return;
    timer=setTimeout(()=>{timer=null;void drain();},batchMs);timer.unref?.();
  }
  function failure(k){guard(k,now()+negativeMs);counters.failed++;}
  // Distinct keys cannot be silently evicted from the admission guard before
  // their minimum retry interval. Saturation fails closed rather than bypassing TTL.
  function pruneAttempts(){for(const [k,v] of attempts)if(v.next<=now())attempts.delete(k);}
  function guard(k,until){
    pruneAttempts();
    if(!attempts.has(k)&&attempts.size>=maxEntries*4)return false;
    attempts.set(k,{next:until});return true;
  }
  async function drain(){
    if(busy||stopped)return;busy=true;
    try{
      while(!stopped&&pending.size){
        const p=await current().catch(()=>null);
        if(!p)break;
        const blocked=budgetError();
        if(blocked){for(const [k] of pending)failure(k);pending.clear();break;}
        const first=pending.values().next().value;if(!first)break;
        // FIFO kind; one ETA stop per transport, or at most 16 pending GPS shapes.
        const group=[...pending.values()].filter(j=>j.kind===first.kind).slice(0,first.kind===GPS?16:1);
        const active=[];
        for(const j of group){
          if(j.expiry<=now()){pending.delete(j.key);counters.expired++;continue;}
          const valid=[];
          for(const context of j.contexts.values()){
            const req={kind:j.kind,routeId:context.route,...(j.kind===ETA?{stopIds:[j.id]}:{shapeIds:[j.id]})};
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
        if(budgetError()){for(const j of dispatch){failure(j.key);pending.delete(j.key);}continue;}
        try{
          let result;
          const deadline=Math.min(...dispatch.map(j=>j.expiry));
          if(first.kind===ETA){counters.stopRefreshes++;result=await fetchEstimates(dispatch[0].id,deadline);}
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
              .map(x=>({iIdParada:x.iIdParada,iIdLineaTrayecto:x.iIdLineaTrayecto,iIdExpedicionOPR:x.iIdExpedicionOPR,dtHora:x.dtHora,bReal:x.bReal===true}))
              :values.filter(x=>x&&['string','number'].includes(typeof x.sCostado)&&String(x.sCostado).length<=128&&Number.isFinite(x.dLat)&&Number.isFinite(x.dLong))
              .map(x=>({sCostado:x.sCostado,dLat:x.dLat,dLong:x.dLong}));
            const entry={data,at};
            boundedSet(raw,j.key,entry,maxEntries);
            guard(j.key,at+ttlMs);
            // Context additions during transport share this receipt.
            for(const context of j.contexts.values())materialize(j.kind,context.route,j.id,context.plan,entry);
          }
        }catch{for(const j of dispatch)failure(j.key);}
        finally{for(const j of dispatch)if(pending.get(j.key)===j)pending.delete(j.key);}
      }
    }finally{busy=false;schedule();}
  }
  async function interest(r){
    if(!requestValid(r))return err(400,'invalid_interest');
    if(stopped||r.kind===ETA&&!predictionsEnabled||r.kind===GPS&&!vpEnabled)return err(404,'demand_kind_disabled');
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
    pruneAttempts();
    for(const id of requested){
      if(!active.has(id)){unavailableIds.push(id);continue;}
      const k=key(r.kind,id),entry=raw.get(k);
      if(ageOk(entry)){availableIds.push(id);rows.push(...materialize(r.kind,r.routeId,id,plan,entry));}
      if(entry&&ageOk(entry)&&now()-entry.at<ttlMs)continue;
      if(blocked){unavailableIds.push(id);continue;}
      const job=pending.get(k);
      const pendingContexts=[...pending.values()].reduce((n,j)=>n+j.contexts.size,0);
      if(job){if(job.contexts.has(r.routeId)||job.contexts.size<128&&pendingContexts<maxContexts){job.contexts.set(r.routeId,{route:r.routeId,plan});pendingIds.push(id);counters.coalesced++;}else{unavailableIds.push(id);queueFull=true;}continue;}
      if(attempts.has(k)){unavailableIds.push(id);continue;}
      if(pending.size>=maxQueue||pendingContexts>=maxContexts||!guard(k,now()+Math.max(ttlMs,queueExpiryMs))){unavailableIds.push(id);queueFull=true;continue;}
      pending.set(k,{key:k,kind:r.kind,id,expiry:now()+queueExpiryMs,contexts:new Map([[r.routeId,{route:r.routeId,plan}]])});pendingIds.push(id);counters.queued++;
    }
    counters.interests++;schedule();
    const status=pendingIds.length?'pending':availableIds.length?'fresh':'unavailable';
    const coverage={sourceCoverage:'unknown',partial:availableIds.length!==requested.length,
      ...(r.kind===ETA?{requestedStopIds:requested,pendingStopIds:pendingIds,availableStopIds:availableIds,unavailableStopIds:unavailableIds}:
        {requestedShapeIds:requested,pendingShapeIds:pendingIds,availableShapeIds:availableIds,unavailableShapeIds:unavailableIds})};
    const body={version:1,kind:r.kind,routeId:r.routeId,status,generationId:p.generationId,staticSha256:p.staticSha256,coverage,
      ...(r.kind===ETA?{predictions:rows}:{positions:uniquePositions([...materialized.values()].filter(x=>x.kind===GPS&&ageOk(x)).flatMap(x=>x.rows)).filter(x=>x.routeId===r.routeId&&requested.includes(x.shapeId)&&active.has(x.shapeId)).map(x=>({...x,ageSeconds:Math.floor((now()-Date.parse(x.receivedAt))/1000)}))})};
    if(queueFull&&!availableIds.length&&!pendingIds.length)return {status:429,body:{...body,error:'interest_queue_full'}};
    if(blocked&&!availableIds.length&&!pendingIds.length&&active.size)return {status:blocked==='origin_cooldown'||blocked==='origin_budget_exhausted'?429:503,body:{...body,error:blocked}};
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
      const result=await interest(JSON.parse(body));return respond(result.status,result.body);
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
  function status(){return {enabled:true,mode:'demand',pending:pending.size,materialized:materialized.size,counters:{...counters}};}
  function stop(){stopped=true;clearTimeout(timer);timer=null;pending.clear();}
  return {interest,serveInterest,serve,snapshot,status,drain,stop};
}
