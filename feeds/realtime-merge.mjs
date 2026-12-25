/**
 * Merge already-materialized per-line GTFS-RT protobuf buffers. This module
 * intentionally does no origin I/O and never creates/rewrites trip IDs.
 * Pass the official gtfs-realtime-bindings FeedMessage codec at integration.
 */
export function mergeRealtimeFeeds(sources, { decode, encode, requestedLineIds, allowPartial = true } = {}) {
  if (typeof decode !== 'function' || typeof encode !== 'function') throw new TypeError('protobuf codec required');
  const expected = [...new Set(requestedLineIds || [])];
  if (!expected.length || expected.some(id => typeof id !== 'string')) throw new TypeError('requestedLineIds required');
  const byLine = new Map((sources || []).map(s => [s.lineId, s]));
  const available = [], unavailable = [];
  for (const id of expected) {
    const source = byLine.get(id);
    if (!source || source.unavailable || !source.buffer) unavailable.push(id);
    else available.push({ lineId: id, feed: decode(source.buffer) });
  }
  if (unavailable.length && !allowPartial) return { status: 503, body: { error: 'realtime_source_unavailable', coverage: { requested: expected, available: available.map(x => x.lineId), unavailable } } };
  if (!available.length && unavailable.length) return { status: 503, body: { error: 'realtime_source_unavailable', coverage: { requested: expected, available: [], unavailable } } };
  const entities = new Map();
  const times = [];
  for (const { lineId, feed } of available) {
    if (!feed?.header || !Array.isArray(feed.entity) || (feed.header.incrementality ?? 0) !== 0) throw new Error(`invalid_feed:${lineId}`);
    if (feed.header.timestamp != null) times.push(String(feed.header.timestamp));
    for (const entity of feed.entity) {
      if (!entity || typeof entity.id !== 'string' || entity.id.length === 0) throw new Error(`entity_id_required:${lineId}`);
      const prior = entities.get(entity.id);
      const stable = value => JSON.stringify(value, (key, item) => {
        if (item && typeof item === 'object' && !Array.isArray(item))
          return Object.fromEntries(Object.keys(item).sort().map(k => [k, item[k]]));
        return item;
      });
      if (prior && stable(prior.entity) !== stable(entity)) throw new Error(`entity_id_conflict:${entity.id}`);
      if (!prior) entities.set(entity.id, { entity, lineId });
    }
  }
  // Empty complete feeds are legitimate. Timestamp is selected from real source
  // headers only; no fabricated freshness claim is added.
  const oldestTimestamp = times.length === available.length ? times.reduce((a, b) => BigInt(a) < BigInt(b) ? a : b) : undefined;
  const header = { ...available[0].feed.header, incrementality: 0 };
  if (oldestTimestamp !== undefined) header.timestamp = oldestTimestamp;
  else delete header.timestamp;
  const feed = { header, entity: [...entities.values()].map(x => x.entity) };
  const body = encode(feed);
  return { status: 200, body, coverage: { requested: expected, available: available.map(x => x.lineId), unavailable, partial: unavailable.length > 0,
    entityCount: feed.entity.length, sourceTimestamps: times } };
}

// Record IDs stay outside protobuf. A tuple alone cannot distinguish an
// invalidated association from a later revision with the same static IDs.
export function reconcileLinkedFeeds(sources, {decode,encode}) {
  const decoded=sources.map(s=>({...s,feed:decode(s.buffer)}));
  const trips=new Map(),vehicles=new Map(),tuples=new Map();
  const add=(map,key,value)=>{if(!map.has(key))map.set(key,[]);map.get(key).push(value);};
  const tuple=(t,v,line)=>t?.tripId&&t?.routeId===line&&t?.startDate&&v?.id?
    JSON.stringify([t.tripId,t.routeId,t.startDate,String(v.id)]):null;
  const entries=[];
  const kindsByLine=new Map();
  for(const s of decoded)if(s.kind)add(kindsByLine,s.lineId,s.kind);
  for(const s of decoded)for(const e of s.feed.entity||[]){
    const obj=e.vehicle||e.tripUpdate,t=obj?.trip,v=obj?.vehicle;
    const lane=e.vehicle?'vp':'tu',k=tuple(t,v,s.lineId);
    const id=s.associations?.get(e.id);
    const current=!!id&&typeof s.isAssociationCurrent==='function'&&s.isAssociationCurrent(id);
    const x={s,e,t,v,lane,k,id,current};
    entries.push(x);
    if(t?.tripId)add(trips,t.tripId,x);
    // Route-only VP is still a claim on the vehicle across every line.
    if(v?.id)add(vehicles,String(v.id),x);
    if(k)add(tuples,k,x);
  }
  function valid(x){
    const {t,v,k,id,current,lane,s}=x;
    if(!current||!t?.tripId||t.routeId!==s.lineId||!t.startDate||
      s.kind&&new Set(kindsByLine.get(s.lineId)).size!==2)return false;
    const tc=trips.get(t.tripId)||[];
    if(!v?.id)return lane==='tu'&&tc.length===1;
    const vc=vehicles.get(String(v.id))||[],pair=tuples.get(k)||[];
    return !!k&&tc.length===2&&vc.length===2&&pair.length===2&&
      pair.some(y=>y.lane==='tu')&&pair.some(y=>y.lane==='vp')&&
      pair.every(y=>y.current&&y.id===id);
  }
  const byEntity=new Map(entries.map(x=>[x.e,x]));
  return decoded.map(s=>{
    const entities=[];
    for(const original of s.feed.entity||[]){
      const x=byEntity.get(original),e=structuredClone(original);
      if(x.t?.tripId&&!valid(x)){
        if(e.vehicle){delete e.vehicle.trip.tripId;delete e.vehicle.trip.startDate;}
        else if(e.tripUpdate)continue;
      }
      entities.push(e);
    }
    return {...s,buffer:encode({...s.feed,entity:entities})};
  });
}
