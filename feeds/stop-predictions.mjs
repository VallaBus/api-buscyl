// Non-GTFS extension: source-confirmed stop arrivals without claiming a trip_id.
// Keep the original receipt time; avoid silently turning estimated schedules into RT.
export function makeStopPredictions(snapshot, estimates, checked) {
  const valid = new Map(), directions=new Map();
  for (const t of snapshot.trips) {
    const set = valid.get(t.trip.iIdLineaTrayecto) || new Set();
    const date=t.serviceDate || snapshot.date;
    const tid=typeof date==='string' && typeof t.trip.iIdExpedicion==='string'? t.trip.iIdExpedicion+'@'+date.replaceAll('-',''):null;
    const headsign=tid?checked.tripHeadsigns?.get(tid):null;
    for (const a of t.arrivals) {
      set.add(a.iIdParada);
      const key=JSON.stringify([t.trip.iIdLineaTrayecto,a.iIdParada]);
      const values=directions.get(key)||new Set();values.add(headsign||null);directions.set(key,values);
    }
    valid.set(t.trip.iIdLineaTrayecto, set);
  }
  const routeId = snapshot.line.iIdLinea;
  const predictions = new Map(), conflicts = new Set();
  for (const e of estimates) {
    const stopId = checked.stopCodes.get(e.iIdParada);
    const arrival = Date.parse(e.dtHora), received = e.receivedAt;
    if (e.bReal !== true || !stopId || !valid.get(e.iIdLineaTrayecto)?.has(e.iIdParada) ||
        typeof e.iIdExpedicionOPR !== 'string' || !e.iIdExpedicionOPR.trim() ||
        !Number.isFinite(arrival) || !Number.isFinite(received)) continue;
    const predictionId = e.iIdLineaTrayecto + ':' + e.iIdExpedicionOPR;
    const key = JSON.stringify([routeId, stopId, predictionId]);
    const values=directions.get(JSON.stringify([e.iIdLineaTrayecto,e.iIdParada]));
    const destination=values?.size===1?[...values][0]:null;
    const old = predictions.get(key);
    if (old && old.arrivalTime !== new Date(arrival).toISOString()) conflicts.add(key);
    else if (!old || Date.parse(old.receivedAt) < received) predictions.set(key,{
      routeId, stopId, predictionId, shapeId:e.iIdLineaTrayecto,...(destination?{destination}:{}), arrivalTime:new Date(arrival).toISOString(),
      receivedAt:new Date(received).toISOString()
    });
  }
  return [...predictions].filter(([key])=>!conflicts.has(key)).map(([,row])=>row);
}
export function freshStopPredictions(rows, now, maxAgeMs) {
  return rows.flatMap(row=>{
    const receipt=Date.parse(row.receivedAt);
    const arrival=Date.parse(row.arrivalTime);
    if (!Number.isFinite(receipt) || !Number.isFinite(arrival) || receipt>now || now-receipt>maxAgeMs || arrival<now) return [];
    return [{...row,ageSeconds:Math.floor((now-receipt)/1000)}];
  });
}
