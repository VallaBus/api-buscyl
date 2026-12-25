// Directed shape projections. Only local distance minima are occurrences.
// A capped search fails closed instead of silently choosing a nearest branch.
const R=6371000*Math.PI/180, LIMIT=64;
const shapes=new WeakMap(), alignments=new WeakMap();
const valid=p=>p&&Number.isFinite(p.dLat)&&Number.isFinite(p.dLong)&&Math.abs(p.dLat)<=90&&Math.abs(p.dLong)<=180;
function shapeIndex(shape) {
  if (!Array.isArray(shape)||shape.length<2||shape.length>20000||!shape.every(valid)) return null;
  if(shapes.has(shape))return shapes.get(shape);
  const scale=R*Math.cos(shape[0].dLat*Math.PI/180);
  const points=shape.map(p=>[p.dLong*scale,p.dLat*R]);
  const segments=[];let chain=0;
  for(let i=1;i<points.length;i++){
    const [x,y]=points[i-1],dx=points[i][0]-x,dy=points[i][1]-y,len=Math.hypot(dx,dy);
    if(len){segments.push({x,y,dx,dy,len,chain});chain+=len;}
  }
  const index={scale,segments,length:chain};shapes.set(shape,index);return index;
}
export function project(point,shape,maxError=100) {
  const idx=shapeIndex(shape);
  if(!idx||!valid(point))return [];
  const x=point.dLong*idx.scale,y=point.dLat*R;
  const raw=idx.segments.map(s=>{
    const t=Math.max(0,Math.min(1,((x-s.x)*s.dx+(y-s.y)*s.dy)/(s.len*s.len)));
    return {t,error:Math.hypot(x-s.x-t*s.dx,y-s.y-t*s.dy),progress:s.chain+t*s.len};
  });
  const result=[];
  for(let i=0;i<raw.length;i++){
    const p=raw[i];
    if(p.error>maxError)continue;
    if(p.t===0&&i>0&&raw[i-1].t!==1)continue;
    if(p.t===1&&i<raw.length-1&&raw[i+1].t!==0)continue;
    const previous=result.at(-1);
    if(previous&&p.progress-previous.progress<30){
      if(p.error<previous.error)result[result.length-1]=p;
    }else result.push(p);
    if(result.length>LIMIT)return [];
  }
  return result;
}
// A layered DAG. Edges connect increasing chainage in consecutive stop
// ordinals. Keep only nodes reachable from both ends of the full journey.
function stopGraph(trip,stops) {
  if(alignments.has(trip))return alignments.get(trip);
  const rows=[...trip.arrivals].sort((a,b)=>a.iOrden-b.iOrden);
  const fail=reason=>{const g={reason,layers:[]};alignments.set(trip,g);return g;};
  if(!rows.length||rows.length>512||rows.some((a,i)=>!Number.isInteger(a.iOrden)||a.iOrden<0||(i&&a.iOrden===rows[i-1].iOrden)))return fail('invalid_stop_sequence');
  const layers=rows.map(a=>project(stops.get(a.iIdParada),trip.shape)
    .map(p=>({...p,stopId:a.iIdParada,sequence:a.iOrden+1})));
  if(layers.some(l=>!l.length))return fail('missing_shape_or_stop');
  const edge=(a,b)=>b.progress>a.progress+1;
  for(let i=1;i<layers.length;i++)layers[i]=layers[i].filter(b=>layers[i-1].some(a=>edge(a,b)));
  for(let i=layers.length-2;i>=0;i--)layers[i]=layers[i].filter(a=>layers[i+1].some(b=>edge(a,b)));
  if(layers.some(l=>!l.length))return fail('impossible_shape_sequence');
  const g={layers,bySequence:new Map(layers.map((l,i)=>[l[0].sequence,i]))};
  alignments.set(trip,g);return g;
}
// Enumerate observed layers only. Intermediate layers establish reachability,
// without multiplying their unobserved alternatives into complete paths.
export function alignStops(trip,stops,sequences) {
  const g=stopGraph(trip,stops);
  if(g.reason)return {reason:g.reason,paths:[]};
  const wanted=sequences??g.layers.map(l=>l[0].sequence);
  const indices=wanted.map(s=>g.bySequence.get(s));
  if(!indices.length||indices.some((n,i)=>n===undefined||(i&&n<=indices[i-1])))
    return {reason:'invalid_observed_sequence',paths:[]};
  function reachable(from,to,a,b) {
    let nodes=[a];
    for(let i=from+1;i<=to;i++){
      const targets=i===to?[b]:g.layers[i];
      nodes=targets.filter(y=>nodes.some(x=>y.progress>x.progress+1));
      if(!nodes.length)return false;
    }
    return true;
  }
  let paths=[[]];
  for(let i=0;i<indices.length;i++){
    const next=[];
    for(const path of paths)for(const p of g.layers[indices[i]]){
      if(i&&!reachable(indices[i-1],indices[i],path.at(-1),p))continue;
      next.push([...path,p]);
      if(next.length>LIMIT)return {reason:'observed_state_limit',paths:[]};
    }
    paths=next;
    if(!paths.length)return {reason:'impossible_shape_sequence',paths:[]};
  }
  return {paths};
}
