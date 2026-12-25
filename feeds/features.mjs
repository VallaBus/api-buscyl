import {readFileSync} from 'node:fs';
// Feature defaults are derived from a deliberately configured selection, never all lines implicitly.
const UUID=/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
export function selection(env=process.env) {
  const raw=env.LINE_SELECTION?.trim();if(!raw)return null;
  if(env.LINE_LIST_JSON?.trim()||env.LINE_CATALOG_FILE?.trim())throw Error('selection_conflicts_with_legacy_catalog');
  if(raw==='all')return 'all';
  const ids=JSON.parse(raw);
  if(!Array.isArray(ids)||ids.length>5000||ids.some(x=>typeof x!=='string'||!UUID.test(x))||new Set(ids).size!==ids.length)throw Error('invalid_line_selection');
  return [...ids].sort();
}
const validLines=list=>Array.isArray(list)&&list.length>0&&list.length<=5000&&list.every(x=>typeof x?.lineId==='string'&&UUID.test(x.lineId))&&new Set(list.map(x=>x.lineId)).size===list.length;
export function hasSelection(env=process.env) {
  try {
    const chosen=selection(env);
    if(chosen!==null)return chosen==='all'||chosen.length>0;
    if(env.LINE_LIST_JSON?.trim()) {
      const list=JSON.parse(env.LINE_LIST_JSON);return validLines(list);
    }
    return Boolean(env.LINE_CATALOG_FILE?.trim())&&validLines(JSON.parse(readFileSync(env.LINE_CATALOG_FILE,'utf8')).entries);
  } catch{return false;}
}
export function flag(name,env=process.env,fallback=false) {
  const raw=env[name]; if(raw===undefined||raw==='')return fallback;
  if(raw==='true')return true;if(raw==='false')return false;
  throw Error('Invalid '+name);
}
export function features(env=process.env) {
  const selected=hasSelection(env);
  const aggregate=flag('LINE_AGGREGATE_ENABLED',env,selected);
  const rt=selected&&flag('LINE_AGGREGATE_RT_ENABLED',env,selected)&&aggregate;
  const rtMode=env.LINE_AGGREGATE_RT_MODE||'demand';
  if(!['demand','periodic'].includes(rtMode))throw Error('Invalid LINE_AGGREGATE_RT_MODE');
  return {selected,updates:selected&&flag('LINE_UPDATES_ENABLED',env,selected),
    aggregate,rt,rtMode,vp:rt&&flag('LINE_AGGREGATE_VP_ENABLED',env,true),
    tu:rt&&rtMode==='periodic'&&flag('LINE_AGGREGATE_TU_ENABLED',env,false),
    predictions:rt&&flag('LINE_AGGREGATE_PREDICTIONS_ENABLED',env,rtMode==='demand')&&
      (rtMode==='demand'||flag('LINE_AGGREGATE_TU_ENABLED',env,false)),
    batchedVp:flag('LINE_AGGREGATE_VP_BATCH_VARIANTS',env,true)};
}
