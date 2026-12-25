import {open,realpath} from 'node:fs/promises';
import {constants} from 'node:fs';
import {createHash} from 'node:crypto';
import path from 'node:path';
import {readStaticStopIds} from './line-feed.mjs';
const SHA=/^[a-f0-9]{64}$/;
const MAX=4*1024*1024, MAX_RECORDS=100000;
const DIGEST=bytes=>createHash('sha256').update(bytes).digest('hex');
const canonical=value=>JSON.stringify(value,(_,v)=>v&&typeof v==='object'&&!Array.isArray(v)?Object.fromEntries(Object.keys(v).sort().map(k=>[k,v[k]])):v);
const clean=(value,max)=>typeof value==='string'&&value.length>0&&[...value].length<=max&& !/\p{C}/u.test(value);
const sameKeys=(object,keys)=>object&&typeof object==='object'&&!Array.isArray(object)&&JSON.stringify(Object.keys(object).sort())===JSON.stringify([...keys].sort());
const identity=s=>[s.dev,s.ino,s.size,s.mtimeNs,s.ctimeNs].join(':');
// Cache exact raw ID set for the verified aggregate bytes, one per verifier.
const stopIdsCache=new WeakMap();
function exactIds(verifier,v){
 const cached=stopIdsCache.get(verifier);if(cached?.digest===v.manifest.sha256)return cached.ids;
 const ids=readStaticStopIds(v.bytes);stopIdsCache.set(verifier,{digest:v.manifest.sha256,ids});return ids;
}
async function readJson(file,limit){
 const h=await open(file,constants.O_RDONLY|constants.O_NOFOLLOW);
 try{
  const before=await h.stat({bigint:true});if(!before.isFile()||before.size<1n||before.size>BigInt(limit)) throw Error('invalid_metadata_size');
  const bytes=await h.readFile();if(identity(before)!==identity(await h.stat({bigint:true}))||bytes.length!==Number(before.size))throw Error('metadata_changed');
  return {value:JSON.parse(bytes.toString('utf8')),digest:DIGEST(bytes)};
 }finally{await h.close();}
}
export function validateStopMetadata(value,sha,count){
 if(!sameKeys(value,['schemaVersion','feedSha256','stops'])||value.schemaVersion!==1||value.feedSha256!==sha||
    !Array.isArray(value.stops)||!Number.isSafeInteger(count)||count<=0||count>MAX_RECORDS||value.stops.length!==count)throw Error('invalid_stop_metadata');
 const seen=new Set();for(const row of value.stops){
  if(!sameKeys(row,['stopId','municipality'])||!clean(row.stopId,128)||!clean(row.municipality,128)||
    row.municipality!==row.municipality.trim().normalize('NFC')||seen.has(row.stopId))throw Error('invalid_stop_metadata_entry');
  seen.add(row.stopId);
 }
 return value;
}
// All I/O is local materialized data. The verified static aggregate is checked
// before and after the bounded metadata read; a private digest binds publication.
export async function serveStopMetadata(req,res,{query,respond,verifier,enabled=true}){
 if(req.method!=='GET')return respond(405,{error:'method_not_allowed'});
 if(!enabled||process.env.LINE_STOP_METADATA_ENABLED!=='true')return respond(404,{error:'stop_metadata_disabled'});
 const supplied=query.getAll('sha256');
 if(supplied.length>1||supplied.length===1&&!SHA.test(supplied[0]))return respond(400,{error:'invalid_feed_sha256'});
 try {
  const before=await verifier.current(),digest=before.manifest.sha256;
  if(!SHA.test(digest)||supplied.length&&supplied[0]!==digest)throw Error('metadata_generation_mismatch');
  const dir=path.join(before.root,'metadata');if(await realpath(dir)!==dir)throw Error('invalid_metadata_path');
  const {value:envelope}=await readJson(path.join(dir,digest+'.json'),MAX);
  if(!sameKeys(envelope,['document','provenance']))throw Error('invalid_metadata_envelope');
  const {document,provenance:proof}=envelope;
  if(proof?.feedSha256!==digest||proof.metadataSha256!==DIGEST(canonical(document))||proof.stopCount!==before.manifest.tables?.['stops.txt'])throw Error('metadata_proof_mismatch');
  const value=validateStopMetadata(document,digest,proof.stopCount);
  const ids=exactIds(verifier,before);if(ids.size!==value.stops.length||value.stops.some(row=>!ids.has(row.stopId)))throw Error('metadata_stop_ids_mismatch');
  const after=await verifier.current();if(after.generationId!==before.generationId||after.manifest.sha256!==digest)throw Error('aggregate_changed');
  return respond(200,value);
 }catch{return respond(503,{error:'stop_metadata_unavailable'});}
}
