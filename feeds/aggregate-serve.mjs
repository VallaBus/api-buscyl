import {open,realpath} from 'node:fs/promises';
import {constants as fs} from 'node:fs';
import {constants as buffers} from 'node:buffer';
import {createHash} from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { features, selection } from './features.mjs';
import { matchesEtag } from './http-caching.mjs';

const uuid=/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const gen=/^[0-9a-f]{20}$/, lineGen=/^(?:\d{8}T\d{6}Z-[0-9a-f]{8}|colors-\d{8})$/, sha=/^[0-9a-f]{64}$/;
export const DEFAULT_MAX_ZIP_BYTES=256*1024*1024;
function zipLimit(){
  const raw=process.env.AGGREGATE_MAX_ZIP_BYTES;
  if(raw===undefined)return DEFAULT_MAX_ZIP_BYTES;
  if(!/^[1-9]\d*$/.test(raw))fail();
  const n=Number(raw);
  if(!Number.isSafeInteger(n)||n>Math.min(buffers.MAX_LENGTH,1024*1024*1024))fail();
  return n;
}
const hash=b=>createHash('sha256').update(b).digest('hex');
const flags=fs.O_RDONLY|fs.O_NOFOLLOW;
const fail=()=>{throw Error('aggregate_unavailable');};
const identity=s=>[s.dev,s.ino,s.size,s.mtimeNs,s.ctimeNs].join(':');
const day=new Intl.DateTimeFormat('sv-SE',{timeZone:'Europe/Madrid',year:'numeric',month:'2-digit',day:'2-digit'});
const validDay=s=>typeof s==='string'&&/^\d{4}-\d{2}-\d{2}$/.test(s)&&
  Number.isFinite(Date.parse(s+'T00:00:00Z'))&&new Date(s+'T00:00:00Z').toISOString().slice(0,10)===s;
export async function configuredIds(){
  const chosen=selection();
  let list;
  if(chosen!==null){
    const dir=process.env.LINE_DATA_DIR || fileURLToPath(new URL('../data/lines/',import.meta.url));
    const doc=(await smallJson(path.join(dir,'.resolved-selection.json'))).value;
    if(doc?.version!==1||JSON.stringify(doc.selection)!==JSON.stringify(chosen)||doc.selectionKey!==hash(Buffer.from(JSON.stringify(chosen)))||!Array.isArray(doc.entries)||doc.entries.length>5000||
      !doc.receipts?.lines||!doc.receipts?.operators||!Number.isFinite(Date.parse(doc.receipts.lines))||!Number.isFinite(Date.parse(doc.receipts.operators)))throw Error('invalid_resolved_catalogue');
    list=doc.entries;
    if(list.some(x=>typeof x?.operatorId!=='string'||!x.operatorId.trim()||typeof x?.shortName!=='string'||!x.shortName.trim()))throw Error('invalid_resolved_catalogue');
  } else list=process.env.LINE_LIST_JSON?.trim()?JSON.parse(process.env.LINE_LIST_JSON):
    process.env.LINE_CATALOG_FILE?JSON.parse(await (await import('node:fs/promises')).readFile(process.env.LINE_CATALOG_FILE,'utf8')).entries:[];
  if(!Array.isArray(list))throw Error('invalid_line_configuration');
  const ids=list.map(x=>x.lineId).sort();
  if(!ids.length||ids.some(id=>!uuid.test(id))||new Set(ids).size!==ids.length||
    (chosen!==null&&chosen!=='all'&&JSON.stringify(ids)!==JSON.stringify(chosen)))throw Error('invalid_line_configuration');
  return ids;
}
async function smallJson(file,optional=false){
  let h;
  try{
    h=await open(file,flags);const st=await h.stat({bigint:true});
    if(!st.isFile()||st.size>4n*1024n*1024n)fail();
    const bytes=await h.readFile();if(identity(st)!==identity(await h.stat({bigint:true})))fail();
    return {value:JSON.parse(bytes.toString('utf8')),digest:hash(bytes)};
  }catch(e){if(optional&&e.code==='ENOENT')return null;throw e;}finally{await h?.close();}
}
// Keep one verified byte snapshot. Serving it cannot expose an in-place write
// that starts after verification. Hashing is streamed and concurrent reads coalesce.
export function createAggregateVerifier({lineDataDir,now=Date.now,getExpected=configuredIds,getRuntimeStatus=()=>({}),onHashChunk=async()=>{}}){
  let cached=null;const pending=new Map();
  async function inspect(){
    const expected=await getExpected(),root=path.join(await realpath(lineDataDir),'aggregate');
    if(await realpath(root)!==root)fail();
    const pointer=(await smallJson(path.join(root,'current.json'))).value;
    if(!gen.test(pointer?.generationId))fail();
    const generationId=pointer.generationId,dir=path.join(root,'generations',generationId);
    if(await realpath(dir)!==dir)fail();
    const manifestFile=await smallJson(path.join(dir,'manifest.json')),m=manifestFile.value;
    const ids=Array.isArray(m.lineIds)?[...m.lineIds].sort():[];
    const lines=m.inputs?.lineGenerations,from=m.inputs?.dateFrom,to=m.inputs?.dateTo;
    if(m.complete!==true||m.generationId!==generationId||JSON.stringify(ids)!==JSON.stringify(expected)||
      !lines||JSON.stringify(Object.keys(lines).sort())!==JSON.stringify(expected)||
      expected.some(id=>!lineGen.test(lines[id]))||!validDay(from)||!validDay(to)||to<from||
      !Number.isSafeInteger(m.bytes)||m.bytes<=0||m.bytes>zipLimit()||!sha.test(m.sha256))fail();
    const file=path.join(dir,'gtfs-static.zip'),h=await open(file,flags);
    let st;try{st=await h.stat({bigint:true});if(!st.isFile()||st.size!==BigInt(m.bytes))fail();}finally{await h.close();}
    const key=[root,generationId,manifestFile.digest,identity(st),JSON.stringify(expected)].join('|');
    return {key,file,fileIdentity:identity(st),generationId,manifest:m,expected,root};
  }
  async function verify(info){
    const h=await open(info.file,flags);
    try{
      if(identity(await h.stat({bigint:true}))!==info.fileIdentity)fail();
      const digest=createHash('sha256'),bytes=Buffer.allocUnsafe(info.manifest.bytes);let size=0;
      for await(const chunk of h.createReadStream({autoClose:false,start:0})){
        if(size+chunk.length>bytes.length)fail();
        digest.update(chunk);chunk.copy(bytes,size);size+=chunk.length;
        await onHashChunk(chunk);
      }
      if(size!==info.manifest.bytes||digest.digest('hex')!==info.manifest.sha256||
        identity(await h.stat({bigint:true}))!==info.fileIdentity)fail();
      const after=await inspect();if(after.key!==info.key)fail();
      return {...info,bytes};
    }finally{await h.close();}
  }
  async function current(){
    // Retry once for a concurrent atomic pointer change, never choose an older directory.
    for(let attempt=0;attempt<2;attempt++){
      const info=await inspect();
      let result=cached?.key===info.key?cached:null;
      if(!result){
        let work=pending.get(info.key);
        if(!work){
          if(pending.size>=2)fail();
          work=verify(info);pending.set(info.key,work);
        }
        try{result=await work;cached=result;}catch(e){
          if(attempt===0){const newer=await inspect().catch(()=>null);if(newer&&newer.key!==info.key)continue;}
          throw e;
        }finally{if(pending.get(info.key)===work)pending.delete(info.key);}
      }
      const last=(await smallJson(path.join(info.root,'status.json'),true).catch(()=>null))?.value;
      const today=day.format(new Date(now())),m=result.manifest;
      const early=today<m.inputs.dateFrom,expired=today>m.inputs.dateTo;
      const scheduler=(await smallJson(path.join(lineDataDir,'.scheduler-status.json'),true).catch(()=>null))?.value;
      const runtime=getRuntimeStatus(),worker=runtime.scheduler,budget=runtime.budget;
      const failedLine=Object.values(scheduler||{}).some(s=>['failed','blocked','budget_exhausted','deferred'].includes(s?.status));
      const workerFailed=worker?.enabled&&['restarting','circuit_open','stopped','cleaning','cleanup_blocked','stopping'].includes(worker.state);
      const budgetBlocked=budget?.configured&&(budget.blocked||(!(budget.mode==='rate'&&budget.staticRate?.enabled===true)&&budget.remaining?.static===0)||
        (typeof budget.cooldownUntil==='number'&&budget.cooldownUntil>now())||
        (typeof budget.cooldownUntil==='string'&&Date.parse(budget.cooldownUntil)>now()));
      const retained=!!(last&&!['published','unchanged'].includes(last.status)||failedLine||workerFailed||budgetBlocked||m.inputs.dateFrom<today);
      const status=early?'not_yet_valid':expired?'expired':retained?'retained':'published';
      const lastAttempt=last?{status:['published','unchanged','failed','blocked','budget_exhausted','deferred'].includes(last.status)?last.status:'unknown',
        attemptedAt:typeof last.attemptedAt==='string'&&Number.isFinite(Date.parse(last.attemptedAt))?last.attemptedAt:null}:null;
      return {...result,status,today,operational:!early&&!expired,lastAttempt};
    }
    fail();
  }
  return {current};
}
export function aggregateSummary(v){
  return {enabled:true,available:true,complete:true,verified:true,operational:v.operational,
    generationId:v.generationId,lineCount:v.expected.length,lineIds:v.expected,inputs:v.manifest.inputs,
    tables:v.manifest.tables,freshness:v.status,lastAttempt:v.lastAttempt};
}
export async function serveAggregateStatic(req,res,pathname,{lineDataDir,respond,verifier}){
  if(req.method!=='GET')return respond(405,{error:'method_not_allowed'});
  if(!features().aggregate)return respond(404,{error:'aggregate_disabled'});
  try{
    const v=await (verifier??createAggregateVerifier({lineDataDir})).current();
    if(pathname.endsWith('/status'))return respond(200,aggregateSummary(v));
    const etag=`"${v.manifest.sha256}"`,headers={etag,'cache-control':'no-cache',
      'X-Generation-Id':v.generationId,'X-Aggregate-Coverage':'complete','X-Aggregate-Status':v.status,
      'X-Aggregate-Date-From':v.manifest.inputs.dateFrom,'X-Aggregate-Date-To':v.manifest.inputs.dateTo};
    if(matchesEtag(req.headers?.['if-none-match'],etag)){res.writeHead(304,headers);return res.end();}
    res.writeHead(200,{...headers,'content-type':'application/zip','content-length':v.bytes.length});
    res.end(v.bytes);
  }catch{return respond(503,{error:'aggregate_unavailable'});}
}
