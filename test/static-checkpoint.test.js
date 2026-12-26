import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp,rm,readFile,readdir,readlink} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {spawn} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {createService} from '../src.js';
import {createOriginBudget} from '../feeds/origin-budget.mjs';
import {lines,routes,stops,operator,shape,trips,arrivals} from '../fixtures/synthetic.mjs';
const script=fileURLToPath(new URL('../feeds/generate-line.py',import.meta.url));
function run(args,env){return new Promise((resolve,reject)=>{const child=spawn('python3',[script,...args],{env});let stderr='';child.stdout.resume();child.stderr.on('data',x=>stderr+=x);child.on('error',reject);child.on('close',code=>resolve({code,stderr}));});}
const close=async app=>{app.closeAllConnections();await new Promise(r=>app.close(r));await new Promise(r=>setTimeout(r,60));};

test('experimental exact checkpoint resumes physical work after budget exhaustion; source identity and LKG stay valid',async()=>{
 const dir=await mkdtemp(path.join(tmpdir(),'checkpoint-gen-'));const line=lines[0].iIdLinea;let port=0,app,budget,physical=[];
 const fetchFn=async url=>{const u=new URL(url),name=u.pathname.split('/api/').at(-1);const date=u.searchParams.get('date');physical.push([name,date]);let data;
  if(name==='topology/lines')data=lines;if(name==='topology/routes')data=routes;if(name==='topology/stops')data=stops;if(name==='cartography/operators')data=[operator];if(name==='cartography/routeCoordinates')data=shape;if(name==='timetable/trips')data=trips(u.searchParams.get('routeAppId'),date);if(name==='timetable/theoreticalarrivaltimes')data=arrivals(date);assert(data,name);return {ok:true,status:200,headers:new Headers(),json:async()=>data};};
 const start=async cap=>{budget=createOriginBudget({directory:dir,env:{ORIGIN_DAILY_MAX_REQUESTS:String(cap),ORIGIN_STATIC_DAILY_MAX_REQUESTS:String(cap),ORIGIN_REALTIME_DAILY_MAX_REQUESTS:'0',ORIGIN_MIN_INTERVAL_MS:'0',ORIGIN_MAX_CONCURRENT:'1'}});app=createService({originBudget:budget,fetchFn,ttl:{static:0,schedule:0,realtime:0}});await new Promise((r,j)=>{app.once('error',j);app.listen(port,'127.0.0.1',r);});port=app.address().port;};
 const args=['--line',line,'--operator','TEST','--start-date','2030-01-01','--days','4','--workers','1'];const env=()=>({PATH:process.env.PATH,HOME:process.env.HOME,LINE_DATA_DIR:dir,LINE_SOURCE_URL:'http://127.0.0.1:'+port,LINE_REQUEST_INTERVAL_MS:'0',LINE_TOPOLOGY_CACHE_SECONDS:'0',LINE_STATIC_MODE:'incremental',LINE_STATIC_CHECKPOINT_ENABLED:'true',LINE_LIST_REFRESH_MODE:'all'});
 try{
  await start(8);const fail=await run(args,env());assert.equal(fail.code,76,fail.stderr);assert.equal(physical.length,8);assert.equal(budget.status().counts.total,8);await assert.rejects(readlink(path.join(dir,line,'current')));
  const completed=physical.filter(x=>x[0]==='timetable/trips'||x[0]==='timetable/theoreticalarrivaltimes');assert.equal(completed.length,3);
  const records=await readdir(path.join(dir,line,'.exact-checkpoints-v1'),{recursive:true});assert.equal(records.filter(x=>x.endsWith('.json')).length,3);
  await close(app);app=null;
  // Synthetic test raises the cap deliberately; this does not change any live
  // budget or refund earlier attempts. Same-day restart retains ledger8.
  await start(30);physical=[];const resumed=await run(args,env());assert.equal(resumed.code,0,resumed.stderr);
  assert.equal(physical.filter(x=>x[0].startsWith('timetable/')).length,5,'three completed physical keys must not repeat');assert.equal(budget.status().counts.total,8+physical.length);
  const manifest=JSON.parse(await readFile(path.join(dir,line,'current','manifest.json'),'utf8'));assert.equal(manifest.checkpointMetrics.hits,3);assert.equal(manifest.checkpointMetrics.writes,5);assert.equal(manifest.counts.length,4);
  const prior=await readlink(path.join(dir,line,'current'));
  // Unchanged same-day restart validates exact receipts, not newly inferred age.
  const again=await run(args,env());assert.equal(again.code,0,again.stderr);const newManifest=JSON.parse(await readFile(path.join(dir,line,'current','manifest.json'),'utf8'));assert.deepEqual(newManifest.arrivalFetchedAt,manifest.arrivalFetchedAt);assert.deepEqual(newManifest.listFetchedAt,manifest.listFetchedAt);assert.notEqual(await readlink(path.join(dir,line,'current')),prior);
 }finally{if(app)await close(app);await rm(dir,{recursive:true,force:true});}
});
