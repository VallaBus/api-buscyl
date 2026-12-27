import test from 'node:test';
import assert from 'node:assert/strict';
import {features} from '../feeds/features.mjs';
test('no selected lines, no background producers; selected defaults only GPS',()=>{
 assert.deepEqual(features({}),{selected:false,updates:false,aggregate:false,rt:false,rtMode:'demand',vp:false,tu:false,predictions:false,batchedVp:true});
 assert.equal(features({LINE_SELECTION:'[]'}).updates,false);
 assert.equal(features({LINE_AGGREGATE_ENABLED:'true',LINE_AGGREGATE_RT_ENABLED:'true'}).rt,false);
 assert.equal(features({LINE_CATALOG_FILE:'/missing/catalog'}).updates,false);
 assert.equal(features({LINE_LIST_JSON:'[{}]'}).updates,false);
 for(const env of [{LINE_SELECTION:'all'},{LINE_LIST_JSON:'[{"lineId":"00000000-0000-4000-8000-000000000001"}]'}]){
   const f=features(env);assert.equal(f.updates,true);assert.equal(f.aggregate,true);assert.equal(f.vp,true);assert.equal(f.tu,false);assert.equal(f.predictions,true);
 }
 assert.equal(features({LINE_SELECTION:'all',LINE_UPDATES_ENABLED:'false',LINE_AGGREGATE_RT_ENABLED:'false'}).updates,false);
 assert.equal(features({LINE_SELECTION:'all',LINE_AGGREGATE_RT_ENABLED:'false'}).vp,false);
 assert.equal(features({LINE_SELECTION:'all',LINE_AGGREGATE_RT_MODE:'periodic',LINE_AGGREGATE_TU_ENABLED:'true',LINE_AGGREGATE_PREDICTIONS_ENABLED:'true'}).predictions,true);
 assert.equal(features({LINE_SELECTION:'all',LINE_AGGREGATE_RT_MODE:'demand',LINE_AGGREGATE_PREDICTIONS_ENABLED:'false'}).predictions,false);
});
test('direct API with no catalogue makes no background requests and obeys finite origin ledger',async()=>{
 const {createServer}=await import('node:http');
 const {createOriginBudget}=await import('../feeds/origin-budget.mjs');
 const {createService}=await import('../src.js');
 const {mkdtemp,rm}=await import('node:fs/promises');
 const {tmpdir}=await import('node:os');const {join}=await import('node:path');
 let hits=0;const origin=createServer((req,res)=>{hits++;res.writeHead(200,{'content-type':'application/json'});res.end('[]')});
 await new Promise(r=>origin.listen(0,'127.0.0.1',r));
 const old={...process.env};for(const k of ['LINE_SELECTION','LINE_LIST_JSON','LINE_CATALOG_FILE','OUTBOUND_PROXY_URL'])delete process.env[k];
 const dir=await mkdtemp(join(tmpdir(),'direct-origin-'));
 const budget=createOriginBudget({directory:dir,env:{ORIGIN_MIN_INTERVAL_MS:'0'}});
 const app=createService({baseUrl:'http://127.0.0.1:'+origin.address().port+'/mobileappgatewayserviceapi/api/',originBudget:budget});
 await new Promise(r=>app.listen(0,'127.0.0.1',r));
 try{
  const base='http://127.0.0.1:'+app.address().port;
  assert.equal((await fetch(base+'/v1/health')).status,200);assert.equal(hits,0);
  assert.equal((await fetch(base+'/v1/lines')).status,200);assert.equal(hits,1);
  assert.equal((await fetch(base+'/v1/lines')).status,200);assert.equal(hits,1);
  assert.equal(budget.status().counts.total,1);
 }finally{
  app.closeAllConnections();origin.closeAllConnections();await Promise.all([new Promise(r=>app.close(r)),new Promise(r=>origin.close(r))]);
  budget.close();await rm(dir,{recursive:true,force:true});for(const k of Object.keys(process.env))if(!(k in old))delete process.env[k];Object.assign(process.env,old);
 }
});
test('a different pending selection cannot report prior ready lines',async()=>{
 const {mkdtemp,writeFile,rm}=await import('node:fs/promises');
 const {tmpdir}=await import('node:os');const {join}=await import('node:path');
 const {createHash}=await import('node:crypto');
 const {createService}=await import('../src.js');
 const {createOriginBudget}=await import('../feeds/origin-budget.mjs');
 const {configuredIds}=await import('../feeds/aggregate-serve.mjs');
 const A='00000000-0000-4000-8000-000000000001', B='00000000-0000-4000-8000-000000000002';
 const dir=await mkdtemp(join(tmpdir(),'selection-progress-')),old={...process.env};
 const stamp=new Date().toISOString();
 const day=new Intl.DateTimeFormat('sv-SE',{timeZone:'Europe/Madrid',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date());
 await writeFile(join(dir,'.resolved-selection.json'),JSON.stringify({
  version:1,selection:[A],selectionKey:createHash('sha256').update(JSON.stringify([A])).digest('hex'),
  entries:[{lineId:A,operatorId:'TEST',shortName:'TEST'}],receipts:{lines:stamp,operators:stamp}
 }));
 await writeFile(join(dir,'.coverage.json'),JSON.stringify([{lineId:A,dateFrom:day,dateTo:day,missingDates:[]}]));
 await writeFile(join(dir,'.scheduler-status.json'),JSON.stringify({[A]:{date:day,status:'published'}}));
 await writeFile(join(dir,'.selection-status.json'),JSON.stringify({selection:[A],date:day,status:'resolved',count:1}));
 for(const k of ['LINE_LIST_JSON','LINE_CATALOG_FILE'])delete process.env[k];
 Object.assign(process.env,{LINE_DATA_DIR:dir,LINE_SELECTION:JSON.stringify([A]),LINE_AGGREGATE_RT_ENABLED:'false'});
 assert.deepEqual(await configuredIds(),[A]);
 process.env.LINE_SELECTION=JSON.stringify([B]);
 await assert.rejects(configuredIds());
 // Wait for the real budget's asynchronous lock acquisition before serving.
 // The status endpoint deliberately need not await it; otherwise teardown can
 // race the lock-file creation while removing this temporary directory.
 const budget=createOriginBudget({directory:dir,env:{ORIGIN_MIN_INTERVAL_MS:'0'}});
 let hits=0;const app=createService({originBudget:budget,fetchFn:async()=>{hits++;throw Error('no origin')}});
 await new Promise(r=>app.listen(0,'127.0.0.1',r));
 try{
  await budget.start();
  const result=await (await fetch('http://127.0.0.1:'+app.address().port+'/v1/gtfs/status')).json();
  assert.equal(result.progress.expected,1);assert.equal(result.progress.ready,0);
  assert.equal(result.progress.updatedToday,0);assert.equal(result.selection,null);assert.deepEqual(result.lines,{});
  assert.equal(hits,0);
 }finally{app.closeAllConnections();await new Promise(r=>app.close(r));await rm(dir,{recursive:true,force:true});
 for(const k of Object.keys(process.env))if(!(k in old))delete process.env[k];Object.assign(process.env,old);}
});
