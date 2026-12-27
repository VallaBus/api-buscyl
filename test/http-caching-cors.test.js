import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {mkdir,mkdtemp,rm,stat,symlink,utimes,writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {createService} from '../src.js';

const line='00000000-0000-4000-8000-000000000001',generation='20261224T120000Z-12345678';
const bytes='synthetic-zip',digest=createHash('sha256').update(bytes).digest('hex');

// No ledger on disk: nothing here may reach the origin.
const idleBudget={fetch:async()=>{throw Error('no origin in this test');},status:()=>({configured:false}),close(){}};

async function withService(settings,run){
 const directory=await mkdtemp(path.join(tmpdir(),'http-')),previous={...process.env};
 const aggregate=path.join(directory,'aggregate'),published=path.join(aggregate,'generations','12345678901234567890');
 const lineDirectory=path.join(directory,line,'generations',generation);
 await mkdir(published,{recursive:true});await mkdir(lineDirectory,{recursive:true});
 await writeFile(path.join(published,'gtfs-static.zip'),bytes);
 await writeFile(path.join(published,'manifest.json'),JSON.stringify({generationId:'12345678901234567890',complete:true,lineIds:[line],
  bytes:bytes.length,sha256:digest,tables:{},inputs:{dateFrom:'2026-12-24',dateTo:'2026-12-25',lineGenerations:{[line]:generation}}}));
 await writeFile(path.join(aggregate,'current.json'),JSON.stringify({generationId:'12345678901234567890'}));
 await writeFile(path.join(lineDirectory,'gtfs-static.zip'),bytes);
 await writeFile(path.join(lineDirectory,'manifest.json'),JSON.stringify({lineId:line,routeIds:['00000000-0000-4000-8000-000000000002'],zipSha256:settings.LINE_SHA}));
 await symlink(path.join('generations',generation),path.join(directory,line,'current'));
 Object.assign(process.env,{LINE_DATA_DIR:directory,LINE_LIST_JSON:JSON.stringify([{lineId:line}]),LINE_AGGREGATE_ENABLED:'true',LINE_AGGREGATE_RT_ENABLED:'false',...settings});
 const server=createService({now:()=>Date.parse(settings.NOW??'2026-12-24T12:00:00Z'),originBudget:idleBudget});
 try{
  await new Promise((resolve,reject)=>{server.once('error',reject);server.listen(0,'127.0.0.1',resolve);});
  await run(`http://127.0.0.1:${server.address().port}`,{lineZip:path.join(lineDirectory,'gtfs-static.zip'),aggregateZip:path.join(published,'gtfs-static.zip')});
 }finally{
  server.closeAllConnections();await new Promise(resolve=>server.close(resolve));
  for(const name of Object.keys(process.env))if(!(name in previous))delete process.env[name];
  Object.assign(process.env,previous);await rm(directory,{recursive:true,force:true});
 }
}

test('static archives answer 304 when the consumer already has them',async()=>{
 await withService({},async base=>{
  for(const route of ['/v1/gtfs/aggregate/gtfs-static.zip',`/v1/gtfs/lines/${line}/gtfs-static.zip`]){
   const first=await fetch(base+route),etag=first.headers.get('etag');
   assert.equal(first.status,200);assert.equal(await first.text(),bytes);
   assert.match(etag,/^"[^"]+"$/);assert.equal(first.headers.get('cache-control'),'no-cache');
   for(const known of [etag,'W/'+etag,`"other", ${etag}`,'*']){
    const repeated=await fetch(base+route,{headers:{'if-none-match':known}});
    assert.equal(repeated.status,304);assert.equal(await repeated.text(),'');assert.equal(repeated.headers.get('etag'),etag);
   }
   const changed=await fetch(base+route,{headers:{'if-none-match':'"other"'}});
   assert.equal(changed.status,200);assert.equal(await changed.text(),bytes);
  }
  const aggregate=await fetch(base+'/v1/gtfs/aggregate/gtfs-static.zip');
  assert.equal(aggregate.headers.get('etag'),`"${digest}"`);await aggregate.text();
 });
});

test('a line archive changed in place, with the same size and date, is downloaded again',async()=>{
 await withService({},async (base,{lineZip})=>{
  const route=`${base}/v1/gtfs/lines/${line}/gtfs-static.zip`;
  const first=await fetch(route),etag=first.headers.get('etag');await first.text();
  assert.equal(etag,`"${digest}"`);
  const {atime,mtime}=await stat(lineZip),other=bytes.toUpperCase();assert.equal(other.length,bytes.length);
  await writeFile(lineZip,other);await utimes(lineZip,atime,mtime);
  const changed=await fetch(route,{headers:{'if-none-match':etag}});
  assert.equal(changed.status,200);assert.equal(await changed.text(),other);assert.notEqual(changed.headers.get('etag'),etag);
 });
});
test('a line archive that does not match its manifest is not served',async()=>{
 await withService({LINE_SHA:digest},async (base,{lineZip})=>{
  const route=`${base}/v1/gtfs/lines/${line}/gtfs-static.zip`,known={headers:{'if-none-match':`"${digest}"`}};
  const good=await fetch(route);assert.equal(good.status,200);assert.equal(await good.text(),bytes);
  assert.equal((await fetch(route,known)).status,304);
  for(const wrong of [bytes.toUpperCase(),bytes.slice(0,-1),''])for(const options of [{},known]){
   await writeFile(lineZip,wrong);const answer=await fetch(route,options);
   assert.equal(answer.status,503);assert.equal(answer.headers.get('etag'),null);assert.equal((await answer.json()).error,'line_unavailable');
  }
  await writeFile(lineZip,bytes);assert.equal((await fetch(route,known)).status,304);
 });
});
test('304 answers have no body headers and keep the coverage of the archive',async()=>{
 await withService({},async base=>{
  const route=base+'/v1/gtfs/aggregate/gtfs-static.zip',answer=await fetch(route,{headers:{'if-none-match':`"${digest}"`}});
  assert.equal(answer.status,304);assert.equal(answer.headers.get('content-length'),null);assert.equal(answer.headers.get('content-type'),null);
  assert.equal(answer.headers.get('cache-control'),'no-cache');assert.equal(answer.headers.get('x-aggregate-status'),'published');
  assert.equal(answer.headers.get('x-aggregate-date-to'),'2026-12-25');
 });
});
test('an expired aggregate says so also in a 304',async()=>{
 await withService({NOW:'2026-12-27T12:00:00Z'},async base=>{
  const route=base+'/v1/gtfs/aggregate/gtfs-static.zip';
  for(const [headers,status] of [[{},200],[{'if-none-match':`"${digest}"`},304]]){
   const answer=await fetch(route,{headers});await answer.text();
   assert.equal(answer.status,status);assert.equal(answer.headers.get('x-aggregate-status'),'expired');
  }
 });
});
test('a corrupt or missing archive is never confirmed with a 304',async()=>{
 await withService({},async (base,{aggregateZip,lineZip})=>{
  const aggregate=base+'/v1/gtfs/aggregate/gtfs-static.zip',known={headers:{'if-none-match':`"${digest}"`}};
  await writeFile(aggregateZip,bytes.toUpperCase());
  const corrupt=await fetch(aggregate,known);assert.equal(corrupt.status,503);await corrupt.text();
  await rm(aggregateZip);const missing=await fetch(aggregate,known);assert.equal(missing.status,503);await missing.text();
  await rm(lineZip);const noLine=await fetch(`${base}/v1/gtfs/lines/${line}/gtfs-static.zip`,known);
  assert.ok(noLine.status>=400);assert.equal(noLine.headers.get('etag'),null);await noLine.text();
 });
});

test('CORS is off by default',async()=>{
 await withService({},async base=>{
  const response=await fetch(base+'/v1/health',{headers:{origin:'https://app.example'}});
  assert.equal(response.headers.get('access-control-allow-origin'),null);await response.text();
  assert.equal((await fetch(base+'/v1/health',{method:'OPTIONS'})).status,405);
 });
});

test('CORS answers only the configured sites, on data, errors and preflight',async()=>{
 await withService({CORS_ALLOW_ORIGIN:'https://app.example, https://other.example'},async base=>{
  for(const route of ['/v1/health','/v1/missing','/v1/gtfs/aggregate/gtfs-static.zip']){
   const allowed=await fetch(base+route,{headers:{origin:'https://app.example'}});
   assert.equal(allowed.headers.get('access-control-allow-origin'),'https://app.example');
   assert.match(allowed.headers.get('vary'),/origin/i);
   assert.match(allowed.headers.get('access-control-expose-headers'),/ETag/);await allowed.text();
   const denied=await fetch(base+route,{headers:{origin:'https://evil.example'}});
   assert.equal(denied.headers.get('access-control-allow-origin'),null);await denied.text();
  }
  const preflight=await fetch(base+'/v1/realtime/interest',{method:'OPTIONS',headers:{origin:'https://app.example','access-control-request-method':'POST','access-control-request-headers':'authorization,content-type'}});
  assert.equal(preflight.status,204);
  assert.match(preflight.headers.get('access-control-allow-methods'),/POST/);
  assert.match(preflight.headers.get('access-control-allow-headers'),/authorization/i);
 });
 await withService({CORS_ALLOW_ORIGIN:'*'},async base=>{
  const response=await fetch(base+'/v1/health',{headers:{origin:'https://any.example'}});
  assert.equal(response.headers.get('access-control-allow-origin'),'*');await response.text();
 });
});
