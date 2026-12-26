import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {mkdir,mkdtemp,rm,symlink,writeFile} from 'node:fs/promises';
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
 await writeFile(path.join(lineDirectory,'manifest.json'),JSON.stringify({lineId:line,routeIds:['00000000-0000-4000-8000-000000000002']}));
 await symlink(path.join('generations',generation),path.join(directory,line,'current'));
 Object.assign(process.env,{LINE_DATA_DIR:directory,LINE_LIST_JSON:JSON.stringify([{lineId:line}]),LINE_AGGREGATE_ENABLED:'true',LINE_AGGREGATE_RT_ENABLED:'false',...settings});
 const server=createService({now:()=>Date.parse('2026-12-24T12:00:00Z'),originBudget:idleBudget});
 try{
  await new Promise((resolve,reject)=>{server.once('error',reject);server.listen(0,'127.0.0.1',resolve);});
  await run(`http://127.0.0.1:${server.address().port}`);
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
