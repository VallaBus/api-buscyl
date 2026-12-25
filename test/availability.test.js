import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp,mkdir,writeFile,readFile,rm,rename,symlink,cp,readlink} from 'node:fs/promises';
import {createHash} from 'node:crypto';
import path from 'node:path';
import os from 'node:os';
import {createAggregateVerifier,serveAggregateStatic} from '../feeds/aggregate-serve.mjs';
import {publishedInputs} from '../feeds/aggregate-rt.mjs';
import {createService} from '../src.js';

const id='00000000-0000-4000-8000-000000000001',g='12345678901234567890',g2='abcdef12345678901234';
const lineGen='20261224T120000Z-12345678';
const digest=b=>createHash('sha256').update(b).digest('hex');
const at=Date.parse('2026-12-24T12:00:00Z');
async function fixture(){
 const dir=await mkdtemp(path.join(os.tmpdir(),'availability-')),root=path.join(dir,'aggregate');
 async function generation(id,bytes='zip-original'){
  const dest=path.join(root,'generations',id);await mkdir(dest,{recursive:true});
  const m={generationId:id,complete:true,lineIds:[globalThis.String('00000000-0000-4000-8000-000000000001')],
    bytes:Buffer.byteLength(bytes),sha256:digest(bytes),inputs:{dateFrom:'2026-12-24',dateTo:'2026-12-25',lineGenerations:{[globalThis.String('00000000-0000-4000-8000-000000000001')]:lineGen}},tables:{}};
  await writeFile(path.join(dest,'gtfs-static.zip'),bytes);await writeFile(path.join(dest,'manifest.json'),JSON.stringify(m));
  return {dest,m};
 }
 const first=await generation(g);
 const point=async id=>writeFile(path.join(root,'current.json'),JSON.stringify({generationId:id}));
 await point(g);await writeFile(path.join(root,'status.json'),JSON.stringify({status:'published'}));
 return {dir,root,first,generation,point,cleanup:()=>rm(dir,{recursive:true,force:true})};
}
test('verified archive coalesces hashing and detects same-size mutation and bad metadata',async()=>{
 const f=await fixture();let chunks=0;
 const v=createAggregateVerifier({lineDataDir:f.dir,now:()=>at,getExpected:async()=>[id],onHashChunk:async()=>{chunks++;}});
 try{
  const [a,b]=await Promise.all([v.current(),v.current()]);assert.equal(a.generationId,g);assert.equal(b.status,'published');assert.equal(chunks,1);
  await v.current();assert.equal(chunks,1);
  await writeFile(path.join(f.first.dest,'gtfs-static.zip'),'zip-mutated!');
  assert.equal(Buffer.byteLength('zip-mutated!'),Buffer.byteLength('zip-original'));
  await assert.rejects(v.current());
  await writeFile(path.join(f.first.dest,'gtfs-static.zip'),'zip-original');
  const mf=path.join(f.first.dest,'manifest.json');
  for(const change of [{sha256:'0'.repeat(64)},{bytes:99},{complete:false},{lineIds:[]},
    {inputs:{...f.first.m.inputs,dateFrom:'2026-02-31'}},{inputs:{...f.first.m.inputs,lineGenerations:{[id]:'../escape'}}}]){
    await writeFile(mf,JSON.stringify({...f.first.m,...change}));await assert.rejects(v.current());
  }
  await writeFile(mf,JSON.stringify(f.first.m));await writeFile(path.join(f.root,'current.json'),'{"generationId":"../escape"}');
  await assert.rejects(v.current());
  await f.point(g);await rm(path.join(f.first.dest,'gtfs-static.zip'));await assert.rejects(v.current());
  await symlink('/etc/hosts',path.join(f.first.dest,'gtfs-static.zip'));await assert.rejects(v.current());
 }finally{await f.cleanup();}
});
test('ZIP size limit rejects oversized manifests before reading and future coverage is not operational',async()=>{
 const f=await fixture(),old=process.env.AGGREGATE_MAX_ZIP_BYTES;let chunks=0;
 const v=createAggregateVerifier({lineDataDir:f.dir,now:()=>at,getExpected:async()=>[id],onHashChunk:async()=>{chunks++;}});
 const mf=path.join(f.first.dest,'manifest.json');
 try{
  process.env.AGGREGATE_MAX_ZIP_BYTES='4';await assert.rejects(v.current());assert.equal(chunks,0);
  process.env.AGGREGATE_MAX_ZIP_BYTES='';await assert.rejects(v.current());
  delete process.env.AGGREGATE_MAX_ZIP_BYTES;
  await writeFile(mf,JSON.stringify({...f.first.m,bytes:268435457}));await assert.rejects(v.current());assert.equal(chunks,0);
  process.env.AGGREGATE_MAX_ZIP_BYTES='100';
  await writeFile(mf,JSON.stringify({...f.first.m,inputs:{...f.first.m.inputs,dateFrom:'2026-12-25'}}));
  const result=await v.current();assert.equal(result.status,'not_yet_valid');assert.equal(result.operational,false);
  await assert.rejects(publishedInputs(f.dir,v),/not_yet_valid/);
 }finally{if(old===undefined)delete process.env.AGGREGATE_MAX_ZIP_BYTES;else process.env.AGGREGATE_MAX_ZIP_BYTES=old;await f.cleanup();}
});
test('pointer swap and file replacement during hashing cannot return mixed or unverified bytes',async()=>{
 const f=await fixture();await f.generation(g2,'new-verified');let swapped=false,hashes=0;
 const v=createAggregateVerifier({lineDataDir:f.dir,now:()=>at,getExpected:async()=>[id],
   onHashChunk:async()=>{hashes++;if(!swapped){swapped=true;await f.point(g2);}}});
 try{
  const out=await v.current();assert.equal(out.generationId,g2);assert.equal(out.bytes.toString(),'new-verified');assert.equal(hashes,2);
  await f.point(g);let replaced=false;
  const w=createAggregateVerifier({lineDataDir:f.dir,now:()=>at,getExpected:async()=>[id],onHashChunk:async()=>{
    if(!replaced){replaced=true;const tmp=path.join(f.first.dest,'replacement');await writeFile(tmp,'bad-replaced');await rename(tmp,path.join(f.first.dest,'gtfs-static.zip'));}
  }});
  await assert.rejects(w.current());
 }finally{await f.cleanup();}
});
test('retained, Madrid expiry and HTTP readiness preserve historical ZIP without origin calls',async()=>{
 const f=await fixture();const env={...process.env};let clock=at,calls=0,worker={enabled:true,state:'running',running:true};
 Object.assign(process.env,{LINE_DATA_DIR:f.dir,LINE_LIST_JSON:JSON.stringify([{lineId:id}]),LINE_AGGREGATE_ENABLED:'true',LINE_AGGREGATE_RT_ENABLED:'false'});
 const budget={status:()=>({configured:true,remaining:{static:0},blocked:false}),start:async()=>{},close:()=>{},fetch:()=>{calls++;throw Error('forbidden');}};
 const server=createService({now:()=>clock,originBudget:budget,getWorkerStatus:()=>worker,fetchFn:()=>{calls++;throw Error('forbidden');}});
 await new Promise(r=>server.listen(0,'127.0.0.1',r));const base='http://127.0.0.1:'+server.address().port;
 try{
  let r=await fetch(base+'/v1/ready');assert.equal(r.status,200);assert.equal((await r.json()).static.freshness,'retained');
  await writeFile(path.join(f.root,'status.json'),JSON.stringify({status:'published'}));
  worker={enabled:true,state:'circuit_open',running:false};
  const v=createAggregateVerifier({lineDataDir:f.dir,now:()=>clock,getExpected:async()=>[id],getRuntimeStatus:()=>({scheduler:worker})});
  assert.equal((await v.current()).status,'retained');
  worker={enabled:true,state:'running',running:true};
  await writeFile(path.join(f.dir,'.scheduler-status.json'),JSON.stringify({[id]:{status:'failed'}}));
  assert.equal((await v.current()).status,'retained');
  clock=Date.parse('2026-12-25T22:59:59Z');assert.equal((await v.current()).operational,true);
  clock=Date.parse('2026-12-25T23:00:00Z');
  r=await fetch(base+'/v1/ready');assert.equal(r.status,503);assert.equal((await r.json()).static.freshness,'expired');
  r=await fetch(base+'/gtfs/aggregate/gtfs-static.zip');assert.equal(r.status,200);assert.equal(r.headers.get('x-aggregate-status'),'expired');assert.equal(await r.text(),'zip-original');
  clock=Date.parse('2026-12-23T12:00:00Z');
  r=await fetch(base+'/v1/ready');assert.equal(r.status,503);assert.equal((await r.json()).static.freshness,'not_yet_valid');
  r=await fetch(base+'/gtfs/aggregate/gtfs-static.zip');assert.equal(r.status,200);assert.equal(r.headers.get('x-aggregate-status'),'not_yet_valid');
  await assert.rejects(publishedInputs(f.dir,v),/not_yet_valid/);
  clock=Date.parse('2026-12-25T23:00:00Z');
  await assert.rejects(publishedInputs(f.dir,v),/expired/);
  assert.equal((await fetch(base+'/v1/health')).status,200);
  await writeFile(path.join(f.first.dest,'gtfs-static.zip'),'zip-mutated!');
  assert.equal((await fetch(base+'/gtfs/aggregate/gtfs-static.zip')).status,503);assert.equal(calls,0);
 }finally{server.closeAllConnections();await new Promise(r=>server.close(r));for(const k of Object.keys(process.env))if(!(k in env))delete process.env[k];Object.assign(process.env,env);await f.cleanup();}
});
test('optional authorized local snapshot remains byte-identical across isolated copy', {skip:!process.env.TEST_SEED_DIR},async()=>{
 const seed=process.env.TEST_SEED_DIR,tmp=await mkdtemp(path.join(os.tmpdir(),'seed-copy-'));
 try{
  await cp(seed,tmp,{recursive:true,verbatimSymlinks:true});
  const ptr=JSON.parse(await readFile(path.join(seed,'aggregate/current.json'))).generationId;
  const manifest=JSON.parse(await readFile(path.join(seed,'aggregate/generations',ptr,'manifest.json')));
  const v=createAggregateVerifier({lineDataDir:tmp,now:()=>at,getExpected:async()=>[...manifest.lineIds].sort()});
  const verified=await v.current();assert.equal(digest(verified.bytes),manifest.sha256);assert.ok(manifest.lineIds.length>0);
  let count=0;
  for(const id of manifest.lineIds){
   const relative=path.join(id,'generations',manifest.inputs.lineGenerations[id],'gtfs-static.zip');
   const original=await readFile(path.join(seed,relative)),copy=await readFile(path.join(tmp,relative));
   assert.equal(digest(copy),digest(original));count++;
  }
  console.log('SEED SHA',JSON.stringify({lines:count,aggregate:manifest.sha256,generation:ptr}));
  assert.equal(count,manifest.lineIds.length);
 }finally{await rm(tmp,{recursive:true,force:true});}
});
