import test from 'node:test';
import assert from 'node:assert/strict';
import {createServer} from 'node:http';
import {mkdtemp,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {directFetch} from '../src.js';
import {createOriginBudget} from '../feeds/origin-budget.mjs';
const delay=ms=>new Promise(r=>setTimeout(r,ms));
async function withOrigin(handler, run){
 const server=createServer(handler);
 await new Promise(r=>server.listen(0,'127.0.0.1',r));
 const directory=await mkdtemp(path.join(tmpdir(),'direct-transport-'));
 const budget=createOriginBudget({directory,env:{ORIGIN_MIN_INTERVAL_MS:'0',ORIGIN_MAX_CONCURRENT:'1'}});
 const url=(name)=>'http://127.0.0.1:'+server.address().port+'/mobileappgatewayserviceapi/api/'+name;
 try{return await run(budget,url);}
 finally{server.closeAllConnections();await new Promise(r=>server.close(r));budget.close();await delay(40);await rm(directory,{recursive:true,force:true});}
}
test('direct transport never follows a redirect: one reservation, zero target hits',async()=>{
 let first=0,target=0;
 await withOrigin((req,res)=>{
  if(req.url.endsWith('/lines')){first++;res.writeHead(302,{Location:'/mobileappgatewayserviceapi/api/topology/stops'});res.end('redirect');}
  else {target++;res.end('[]');}
 },async(budget,url)=>{
  const response=await budget.fetch(url('topology/lines'),{},directFetch);
  assert.equal(response.status,302);assert.equal(first,1);assert.equal(target,0);assert.equal(budget.status().counts.total,1);
 });
});
test('direct transport retains concurrency slot until bounded full body',async()=>{
 let hits=0, release,start;
 const bodyStarted=new Promise(r=>start=r);
 await withOrigin((req,res)=>{
  hits++;
  if(req.url.endsWith('/lines')){res.writeHead(200,{'content-type':'application/json'});res.write('[');release=()=>res.end(']');start();}
  else res.end('[]');
 },async(budget,url)=>{
  const one=budget.fetch(url('topology/lines'),{},directFetch);
  await bodyStarted;
  const two=budget.fetch(url('topology/routes'),{},directFetch);
  await delay(50);assert.equal(hits,1);release();
  assert.deepEqual(await (await one).json(),[]);assert.deepEqual(await (await two).json(),[]);
  assert.equal(hits,2);assert.equal(budget.status().counts.total,2);
 });
});
test('direct response body cannot exceed 20MiB',async()=>{
 await withOrigin((req,res)=>{
  res.writeHead(200,{'content-type':'application/json'});res.end(Buffer.alloc(20*1024*1024+1,0x20));
 },async(budget,url)=>{
  await assert.rejects(budget.fetch(url('topology/lines'),{},directFetch),/Origin response too large/);
  assert.equal(budget.status().counts.total,1);
 });
});
test('direct 401/403 and 429 preserve status then shared ledger blocks further transport',async()=>{
 for(const status of [401,403,429]){
  let hits=0;
  await withOrigin((req,res)=>{
   hits++;res.writeHead(status,{'Retry-After':'60'});res.end('not necessarily JSON');
  },async(budget,url)=>{
   const response=await budget.fetch(url('topology/lines'),{},directFetch);
   assert.equal(response.status,status);assert.equal(response.headers.get('Retry-After'),'60');
   await assert.rejects(budget.fetch(url('estimations'),{},directFetch),e=>e.code===(status===429?'origin_cooldown':'origin_access_blocked'));
   assert.equal(hits,1);assert.equal(budget.status().counts.total,1);
  });
 }
});
