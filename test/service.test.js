import { test } from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
const releaseVersion=JSON.parse(readFileSync(new URL('../package.json',import.meta.url),'utf8')).version;
import { createService, proxyFetch } from '../fixtures/mock-service.mjs';

const reply = (data,status=200,headers=new Headers()) => ({
  ok:status>=200 && status<300,status,headers,json:async()=>data
});
export async function listen(app) {
  await new Promise((resolve,reject)=>{app.once('error',reject);app.listen(0,'127.0.0.1',resolve);});
  return 'http://127.0.0.1:'+app.address().port;
}
export async function close(app) {
  app.closeAllConnections();
  await new Promise(resolve=>app.close(resolve));
}
test('cache coalesces requests, preserves empty results and reports stale',async()=>{
  let calls=0, clock=0, fail=false;
  const app=createService({now:()=>clock,ttl:{static:10,schedule:10,realtime:10},staleMs:20,
    fetchFn:async()=>{calls++;if(fail)throw Error('offline');return reply([]);}});
  const base=await listen(app);
  try {
    const results=await Promise.all(Array.from({length:5},()=>fetch(base+'/lines').then(r=>r.json())));
    assert.equal(calls,1);assert.deepEqual(results[0].data,[]);
    clock=11;fail=true;
    assert.equal((await fetch(base+'/lines').then(r=>r.json())).meta.cache,'stale');
    clock=31;assert.equal((await fetch(base+'/lines')).status,502);
  } finally {await close(app);}
});
test('compatible routes preserve payload and enforce methods',async()=>{
  const seen=[];
  const app=createService({fetchFn:async(url,options)=>{seen.push({url:String(url),...options});return reply({ok:true});}});
  const base=await listen(app);
  try {
    const route=base+'/mobileappgatewayserviceapi/api/vehiclestatus/vehiclepositions';
    assert.equal((await fetch(route)).status,405);
    assert.deepEqual(await fetch(route+'?x=1',{method:'POST',body:'["id"]'}).then(r=>r.json()),{ok:true});
    assert.equal(seen[0].body,'["id"]');assert.match(seen[0].url,/\?x=1$/);
    assert.equal((await fetch(base+'/trips?date=invalid')).status,400);
  } finally {await close(app);}
});
test('rate limit cooldown is shared',async()=>{
  let calls=0;
  const app=createService({fetchFn:async()=>{calls++;return reply({},429,new Headers({'retry-after':'60'}));}});
  const base=await listen(app);
  try {
    assert.equal((await fetch(base+'/lines')).status,429);
    assert.equal((await fetch(base+'/routes')).status,429);assert.equal(calls,1);
  } finally {await close(app);}
  assert.throws(()=>proxyFetch('http://example.org'));
});
test('position batches share per-route cache across overlapping requests',async()=>{
  const batches=[];
  const a='00000000-0000-4000-8000-000000000001';
  const b='00000000-0000-4000-8000-000000000002';
  const app=createService({fetchFn:async(_url,options)=>{
    const ids=JSON.parse(options.body);batches.push(ids);
    return reply(Object.fromEntries(ids.map(id=>[id,[]])));
  }});
  const base=await listen(app);
  try {
    await Promise.all([fetch(base+'/positions?routeIds='+a),fetch(base+'/positions?routeIds='+a+','+b)]);
    await fetch(base+'/positions?routeIds='+b);
    assert.deepEqual(batches.flat().sort(),[a,b]);
  } finally {await close(app);}
});

test('versioned health and scheduler status remain compatible',async()=>{
  const app=createService({fetchFn:async()=>reply([])});
  const base=await listen(app);
  try {
    const health=await fetch(base+'/v1/health').then(r=>r.json());
    assert.equal(health.status,'ok');assert.equal(health.version,releaseVersion);
    assert.deepEqual(await fetch(base+'/health').then(r=>r.json()),health);
    const status=await fetch(base+'/v1/gtfs/status').then(r=>r.json());
    assert.equal(status.version,releaseVersion);assert.ok(Array.isArray(status.coverage));
  } finally {await close(app);}
});
