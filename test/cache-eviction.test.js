import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createService} from '../fixtures/mock-service.mjs';

const id=n=>`00000000-0000-4000-8000-${String(n).padStart(12,'0')}`;

test('a full cache evicts the least recently used entry, not the oldest one',async()=>{
 let calls=0;
 const app=createService({maxEntries:2,now:()=>0,fetchFn:async()=>{calls++;return {ok:true,status:200,headers:new Headers(),json:async()=>[]};}});
 await new Promise((resolve,reject)=>{app.once('error',reject);app.listen(0,'127.0.0.1',resolve);});
 const get=async route=>{const before=calls,response=await fetch(`http://127.0.0.1:${app.address().port}/v1/${route}`);assert.equal(response.status,200);await response.arrayBuffer();return calls-before;};
 try{
  assert.equal(await get('lines'),1);
  assert.equal(await get(`estimations?routePointAppId=${id(1)}`),1);
  assert.equal(await get('lines'),0); // still in use
  assert.equal(await get(`estimations?routePointAppId=${id(2)}`),1); // evicts the first stop
  assert.equal(await get('lines'),0);
  assert.equal(await get(`estimations?routePointAppId=${id(1)}`),1);
 }finally{app.closeAllConnections();await new Promise(resolve=>app.close(resolve));}
});

async function fixture(t, maxEntries) {
  let now = 0, calls = 0, offline = false;
  const app = createService({
    maxEntries, now: () => now, staleMs: 60_000,
    ttl: {static: 3_600_000, schedule: 300_000, realtime: 15_000},
    fetchFn: async () => {
      if (offline) throw Error('offline');
      const serial = ++calls;
      return {ok: true, status: 200, headers: new Headers(), json: async () => [serial]};
    },
  });
  await new Promise((resolve, reject) => {
    app.once('error', reject);
    app.listen(0, '127.0.0.1', resolve);
  });
  t.after(() => {
    app.closeAllConnections();
    return new Promise(resolve => app.close(resolve));
  });
  return async (route, at, fail = false) => {
    now = at;
    offline = fail;
    const response = await fetch(`http://127.0.0.1:${app.address().port}/v1/${route}`);
    assert.equal(response.status, 200);
    return response.json();
  };
}

const geometry = `geometry?routeAppId=${id(1)}`;
const estimate = n => `estimations?routePointAppId=${id(n)}`;

test('evict an unusable estimate before a fresh geometry without renewing its receipt', async t => {
  const get = await fixture(t, 2);
  const route = await get(geometry, 0);
  await get(estimate(1), 1);
  await get('stops', 75_002);
  const hit = await get(geometry, 75_002);
  assert.equal(hit.meta.cache, 'fresh');
  assert.equal(hit.meta.receivedAt, route.meta.receivedAt);
  assert.deepEqual(hit.data, route.data);
  assert.deepEqual((await get(estimate(1), 75_002)).data, [4]);
});

test('at the inclusive stale boundary the estimate can still cover an outage', async t => {
  const get = await fixture(t, 2);
  await get(geometry, 0);
  const first = await get(estimate(1), 1);
  await get('stops', 75_001);
  const fallback = await get(estimate(1), 75_001, true);
  assert.equal(fallback.meta.cache, 'stale');
  assert.equal(fallback.meta.receivedAt, first.meta.receivedAt);
  assert.deepEqual(fallback.data, first.data);
});

test('a refreshed estimate moves behind a now older one in receipt order', async t => {
  const get = await fixture(t, 3);
  await get(geometry, 0);
  await get(estimate(1), 1);
  await get(estimate(2), 2);
  const refresh = await get(estimate(1), 70_000);
  assert.equal(refresh.meta.cache, 'refreshed');
  await get('stops', 75_003);
  assert.equal((await get(geometry, 75_003)).meta.cache, 'fresh');
  assert.equal((await get(estimate(1), 75_003)).meta.receivedAt, refresh.meta.receivedAt);
  assert.equal((await get(estimate(2), 75_003)).meta.cache, 'refreshed');
});
