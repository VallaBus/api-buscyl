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
