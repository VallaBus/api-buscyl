// Tests use an in-memory transport. Production always uses the durable budget.
import {createService as service} from '../src.js';
export {proxyFetch} from '../src.js';
export function createService(options={}) {
 let cooldown=0;
 return service({...options,originBudget:{fetch:async(url,opts,fn)=>{
  if(Date.now()<cooldown) throw Object.assign(Error('origin_rate_limited'),{status:429,retryAfter:'60'});
  const response=await fn(url,opts);
  if(response.status===429) cooldown=Date.now()+1000*Number(response.headers?.get?.('retry-after') || 1800);
  return response;
 },status:()=>({}),close:()=>{}}});
}
