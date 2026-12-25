import test from 'node:test';
import assert from 'node:assert/strict';
import {EventEmitter} from 'node:events';
import {createSchedulerSupervisor} from '../feeds/scheduler-supervisor.mjs';
function clock(){
 let t=0,id=0;const timers=new Map();
 return {now:()=>t,setTimer:(fn,ms)=>{const k=++id;timers.set(k,{fn,at:t+ms});return k;},
  clearTimer:k=>timers.delete(k),advance:ms=>{const end=t+ms;while(true){
   const next=[...timers].sort((a,b)=>a[1].at-b[1].at)[0];if(!next||next[1].at>end)break;
   timers.delete(next[0]);t=next[1].at;next[1].fn();}t=end;},size:()=>timers.size};
}
function child(){const c=new EventEmitter();c.pid=1;c.signals=[];c.kill=s=>{c.signals.push(s);return true;};return c;}
test('disabled and start-once; error plus exit schedules once, including code zero',()=>{
 const t=clock(),children=[],spawn=()=>{const c=child();children.push(c);return c;};
 const off=createSchedulerSupervisor({...t,enabled:false,spawn});off.start();assert.equal(children.length,0);
 const s=createSchedulerSupervisor({...t,enabled:true,spawn});s.start();s.start();assert.equal(children.length,1);
 children[0].emit('error',Error());assert.deepEqual(children[0].signals,['SIGTERM']);
 children[0].emit('exit',0,null);children[0].emit('close',0,null);
 assert.equal(t.size(),1);assert.equal(s.status().restartDelayMs,5000);
 t.advance(5000);assert.equal(children.length,2);children[1].emit('exit',0,null);
 assert.equal(s.status().restartDelayMs,10000);
});
test('bounded circuit, healthy reset and shutdown without overlapping children',async()=>{
 const t=clock(),children=[],s=createSchedulerSupervisor({...t,enabled:true,spawn:()=>{const c=child();children.push(c);return c;}});
 s.start();
 for(const ms of [5000,10000,20000,40000,600000]){
  children.at(-1).emit('exit',1,null);assert.equal(s.status().restartDelayMs,ms);t.advance(ms);
 }
 assert.equal(children.length,6);t.advance(600000);children.at(-1).emit('exit',0,null);
 assert.equal(s.status().restartDelayMs,5000);
 const stop=s.stop();await stop;assert.equal(t.size(),0);t.advance(1000000);assert.equal(children.length,6);
});
test('spawn failure backs off; shutdown terminates then kills a stubborn child',async()=>{
 const t=clock();let attempts=0,c=child();
 const s=createSchedulerSupervisor({...t,enabled:true,spawn:()=>{if(!attempts++)throw Error();return c;}});
 s.start();assert.equal(s.status().state,'restarting');t.advance(5000);
 const done=s.stop();assert.deepEqual(c.signals,['SIGTERM']);t.advance(5000);t.advance(15000);await done;
 assert.deepEqual(c.signals,['SIGTERM','SIGKILL']);
});
