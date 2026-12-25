import test from 'node:test';
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {mkdtemp,readFile,rm} from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {createSchedulerSupervisor,schedulerProcessGroup} from '../feeds/scheduler-supervisor.mjs';
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
async function until(fn,ms=8000){const end=Date.now()+ms;while(Date.now()<end){if(await fn())return;await sleep(25);}throw Error('timeout');}
test('real detached scheduler crash cleans resistant grandchild before restart',async()=>{
 const dir=await mkdtemp(path.join(os.tmpdir(),'scheduler-group-')),file=path.join(dir,'pid');
 const code=`import os,subprocess,sys,time
p=subprocess.Popen([sys.executable,'-c',"import os,signal,time,sys;signal.signal(signal.SIGTERM,signal.SIG_IGN);open(sys.argv[1],'w').write(str(os.getpid()));time.sleep(60)",sys.argv[1]])
while not os.path.exists(sys.argv[1]): time.sleep(.01)
os._exit(1)`;
 let launches=0,firstGroup,secondSawGone=false;
 const s=createSchedulerSupervisor({enabled:true,group:schedulerProcessGroup,baseMs:30,maxMs:100,
   graceMs:100,cleanupMs:4000,pollMs:20,spawn:()=>{
    if(launches++) {secondSawGone=!schedulerProcessGroup.alive(firstGroup);return spawn('python3',['-c','import time;time.sleep(60)'],{detached:true,stdio:'ignore'});}
    const c=spawn('python3',['-c',code,file],{detached:true,stdio:'ignore'});firstGroup=c.pid;return c;
   }});
 try{
  s.start();await until(async()=>{try{return !!(await readFile(file,'utf8'));}catch{return false;}});
  await until(()=>launches>=2);assert.equal(secondSawGone,true);assert.equal(s.status().restartCount,1);
 }finally{await s.stop();if(firstGroup)schedulerProcessGroup.signal(firstGroup,'SIGKILL');await rm(dir,{recursive:true,force:true});}
});
test('unconfirmed group cleanup blocks restart and shutdown remains bounded',async()=>{
 const {EventEmitter}=await import('node:events');let t=0,id=0,launches=0;const timers=new Map(),signals=[];
 const s=createSchedulerSupervisor({enabled:true,group:{alive:()=>true,signal:(_,sig)=>signals.push(sig)},
  now:()=>t,setTimer:(fn,ms)=>{let n=++id;timers.set(n,{fn,at:t+ms});return n;},clearTimer:n=>timers.delete(n),
  graceMs:10,cleanupMs:30,pollMs:5,spawn:()=>{launches++;const c=new EventEmitter();c.pid=123;queueMicrotask(()=>c.emit('exit',1));return c;}});
 s.start();await Promise.resolve();
 while(timers.size){const [n,v]=[...timers][0];timers.delete(n);t=v.at;v.fn();}
 assert.equal(s.status().state,'cleanup_blocked');assert.equal(launches,1);
 assert.deepEqual(signals,['SIGTERM','SIGKILL']);await s.stop();assert.equal(signals.at(-1),'SIGKILL');
});
