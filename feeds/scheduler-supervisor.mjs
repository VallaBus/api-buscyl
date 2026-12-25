import {spawn as spawnChild} from 'node:child_process';

// The scheduler and its subprocesses share a detached POSIX process group.
export const schedulerProcessGroup={
  signal(pid,signal){try{process.kill(-pid,signal);return true;}catch(e){if(e.code==='ESRCH')return false;throw e;}},
  alive(pid){try{process.kill(-pid,0);return true;}catch(e){if(e.code==='ESRCH')return false;return true;}}
};

export function createSchedulerSupervisor({enabled=false,spawn=()=>spawnChild('python3',[]),
  group=null,now=Date.now,setTimer=setTimeout,clearTimer=clearTimeout,
  healthyMs=600000,windowMs=600000,maxFailures=5,baseMs=5000,maxMs=60000,
  circuitMs=600000,graceMs=5000,cleanupMs=15000,pollMs=50}={}){
  let child=null,timer=null,killTimer=null,cleanupTimer=null,stopping=false,started=false,state=enabled?'waiting':'disabled';
  let lastStart=null,lastExit=null,restarts=0,failures=[],delay=0,resolveStop=null,stopPromise=null;
  function cancel(name){
    if(name==='restart'&&timer!==null){clearTimer(timer);timer=null;}
    if(name==='kill'&&killTimer!==null){clearTimer(killTimer);killTimer=null;}
    if(name==='cleanup'&&cleanupTimer!==null){clearTimer(cleanupTimer);cleanupTimer=null;}
  }
  function signal(c,s){try{if(group&&c.pid)group.signal(c.pid,s);else c.kill(s);}catch{}}
  function schedule(){
    if(stopping||!enabled||timer!==null)return;
    const t=now();failures=failures.filter(x=>t-x<windowMs);
    delay=failures.length>=maxFailures?circuitMs:Math.min(maxMs,baseMs*2**Math.max(0,failures.length-1));
    state=failures.length>=maxFailures?'circuit_open':'restarting';
    timer=setTimer(()=>{timer=null;if(state==='circuit_open')failures=[];launch();},delay);
    timer?.unref?.();
  }
  function launch(){
    if(stopping||!enabled||child)return;
    state='starting';lastStart=now();let c;
    try{c=spawn();child=c;state='running';}
    catch{lastExit={at:now(),code:null,signal:null,reason:'spawn_error'};failures.push(now());schedule();return;}
    let done=false,errored=false,cleaning=false;
    function finalize(){
      cancel('cleanup');cancel('kill');child=null;
      if(stopping){state='stopped';resolveStop?.();return;}
      if(now()-lastStart>=healthyMs)failures=[];
      failures.push(now());restarts++;schedule();
    }
    function clean(){
      if(cleaning)return;cleaning=true;cancel('kill');
      if(!group||!c.pid||!group.alive(c.pid)){finalize();return;}
      state='cleaning';const began=now();signal(c,'SIGTERM');let killed=false;
      function poll(){
        cleanupTimer=null;
        if(!group.alive(c.pid)){finalize();return;}
        const elapsed=now()-began;
        if(elapsed>=graceMs&&!killed){signal(c,'SIGKILL');killed=true;}
        if(elapsed>=cleanupMs){
          // Fail closed. Keep the child reference so launch can never overlap.
          state='cleanup_blocked';lastExit={at:now(),code:null,signal:null,reason:'group_not_stopped'};
          if(stopping)resolveStop?.();return;
        }
        cleanupTimer=setTimer(poll,pollMs);
      }
      cleanupTimer=setTimer(poll,pollMs);
    }
    function finish(code,signalName){
      if(done||child!==c)return;done=true;
      lastExit={at:now(),code:code??null,signal:signalName??null,reason:errored?'worker_error':'exit'};
      clean();
    }
    c.once('error',()=>{
      if(done)return;errored=true;
      if(!c.pid){finish(null,null);return;}
      signal(c,'SIGTERM');
      if(killTimer===null)killTimer=setTimer(()=>signal(c,'SIGKILL'),graceMs);
    });
    c.once('exit',finish);c.once('close',finish);
  }
  function start(){if(started||stopping)return;started=true;if(enabled)launch();}
  function stop(){
    if(stopPromise)return stopPromise;
    stopping=true;cancel('restart');
    stopPromise=new Promise(resolve=>{
      resolveStop=resolve;
      if(!child){state='stopped';resolve();return;}
      if(state==='cleanup_blocked'){signal(child,'SIGKILL');resolve();return;}
      if(state==='cleaning')return;
      state='stopping';const c=child;signal(c,'SIGTERM');
      if(child===c){cancel('kill');killTimer=setTimer(()=>{
        signal(c,'SIGKILL');
        // A missing exit event must never permit a replacement worker.
        killTimer=setTimer(()=>{state='cleanup_blocked';resolve();},cleanupMs);
      },graceMs);}
    });
    return stopPromise;
  }
  function status(){return {enabled,state,running:!!child&&state==='running',lastStart,lastExit,
    restartCount:restarts,restartDelayMs:timer!==null?delay:null};}
  return {start,stop,status};
}
