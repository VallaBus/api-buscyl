import { spawn } from 'node:child_process';
import fs from 'node:fs';
import {createHash} from 'node:crypto';
import path from 'node:path';
import {validRateProfile,validRateState,initializeRate,projectRate,rateDecision,reserveRate,rateView} from './rate-buckets.mjs';

const staticPaths = new Set(['topology/lines','topology/routes','topology/stops','topology/routestops',
 'topology/version','cartography/operators','cartography/provinces','cartography/municipalities',
 'cartography/routeCoordinates','cartography/coordinates','timetable/trips',
 'timetable/theoreticalarrivaltimes','timetable/routes','time/zeroTime']);
const realtimePaths = new Set(['estimations','vehiclestatus/vehiclepositions','incident']);
export function classify(url) {
 const pathname = new URL(url).pathname;
 const marker = '/mobileappgatewayserviceapi/api/';
 const name = pathname.includes(marker) ? pathname.split(marker).at(-1) : pathname.replace(/^\//,'');
 if (staticPaths.has(name)) return 'static';
 if (realtimePaths.has(name)) return 'realtime';
 throw fault('origin_endpoint_unclassified');
}
function fault(code, extra={}) { return Object.assign(Error(code), {status:503, code, ...extra}); }
export function madridDay(ms) {
 return new Intl.DateTimeFormat('en-CA',{timeZone:'Europe/Madrid',year:'numeric',month:'2-digit',day:'2-digit'})
  .formatToParts(new Date(ms)).reduce((a,p)=>{a[p.type]=p.value;return a;},{});
}
export function dayKey(ms) {const p=madridDay(ms);return p.year+'-'+p.month+'-'+p.day;}
export function resetAt(ms) {
 const day=dayKey(ms);
 // Locate the first millisecond of the next Madrid date, including DST days.
 let lo=ms, hi=ms+27*3600000;
 while(hi-lo>1){const mid=Math.floor((lo+hi)/2);if(dayKey(mid)===day)lo=mid;else hi=mid;}
 return new Date(hi).toISOString();
}
function integer(env, name, fallback) {
 if(env[name]===undefined || env[name]==='') return fallback;
 if(!/^\d+$/.test(env[name]) || !Number.isSafeInteger(Number(env[name]))) throw Error('Invalid '+name);
 return Number(env[name]);
}
function config(env) {
 const mode=env.ORIGIN_LIMIT_MODE||'daily';if(!['daily','rate'].includes(mode))throw Error('Invalid ORIGIN_LIMIT_MODE');
 const staticFlag=env.ORIGIN_STATIC_RATE_ENABLED||'false';if(!['true','false'].includes(staticFlag))throw Error('Invalid ORIGIN_STATIC_RATE_ENABLED');
 const staticRate=staticFlag==='true',staticStart=integer(env,'ORIGIN_STATIC_RATE_START_HOUR',0),staticEnd=integer(env,'ORIGIN_STATIC_RATE_END_HOUR',6);
 const adaptiveFlag=env.LINE_STATIC_EDF_ADAPTIVE_ENABLED||'false';if(!['true','false'].includes(adaptiveFlag))throw Error('Invalid LINE_STATIC_EDF_ADAPTIVE_ENABLED');
 const adaptive=adaptiveFlag==='true',adaptiveIdentity=env.LINE_STATIC_EDF_ADAPTIVE_POLICY_IDENTITY||'',notBefore=env.LINE_STATIC_EDF_ADAPTIVE_NOT_BEFORE||'',recovery=env.LINE_STATIC_EDF_RECOVERY_DATE||'';
 const validDate=d=>!d||/^\d{4}-\d{2}-\d{2}$/.test(d)&&Number.isFinite(Date.parse(d+'T00:00:00Z'))&&new Date(d+'T00:00:00Z').toISOString().slice(0,10)===d;
 if(adaptive&&(!staticRate||mode!=='rate'||staticStart!==0||staticEnd!==10||!/^[a-f0-9]{64}$/.test(adaptiveIdentity)||!validDate(notBefore)||!validDate(recovery)))throw Error('Invalid explicit adaptive static policy');
 if(staticStart<0||staticStart>=staticEnd||staticEnd>24||staticRate&&mode!=='rate')throw Error('Invalid static rate window');
 const total=integer(env,'ORIGIN_DAILY_MAX_REQUESTS',5000);
 const staticMax=integer(env,'ORIGIN_STATIC_DAILY_MAX_REQUESTS',Math.min(3000,Math.floor(total*0.6)));
 const realtime=integer(env,'ORIGIN_REALTIME_DAILY_MAX_REQUESTS',Math.min(2000,total-Math.floor(total*0.6)));
 const auxiliary=integer(env,'ORIGIN_AUXILIARY_DAILY_MAX_REQUESTS',0);
 const interval=integer(env,'ORIGIN_MIN_INTERVAL_MS',1000);
 const concurrency=integer(env,'ORIGIN_MAX_CONCURRENT',1);
 const failures=integer(env,'ORIGIN_FAILURE_THRESHOLD',3);
 const backoff=integer(env,'ORIGIN_FAILURE_BACKOFF_MS',30000);
 const profile=mode==='rate'?{minuteRate:integer(env,'ORIGIN_RT_REFILL_PER_MIN',null),minuteBurst:integer(env,'ORIGIN_RT_BURST',null),
  hourRate:integer(env,'ORIGIN_RT_REFILL_PER_HOUR',null),hourBurst:integer(env,'ORIGIN_RT_HOUR_BURST',null),
  auxRate:integer(env,'ORIGIN_AUX_REFILL_PER_MIN',0),auxBurst:integer(env,'ORIGIN_AUX_BURST',0)}:null;
 if(profile&&!validRateProfile(profile))throw Error('Invalid or missing origin rate configuration');
 if(staticRate&&concurrency!==1)throw Error('Static rate requires single physical transport');
 if(auxiliary<0 || auxiliary>50 || concurrency<1 || concurrency>16 || failures<1 || backoff<1000 ||
    (total!==null && realtime!==null && realtime>total)) throw Error('Invalid origin budget configuration');
 return {mode,profile,total, staticMax, realtime, auxiliary, interval, concurrency, failures, backoff,staticRate,staticStart,staticEnd,
  adaptive,adaptiveIdentity,notBefore,recovery,configured:[total,staticMax,realtime,interval].every(v=>v!==null)};
}
function atomic(file, data) {
 const tmp=file+'.tmp-'+process.pid;
 const fd=fs.openSync(tmp,'w',0o600);
 try {fs.writeFileSync(fd,JSON.stringify(data));fs.fsyncSync(fd);} finally {fs.closeSync(fd);}
 fs.renameSync(tmp,file);
 const dir=fs.openSync(path.dirname(file),'r');try{fs.fsyncSync(dir);}finally{fs.closeSync(dir);}
}
// A child holds a kernel flock for the entire authority lifetime. EOF releases it
// after a crash. A second authority fails closed, including across containers
// sharing the same POSIX volume.
const lockProgram = "import fcntl,sys\nf=open(sys.argv[1],'a')\ntry: fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)\nexcept OSError: sys.exit(2)\nprint('READY',flush=True)\nsys.stdin.read()";
function acquire(file) {
 return new Promise((resolve,reject)=>{
  const child=spawn('python3',['-u','-c',lockProgram,file],{stdio:['pipe','pipe','ignore']});
  let ready=false;
  child.stdin.on('error',()=>{});
  child.stdout.on('data',chunk=>{
   if(!ready && chunk.toString().includes('READY')) {ready=true;resolve(child);}
  });
  child.on('error',()=>reject(fault('origin_authority_unavailable')));
  child.on('exit',()=>{if(!ready)reject(fault('origin_authority_locked'));});
 });
}
function retryDelay(value, now) {
 if(/^\d+$/.test(value || '') && Number(value)*1000+now<8640000000000000) return Math.max(1000,Number(value)*1000);
 const date=Date.parse(value || '');
 return Number.isFinite(date) && date>now ? date-now : 1800000;
}
const dayPattern=/^\d{4}-\d{2}-\d{2}$/;
const count=n=>Number.isSafeInteger(n)&&n>=0;
function validLedger(l,withRate) {
 if(!l || l.version!==1 || !dayPattern.test(l.day) || !['static','realtime','total'].every(k=>count(l.counts?.[k])) ||
    l.counts.total!==l.counts.static+l.counts.realtime) return false;
 const aux=l.auxiliary;
 if(aux!==undefined && (!dayPattern.test(aux?.day||'') || aux.day>l.day || !count(aux.count) || aux.count>50 ||
    aux.day===l.day&&aux.count>l.counts.realtime)) return false;
 if(withRate && (!count(l.lastStart) || l.rate!==undefined&&!validRateState(l.rate,l))) return false;
 return Number.isFinite(l.cooldownUntil) && Number.isFinite(l.lastStart) && count(l.failures) &&
  typeof l.blocked==='boolean' && [null,'rate_limit','transport'].includes(l.cooldownReason);
}
// Operator action after reviewing a 401/403. Requires the stopped service's lock,
// refuses a state it cannot validate and changes nothing but the block.
export async function unblockOrigin(directory) {
 const file=path.resolve(directory,'.origin-ledger.json');
 if(!fs.existsSync(file)) throw fault('origin_ledger_missing');
 const lock=await acquire(file+'.lock');
 try {
  let ledger;try{ledger=JSON.parse(fs.readFileSync(file,'utf8'));}catch{}
  if(!validLedger(ledger,ledger?.rate!==undefined)) throw fault('origin_ledger_invalid');
  const marker=path.resolve(directory,'.origin-blocked.json'), changed=ledger.blocked||fs.existsSync(marker);
  if(ledger.blocked) atomic(file,{...ledger,blocked:false});
  fs.rmSync(marker,{force:true}); // The scheduler's own pause for the same rejection.
  return changed;
 } finally {
  // The lock is free only when its holder has ended.
  const released=new Promise(resolve=>lock.exitCode!==null||lock.signalCode!==null?resolve():lock.once('exit',resolve));
  lock.stdin.end();await released;
 }
}
export function createOriginBudget({env=process.env, directory=env.LINE_DATA_DIR || './data/lines',
 now=Date.now, sleep=ms=>new Promise(r=>setTimeout(r,ms))}={}) {
 const cfg=config(env), file=path.resolve(directory,'.origin-ledger.json');
 const permitFile=path.resolve(directory,'.static-adaptive-permit.json'),policyFile=path.resolve(directory,'.static-adaptive-state.json'),initFile=path.resolve(directory,'.static-adaptive-initialized.json');
 let lock=null, opening=null, ledger=null, closed=false, lost=false, tail=Promise.resolve();
 let active=0, activeNormal=0, waiting=[], nextStart=0;
 function serial(fn) {
  const result=tail.then(fn);
  tail=result.catch(()=>{});
  return result;
 }
 async function open() {
  if(closed || lost) throw fault('origin_authority_unavailable');
  if(!cfg.configured) throw fault('origin_budget_unconfigured');
  if(!opening) opening=(async()=>{
   fs.mkdirSync(path.dirname(file),{recursive:true});
   lock=await acquire(file+'.lock');
   if(closed){lock.stdin.end();throw fault('origin_authority_unavailable');}
   lock.on('exit',()=>{lost=true;});
   try {
    ledger=JSON.parse(fs.readFileSync(file,'utf8'));
    if(!validLedger(ledger,cfg.mode==='rate')) throw Error('invalid');
   } catch(e) {
    if(e.code!=='ENOENT' || fs.existsSync(file+'.initialized')) throw fault('origin_ledger_invalid');
    // Mark initialization before creating the ledger. An interrupted bootstrap
    // fails closed and requires operator recovery.
    atomic(file+'.initialized',{version:1});
    ledger={version:1,day:dayKey(now()),counts:{static:0,realtime:0,total:0},
     cooldownUntil:0,cooldownReason:null,lastStart:0,failures:0,blocked:false};
    atomic(file,ledger);
   }
   if(!fs.existsSync(file+'.initialized')) atomic(file+'.initialized',{version:1});
   if(cfg.mode==='rate'){
    let state;try{state=initializeRate(ledger.rate,cfg.profile,now(),ledger,ledger.day);}catch{throw fault('origin_clock_reversed');}
    if(state!==ledger.rate){ledger.rate=state;save();}
   }
   nextStart=Math.max(ledger.lastStart,now())+cfg.interval;
  })();
  await opening;
  if(closed || lost || !lock || lock.exitCode!==null) throw fault('origin_authority_unavailable');
 }
 function save() {try {atomic(file,ledger);} catch {lost=true;throw fault('origin_ledger_unavailable');}}
 function cooldown(reason, until) {
  if(until>=ledger.cooldownUntil){ledger.cooldownUntil=until;ledger.cooldownReason=reason;}
 }
 function rollover(t) {
  const day=dayKey(t);
  if(day<ledger.day) throw fault('origin_clock_reversed');
  if(day!==ledger.day){ledger.day=day;ledger.counts={static:0,realtime:0,total:0};if(ledger.auxiliary)ledger.auxiliary={day,count:0};save();}
 }
 const normalBusy=()=>activeNormal>0||waiting.some(x=>!x.aux);
 const localHour=t=>Number(new Intl.DateTimeFormat('en-GB',{timeZone:'Europe/Madrid',hour:'2-digit',hourCycle:'h23'}).format(new Date(t)));
 const configuredStaticOpen=t=>cfg.staticRate&&localHour(t)>=cfg.staticStart&&localHour(t)<cfg.staticEnd&&(!cfg.adaptive||!cfg.notBefore||dayKey(t)>=cfg.notBefore);
 const canonical=x=>Array.isArray(x)?x.map(canonical):x&&typeof x==='object'?Object.fromEntries(Object.keys(x).sort().map(k=>[k,canonical(x[k])])):x;
 function adaptiveFile(file){const st=fs.lstatSync(file);if(!st.isFile()||st.isSymbolicLink()||st.size>4096)throw Error('invalid adaptive file');const fd=fs.openSync(file,fs.constants.O_RDONLY|fs.constants.O_NOFOLLOW);let raw;try{const opened=fs.fstatSync(fd);if(!opened.isFile()||opened.size>4096)throw Error('invalid adaptive file');raw=fs.readFileSync(fd,'utf8');}finally{fs.closeSync(fd);}const e=JSON.parse(raw);if(e?.version!==1||!e.payload||e.sha256!==createHash('sha256').update(JSON.stringify(canonical(e.payload))).digest('hex'))throw Error('invalid adaptive envelope');return e.payload;}
 function adaptivePermit(t){
  if(!cfg.adaptive||!configuredStaticOpen(t))return null;
  try{const p=adaptiveFile(permitFile),s=adaptiveFile(policyFile),init=adaptiveFile(initFile),day=dayKey(t),h=localHour(t),ends={bootstrap:10,normal:6,extension:8,recovery:10};
   if(init.identity!==cfg.adaptiveIdentity||!Number.isSafeInteger(init.initializedAt)||init.initializedAt<0||init.initializedAt>t||s.identity!==cfg.adaptiveIdentity||typeof s.completed!=='boolean'||s.completed&&(!Number.isSafeInteger(s.completedAt)||s.completedAt<init.initializedAt||s.completedAt>t||!/^[a-f0-9]{20}$/.test(s.witness?.generationId||'')||!/^[a-f0-9]{64}$/.test(s.witness?.sha256||'')||!/^\d{4}-\d{2}-\d{2}$/.test(s.witness?.dateFrom||'')||!/^\d{4}-\d{2}-\d{2}$/.test(s.witness?.dateTo||'')||Date.parse(s.witness.dateTo+'T00:00Z')-Date.parse(s.witness.dateFrom+'T00:00Z')!==30*86400000))return null;
   if(Object.keys(p).sort().join(',')!=='day,endHour,expiresAt,identity,issuedAt,phase'||p.identity!==cfg.adaptiveIdentity||p.day!==day||!Object.hasOwn(ends,p.phase)||p.endHour!==ends[p.phase]||h>=p.endHour||!Number.isSafeInteger(p.issuedAt)||!Number.isSafeInteger(p.expiresAt)||p.issuedAt<init.initializedAt||s.completed&&p.issuedAt<s.completedAt||p.issuedAt>t||dayKey(p.issuedAt)!==day||p.expiresAt<=t||p.expiresAt<=p.issuedAt||p.expiresAt-p.issuedAt>90000)return null;
   if(p.phase==='bootstrap'?s.completed:!s.completed)return null;
   if(p.phase==='normal'&&h>=6||p.phase==='extension'&&(h<6||h>=8)||p.phase==='recovery'&&(h<8||cfg.recovery!==day))return null;
   return p;
  }catch{return null;}
 }
 const staticOpen=t=>configuredStaticOpen(t)&&(!cfg.adaptive||Boolean(adaptivePermit(t)));
 function staticFault(code,t,waitMs=1000){return fault(code,{status:429,retryAfter:String(Math.max(1,Math.ceil(waitMs/1000))),resetAt:new Date(t+waitMs).toISOString()});}
 function priorityFault(){return fault('origin_auxiliary_priority',{status:429,retryAfter:'1'});}
 async function slot(aux,staticLane=false) {
  if(staticLane&&(active>0||normalBusy()))throw staticFault('origin_static_priority',now());
  // Rate-mode auxiliaries never wait in the physical queue ahead of ordinary
  // work, and cannot reserve a slot while ordinary work is active or waiting.
  if(cfg.mode==='rate'&&aux&&(normalBusy()||active>=cfg.concurrency))throw priorityFault();
  if(active<cfg.concurrency){active++;if(!aux&&!staticLane)activeNormal++;return;}
  if(waiting.length>=128) throw fault('origin_queue_full');
  await new Promise(resolve=>waiting.push({resolve,aux}));
 }
 function release(aux,staticLane=false){
  if(!aux&&!staticLane)activeNormal--;
  if(waiting.length){const next=waiting.shift();if(!next.aux)activeNormal++;next.resolve();}else active--;
 }
 function rateFault(decision,aux,t){
  const wait=decision.waitMs===null?null:Math.max(1,decision.waitMs);
  return fault(aux?'origin_auxiliary_rate_limited':'origin_rate_limited',{status:429,
   ...(wait===null?{}:{resetAt:new Date(t+wait).toISOString(),retryAfter:String(Math.max(1,Math.ceil(wait/1000)))})});
 }
 async function fetchOrigin(url, options, fetchFn, admissionClass) {
  const kind=classify(url);
  const aux=admissionClass==='auxiliary';
  const staticLane=cfg.mode==='rate'&&cfg.staticRate&&kind==='static';
  if(admissionClass!==undefined&&(!aux||kind!=='realtime'||!new URL(url).pathname.endsWith('/estimations')))throw fault('origin_admission_class_invalid');
  await open();
  await slot(aux,staticLane);
  try {
   // Serialize the interval, ledger reservation and invocation. The transport
   // promise is deliberately not awaited under the reservation mutex.
   let started;
   while(!started || started.wait) {
    if(started?.wait) await sleep(started.wait);
    started=await serial(async()=>{
    if(closed || lost) throw fault('origin_authority_unavailable');
    const t=now();
    if(t<ledger.lastStart||cfg.mode==='rate'&&t<ledger.rate.at) throw fault('origin_clock_reversed');
    if(options?.signal?.aborted) throw fault('origin_request_expired');
    rollover(t);
    if(cfg.mode==='rate')ledger.rate=projectRate(ledger.rate,t);
    if(ledger.blocked){if(cfg.mode==='rate')save();throw fault('origin_access_blocked');}
    if(t<ledger.cooldownUntil){if(cfg.mode==='rate')save();throw fault(ledger.cooldownReason==='rate_limit'?'origin_cooldown':'origin_circuit_open',{
     status:ledger.cooldownReason==='rate_limit'?429:503,
     resetAt:new Date(ledger.cooldownUntil).toISOString(),
     retryAfter:String(Math.ceil((ledger.cooldownUntil-t)/1000))});}
    const c=ledger.counts;
    if(cfg.mode==='rate'){
     // Persist the actual elapsed refill point even on a denied admission.
     // Read-only status projections never advance the authoritative clock.
     if(kind==='static'&&!staticLane){save();throw fault('origin_static_disabled');}
     if(staticLane&&!staticOpen(t)){save();throw staticFault('origin_static_window_closed',t,60000);}
     if(staticLane&&normalBusy()){save();throw staticFault('origin_static_priority',t);}
     if(aux&&normalBusy()){save();throw priorityFault();}
     const decision=rateDecision(ledger.rate,aux,staticLane);
     if(!decision.allowed){save();if(staticLane)throw staticFault('origin_static_rate_limited',t,decision.waitMs===null?60000:Math.max(1,decision.waitMs));throw rateFault(decision,aux,t);}
     if(t<nextStart){save();if(staticLane)throw staticFault('origin_static_priority',t,nextStart-t);return {wait:nextStart-t};}
     ledger.rate=reserveRate(ledger.rate,aux,ledger.day,staticLane);
     c.total++;c[kind]++;
    }else{
     const auxCount=ledger.auxiliary?.day===ledger.day?ledger.auxiliary.count:0;
     if(aux&&auxCount>=cfg.auxiliary)throw fault('origin_auxiliary_budget_exhausted',{resetAt:resetAt(t)});
     const reserve=kind==='static' ? Math.max(0,cfg.realtime-c.realtime) : 0;
     if(c.total>=cfg.total || c[kind]>=(kind==='static'?cfg.staticMax:cfg.realtime) ||
        c.total>=cfg.total-reserve) throw fault('origin_budget_exhausted',{resetAt:resetAt(t)});
     if(t<nextStart) return {wait:nextStart-t};
     c.total++;c[kind]++;if(aux)ledger.auxiliary={day:ledger.day,count:auxCount+1};
    }
    ledger.lastStart=t;nextStart=t+cfg.interval;
    save(); // A crash after this point never refunds the attempt.
    nextStart=now()+cfg.interval;
    // Reservation is durable and never refunded; a lease expiring during fsync
    // must not dispatch after its approved cutoff.
    if(staticLane&&!staticOpen(now()))throw staticFault('origin_static_window_closed',now(),60000);
    let promise;
    try {promise=Promise.resolve(fetchFn(url,options));} catch(e){promise=Promise.reject(e);}
    // Install a rejection handler before leaving the mutex.
    promise.catch(()=>{});
    return {promise};
    });
   }
   let response;
   try {response=await started.promise;}
   catch(e) {
    await serial(()=>{ledger.failures++;if(ledger.failures>=cfg.failures)
     {cooldown('transport',now()+cfg.backoff);}save();});
    throw e;
   }
   await serial(()=>{
    if(response.status===401 || response.status===403) ledger.blocked=true;
    else if(response.status===429) {cooldown('rate_limit',now()+retryDelay(response.headers?.get?.('retry-after'),now()));}
    else if(response.ok) ledger.failures=0;
    else if(response.status>=400 && response.status<500 && response.status!==408) {
     // Other 4xx answers (except a timeout) describe one request; the origin is
     // reachable, so they neither open the shared circuit nor close it.
    }
    else {ledger.failures++;if(ledger.failures>=cfg.failures)
     {cooldown('transport',now()+cfg.backoff);}}
    save();
   });
   return response;
  } finally {release(aux,staticLane);}
 }
 function status() {
  const t=now(), day=dayKey(t);
  const counts=ledger?(ledger.day===day?{...ledger.counts}:{total:0,static:0,realtime:0}):null;
  const auxCount=ledger?(ledger.auxiliary?.day===day?ledger.auxiliary.count:0):null;
  if(cfg.mode==='rate'){
   let v=null;try{if(ledger?.rate)v=rateView(ledger.rate,t,day,normalBusy());}catch{}
   const available=!!ledger&&!lost&&!closed&&!!v&&t>=ledger.lastStart;
   if(v){const eligible=stamp=>stamp===null||ledger.blocked?null:new Date(Math.max(Date.parse(stamp),nextStart,ledger.cooldownUntil)).toISOString();
    v.rate.nextAvailableAt=eligible(v.rate.nextAvailableAt);v.rate.auxiliaryNextAvailableAt=eligible(v.rate.auxiliaryNextAvailableAt);}
   return {mode:'rate',configured:cfg.configured,available,day,ledgerDay:ledger?.day||null,resetAt:null,telemetryResetAt:resetAt(t),
    counts,limits:{total:null,static:cfg.staticRate?null:0,realtime:null},remaining:v?{total:v.remaining,static:available&&staticOpen(t)&&!ledger.blocked&&t>=ledger.cooldownUntil&&!normalBusy()&&active===0?Math.max(0,v.remaining-2):0,realtime:v.remaining}:null,
    ...(cfg.staticRate?{staticRate:{enabled:true,windowOpen:staticOpen(t),startHour:cfg.staticStart,endHour:cfg.staticEnd,reserve:2,...(cfg.adaptive?{adaptive:true,configuredWindowOpen:configuredStaticOpen(t),phase:adaptivePermit(t)?.phase||null,permitExpiresAt:adaptivePermit(t)?.expiresAt||null}:{})}}:{}),
    auxiliary:{limit:cfg.profile.auxRate&&cfg.profile.auxBurst?null:0,count:v?.auxCount??null,remaining:v?.auxRemaining??null},
    rate:v?.rate??null,cooldownUntil:ledger?.cooldownUntil||null,cooldownReason:ledger?.cooldownReason||null,blocked:ledger?.blocked||false};
  }
  return {configured:cfg.configured,available:!!ledger&&!lost&&!closed,
   day,ledgerDay:ledger?.day || null,resetAt:resetAt(t),
   counts,limits:{total:cfg.total,static:cfg.staticMax,realtime:cfg.realtime},
   auxiliary:{limit:cfg.auxiliary,count:auxCount,remaining:auxCount===null?null:Math.max(0,Math.min(cfg.auxiliary-auxCount,cfg.total-counts.total,cfg.realtime-counts.realtime))},
   remaining:counts?{total:Math.max(0,cfg.total-counts.total),
    static:Math.max(0,Math.min(cfg.staticMax-counts.static,cfg.total-counts.total-Math.max(0,cfg.realtime-counts.realtime))),
    realtime:Math.max(0,Math.min(cfg.realtime-counts.realtime,cfg.total-counts.total))}:null,
   cooldownUntil:ledger?.cooldownUntil || null,cooldownReason:ledger?.cooldownReason || null,blocked:ledger?.blocked || false};
 }
 function close(){closed=true;if(lock)lock.stdin.end();}
 return {fetch:fetchOrigin,status,close,start:open};
}
