import { spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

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
 const total=integer(env,'ORIGIN_DAILY_MAX_REQUESTS',5000);
 const staticMax=integer(env,'ORIGIN_STATIC_DAILY_MAX_REQUESTS',Math.min(3000,Math.floor(total*0.6)));
 const realtime=integer(env,'ORIGIN_REALTIME_DAILY_MAX_REQUESTS',Math.min(2000,total-Math.floor(total*0.6)));
 const auxiliary=integer(env,'ORIGIN_AUXILIARY_DAILY_MAX_REQUESTS',0);
 const interval=integer(env,'ORIGIN_MIN_INTERVAL_MS',1000);
 const concurrency=integer(env,'ORIGIN_MAX_CONCURRENT',1);
 const failures=integer(env,'ORIGIN_FAILURE_THRESHOLD',3);
 const backoff=integer(env,'ORIGIN_FAILURE_BACKOFF_MS',30000);
 if(auxiliary<0 || auxiliary>50 || concurrency<1 || concurrency>16 || failures<1 || backoff<1000 ||
    (total!==null && realtime!==null && realtime>total)) throw Error('Invalid origin budget configuration');
 return {total, staticMax, realtime, auxiliary, interval, concurrency, failures, backoff,
  configured:[total,staticMax,realtime,interval].every(v=>v!==null)};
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
export function createOriginBudget({env=process.env, directory=env.LINE_DATA_DIR || './data/lines',
 now=Date.now, sleep=ms=>new Promise(r=>setTimeout(r,ms))}={}) {
 const cfg=config(env), file=path.resolve(directory,'.origin-ledger.json');
 let lock=null, opening=null, ledger=null, closed=false, lost=false, tail=Promise.resolve();
 let active=0, waiting=[], nextStart=0;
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
    if(ledger.version!==1 || !/^\d{4}-\d{2}-\d{2}$/.test(ledger.day) ||
       !['static','realtime','total'].every(k=>Number.isSafeInteger(ledger.counts?.[k]) && ledger.counts[k]>=0) ||
       ledger.counts.total!==ledger.counts.static+ledger.counts.realtime ||
       (ledger.auxiliary!==undefined&&(!/^\d{4}-\d{2}-\d{2}$/.test(ledger.auxiliary?.day||'')||ledger.auxiliary.day>ledger.day||!Number.isSafeInteger(ledger.auxiliary.count)||ledger.auxiliary.count<0||ledger.auxiliary.count>50||ledger.auxiliary.day===ledger.day&&ledger.auxiliary.count>ledger.counts.realtime)) ||
       !Number.isFinite(ledger.cooldownUntil) || !Number.isFinite(ledger.lastStart) ||
       !Number.isSafeInteger(ledger.failures) || ledger.failures<0 || typeof ledger.blocked!=='boolean' ||
       ![null,'rate_limit','transport'].includes(ledger.cooldownReason))
     throw Error('invalid');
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
 async function slot() {
  if(active<cfg.concurrency){active++;return;}
  if(waiting.length>=128) throw fault('origin_queue_full');
  await new Promise(resolve=>waiting.push(resolve));
 }
 function release(){if(waiting.length)waiting.shift()();else active--;}
 async function fetchOrigin(url, options, fetchFn, admissionClass) {
  const kind=classify(url);
  const aux=admissionClass==='auxiliary';
  if(admissionClass!==undefined&&(!aux||kind!=='realtime'||!new URL(url).pathname.endsWith('/estimations')))throw fault('origin_admission_class_invalid');
  await open();
  await slot();
  try {
   // Serialize the interval, ledger reservation and invocation. The transport
   // promise is deliberately not awaited under the reservation mutex.
   let started;
   while(!started || started.wait) {
    if(started?.wait) await sleep(started.wait);
    started=await serial(async()=>{
    if(closed || lost) throw fault('origin_authority_unavailable');
    const t=now();
    if(t<ledger.lastStart) throw fault('origin_clock_reversed');
    if(options?.signal?.aborted) throw fault('origin_request_expired');
    rollover(t);
    if(ledger.blocked) throw fault('origin_access_blocked');
    if(t<ledger.cooldownUntil) throw fault(ledger.cooldownReason==='rate_limit'?'origin_cooldown':'origin_circuit_open',{
     status:ledger.cooldownReason==='rate_limit'?429:503,
     resetAt:new Date(ledger.cooldownUntil).toISOString(),
     retryAfter:String(Math.ceil((ledger.cooldownUntil-t)/1000))});
    const c=ledger.counts;
    const auxCount=ledger.auxiliary?.day===ledger.day?ledger.auxiliary.count:0;
    if(aux&&auxCount>=cfg.auxiliary)throw fault('origin_auxiliary_budget_exhausted',{resetAt:resetAt(t)});
    const reserve=kind==='static' ? Math.max(0,cfg.realtime-c.realtime) : 0;
    if(c.total>=cfg.total || c[kind]>=(kind==='static'?cfg.staticMax:cfg.realtime) ||
       c.total>=cfg.total-reserve) throw fault('origin_budget_exhausted',{resetAt:resetAt(t)});
    if(t<nextStart) return {wait:nextStart-t};
    c.total++;c[kind]++;if(aux)ledger.auxiliary={day:ledger.day,count:auxCount+1};ledger.lastStart=t;nextStart=t+cfg.interval;
    save(); // A crash after this point never refunds the attempt.
    nextStart=now()+cfg.interval;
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
    else {ledger.failures++;if(ledger.failures>=cfg.failures)
     {cooldown('transport',now()+cfg.backoff);}}
    save();
   });
   return response;
  } finally {release();}
 }
 function status() {
  const t=now(), day=dayKey(t);
  const counts=ledger?(ledger.day===day?{...ledger.counts}:{total:0,static:0,realtime:0}):null;
  const auxCount=ledger?(ledger.auxiliary?.day===day?ledger.auxiliary.count:0):null;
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
