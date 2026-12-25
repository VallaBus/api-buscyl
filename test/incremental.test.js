import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm, readFile, writeFile, readdir, readlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { createService } from '../fixtures/mock-service.mjs';
import { id, lines, routes, stops, operator, shape, trips, arrivals } from '../fixtures/synthetic.mjs';

const script = fileURLToPath(new URL('../feeds/generate-line.py', import.meta.url));
const scheduler = fileURLToPath(new URL('../feeds/line-scheduler.py', import.meta.url));
const day = n => new Date(Date.UTC(2030, 0, 1 + n)).toISOString().slice(0, 10);
function run(file, args, env) {
  return new Promise((resolve, reject) => {
    const child = spawn('python3', [file, ...args], {env});
    let stderr = '';
    child.stdout.resume();
    child.stderr.on('data', chunk => stderr += chunk);
    child.on('error', reject);
    child.on('close', code => resolve({code, stderr}));
  });
}

test('rolling 31-day horizon, source changes, retention and access denial', async () => {
  const directory = await mkdtemp(path.join(tmpdir(), 'rolling-gtfs-'));
  let calls = [], revision = 0, scheduleChanged = false, denied = false, stopRevision = 0, usedStopRevision = 0;
  const fetchFn = async url => {
    const u = new URL(url), name = u.pathname.split('/api/').at(-1);
    calls.push({name, date: u.searchParams.get('date')});
    const reply = (data, status=200) => ({ok:status===200, status, headers:new Headers(), json:async()=>data});
    if (denied) return reply({}, 403);
    if (name==='topology/lines') return reply(lines);
    if (name==='topology/routes') return reply(routes);
    if (name==='topology/stops') return reply([...stops.map((s,i)=>i===0?{...s,sDenominacion:s.sDenominacion+' '+usedStopRevision}:s),{...stops[0],iIdParada:id(300),sDenominacion:'Unrelated '+stopRevision}]);
    if (name==='cartography/operators') return reply([operator]);
    if (name==='cartography/routeCoordinates') return reply(shape.map(p=>({...p,dLat:p.dLat+revision/1000})));
    if (name==='timetable/trips') {
      const date=u.searchParams.get('date');
      const result=trips(u.searchParams.get('routeAppId'), date);
      if (scheduleChanged && (date===day(1) || date===day(3) || date===day(8))) result[0].iIdExpedicion=id(99);
      if (scheduleChanged && date===day(4)) result[0].iIdPlantilla=id(77);
      return reply(result);
    }
    if (name==='timetable/theoreticalarrivaltimes') {
      const date=u.searchParams.get('date'); const result=arrivals(date);
      if (scheduleChanged && date===day(15)) result[1].iOrden=2;
      return reply(result);
    }
    throw Error(name);
  };
  const app=createService({fetchFn,ttl:{static:0,schedule:0,realtime:0}});
  await new Promise((resolve,reject)=>{app.once('error',reject);app.listen(0,'127.0.0.1',resolve);});
  const env={PATH:process.env.PATH,HOME:process.env.HOME,LINE_DATA_DIR:directory,
    LINE_SOURCE_URL:'http://127.0.0.1:'+app.address().port,LINE_REQUEST_INTERVAL_MS:'0',
    LINE_REFRESH_INTERVAL_DAYS:'7',LINE_PRUNE_MIN_AGE_SECONDS:'0',LINE_TOPOLOGY_CACHE_SECONDS:'0',LINE_LIST_REFRESH_MODE:'all'};
  const root=path.join(directory,lines[0].iIdLinea);
  const generate = async n => {
    calls=[];
    const result=await run(script,['--line',lines[0].iIdLinea,'--operator','TEST','--start-date',day(n),'--days','31','--workers','2'],env);
    assert.equal(result.code,0,result.stderr);
    return {total:calls.length, trips:calls.filter(c=>c.name==='timetable/trips').length,
      arrivals:calls.filter(c=>c.name==='timetable/theoreticalarrivaltimes').length,
      dates:calls.filter(c=>c.name==='timetable/trips').map(c=>c.date)};
  };
  try {
    const results=[];
    results.push(await generate(0));
    // Simulate legacy exact seeds without fingerprints or per-trip receipts.
    const manifestFile=path.join(root,'current','manifest.json');
    const legacy=JSON.parse(await readFile(manifestFile,'utf8'));
    const validOldAt=legacy.fetchedAt[day(5)];
    delete legacy.sourceFingerprint; delete legacy.arrivalFetchedAt;
    delete legacy.fetchedAt[day(6)];
    legacy.fetchedAt[day(7)]=Date.now()/1000-8*86400;
    await writeFile(manifestFile,JSON.stringify(legacy));
    // Detect changed future trips even on days not in the rotating exact audit.
    scheduleChanged=true; stopRevision=1;
    for(let n=1;n<=7;n++) {
      results.push(await generate(n));
      if(n===1) {
        const snapshot=JSON.parse(await readFile(path.join(root,'current',day(8)+'.json'),'utf8'));
        assert.equal(snapshot.trips[0].trip.iIdExpedicion,id(99));
        const future=JSON.parse(await readFile(path.join(root,'current',day(3)+'.json'),'utf8'));
        assert.equal(future.trips[0].trip.iIdExpedicion,id(99));
        const changedTemplate=JSON.parse(await readFile(path.join(root,'current',day(4)+'.json'),'utf8'));
        assert.equal(changedTemplate.trips[0].trip.iIdPlantilla,id(77));
        const updated=JSON.parse(await readFile(manifestFile,'utf8'));
        assert.equal(updated.arrivalFetchedAt[day(5)][id(31)],validOldAt,'legacy evidence is retained, not renewed');
        assert.ok(updated.arrivalFetchedAt[day(6)][id(31)],'missing legacy receipt was refreshed');
        assert.ok(updated.arrivalFetchedAt[day(7)][id(31)] > legacy.fetchedAt[day(7)],'expired exact receipt was refreshed');
        const audited=JSON.parse(await readFile(path.join(root,'current',day(15)+'.json'),'utf8'));
        assert.equal(audited.trips[0].arrivals[1].iOrden,2,'rotating audit catches internal changes without changed trip identity');
        assert.ok(updated.incrementalMetrics.legacyArrivalsReused>0);
        const today=JSON.parse(await readFile(path.join(root,'current',day(1)+'.json'),'utf8'));
        assert.equal(today.trips[0].trip.iIdExpedicion,id(99));
      }
    }
    assert.equal(results[0].trips,31);
    assert.equal(results[1].trips,31);assert.equal(results[7].trips,31);
    assert.ok(results[1].arrivals<12 && results[7].arrivals<10);
    assert.ok(results[1].dates.includes(day(1)) && results[1].dates.includes(day(31)) && results[1].dates.includes(day(8)));
    const generations=await readdir(path.join(root,'generations'));
    assert.equal(generations.length,2);
    console.log('Synthetic requests',JSON.stringify({initial:results[0],nextDay:results[1],week:results[7]},(k,v)=>k==='dates'?undefined:v));
    usedStopRevision=1;
    const changedStop=await generate(8);
    assert.equal(changedStop.arrivals,31,'a used stop metadata change triggers exact reread');
    revision=1;
    const changed=await generate(9);
    assert.equal(changed.trips,31);assert.equal(changed.arrivals,31);
    const current=await readlink(path.join(root,'current'));
    denied=true;
    const blocked=await run(scheduler,['--once','--force'],{...env,LINE_UPDATE_DAYS:'1',
      LINE_LIST_JSON:JSON.stringify([{lineId:lines[0].iIdLinea,operatorId:'TEST'}])});
    assert.notEqual(blocked.code,0);
    assert.equal(await readlink(path.join(root,'current')),current);
    assert.equal(JSON.parse(await readFile(path.join(directory,'.origin-blocked.json'))).reason,'origin_access_rejected');
    calls=[];
    await run(scheduler,['--once','--force'],{...env,LINE_LIST_JSON:JSON.stringify([{lineId:lines[0].iIdLinea}])});
    assert.equal(calls.length,0);
  } finally {
    app.closeAllConnections();await new Promise(r=>app.close(r));
    await rm(directory,{recursive:true,force:true});
  }
});


test('rolling list audits preserve exact evidence, prioritize changed routes and keep other routes bounded',async()=>{
  const directory=await mkdtemp(path.join(tmpdir(),'rolling-list-'));
  const variantRoutes=routes.map(r=>({...r,iIdLinea:id(1)}));
  let calls=[],changed=false,denied=false;
  const fetchFn=async url=>{
    const u=new URL(url),name=u.pathname.split('/api/').at(-1),date=u.searchParams.get('date'),route=u.searchParams.get('routeAppId');
    const reply=(data,status=200)=>({ok:status===200,status,headers:new Headers(),json:async()=>data});
    if(name==='topology/lines')return reply([lines[0]]);
    if(name==='topology/routes')return reply(variantRoutes);
    if(name==='topology/stops')return reply(stops);
    if(name==='cartography/operators')return reply([operator]);
    if(name==='cartography/routeCoordinates')return reply(shape);
    if(name==='timetable/trips'){
      calls.push({route,date}); if(denied)return reply({},403);
      const scheduled=trips(route,date);
      if(changed&&route===id(11)&&[day(2),day(5),day(9),day(32)].includes(date))scheduled[0].iIdExpedicion=id(99);
      return reply(scheduled);
    }
    if(name==='timetable/theoreticalarrivaltimes')return reply(arrivals(date));
    throw Error(name);
  };
  const app=createService({fetchFn,ttl:{static:0,schedule:0,realtime:0}});
  await new Promise((r,j)=>{app.once('error',j);app.listen(0,'127.0.0.1',r);});
  const env={PATH:process.env.PATH,HOME:process.env.HOME,LINE_DATA_DIR:directory,
    LINE_SOURCE_URL:'http://127.0.0.1:'+app.address().port,LINE_REQUEST_INTERVAL_MS:'0',LINE_LIST_REFRESH_MODE:'rolling'};
  const root=path.join(directory,id(1)),manifestFile=path.join(root,'current','manifest.json');
  const generate=async(n,extra={})=>{
    calls=[];return run(script,['--line',id(1),'--operator','TEST','--start-date',day(n),'--days','31','--workers','2'],{...env,...extra});
  };
  try{
    let runResult=await generate(0);assert.equal(runResult.code,0,runResult.stderr);assert.equal(calls.length,62);
    const legacy=JSON.parse(await readFile(manifestFile,'utf8'));
    delete legacy.listFetchedAt;delete legacy.arrivalFetchedAt;delete legacy.sourceFingerprint;
    const oldReceipt=legacy.fetchedAt[day(4)];delete legacy.fetchedAt[day(6)];
    await writeFile(manifestFile,JSON.stringify(legacy));
    runResult=await generate(1);assert.equal(runResult.code,0,runResult.stderr);
    assert.equal(calls.filter(c=>c.route===id(11)).length,9);assert.equal(calls.filter(c=>c.route===id(12)).length,9);
    const inherited=JSON.parse(await readFile(manifestFile,'utf8'));
    assert.equal(inherited.listFetchedAt[day(4)][id(11)],oldReceipt,'legacy timestamp is preserved');
    assert.ok(calls.some(c=>c.date===day(6)),'no receipt requires live verification');
    changed=true;
    runResult=await generate(2);assert.equal(runResult.code,0,runResult.stderr);
    assert.equal(calls.filter(c=>c.route===id(12)).length,8,'unaffected variant remains bounded');
    assert.equal(calls.filter(c=>c.route===id(11)).length,11,'three extra list checks for affected variant');
    const updated=JSON.parse(await readFile(manifestFile,'utf8'));
    assert.equal(updated.incrementalMetrics.priorityListRequests,3);
    assert.equal(updated.incrementalMetrics.changedRouteLists,3,'near, promoted and audit changes observed; new date has no comparison');
    for(const n of [2,5,9,32]){
      const snapshot=JSON.parse(await readFile(path.join(root,'current',day(n)+'.json'),'utf8'));
      assert.equal(snapshot.trips.find(t=>t.trip.iIdLineaTrayecto===id(11)).trip.iIdExpedicion,id(99));
    }
    const pointer=await readlink(path.join(root,'current'));denied=true;
    runResult=await generate(3);assert.notEqual(runResult.code,0);assert.equal(await readlink(path.join(root,'current')),pointer);
    denied=false;runResult=await generate(3,{LINE_STATIC_MODE:'exact'});assert.equal(runResult.code,0,runResult.stderr);assert.equal(calls.length,62);
    console.log('Rolling list requests per variant: 31 initial, 8 stable, 11 affected (3 prioritized)');
  }finally{app.closeAllConnections();await new Promise(r=>app.close(r));await rm(directory,{recursive:true,force:true});}
});
