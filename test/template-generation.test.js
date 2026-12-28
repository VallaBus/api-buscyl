import {createHash} from 'node:crypto';import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp, rm, readFile, readdir, writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {spawn} from 'node:child_process';
import {createService} from '../fixtures/mock-service.mjs';
import {id, lines, routes, stops, operator, shape} from '../fixtures/synthetic.mjs';

const python=(args,env)=>new Promise((resolve,reject)=>{
  const child=spawn('python3',args,{env}); let out='',err='';
  child.stdout.on('data',x=>out+=x);child.stderr.on('data',x=>err+=x);
  child.on('error',reject);child.on('close',code=>resolve({code,out,err}));
});
test('validated initial generation equals exact, and later contradiction repairs earlier dates',async()=>{
  const root=await mkdtemp(path.join(tmpdir(),'pattern-generation-'));
  let changed=false, arrivalsCount=0, onContradiction=null;
  const day=n=>new Date(Date.UTC(2030,0,1+n)).toISOString().slice(0,10);
  const schedule=date=>Array.from({length:5},(_,i)=>{
    const start=Date.parse(date+'T09:00:00Z')+i*1200000;
    return {iIdExpedicion:id(100+i),iIdLineaTrayecto:id(11),iIdPlantilla:id(200),
      dtHora:new Date(start).toISOString(),dtHoraLlegada:new Date(start+600000).toISOString()};
  });
  const reply=data=>({ok:true,status:200,headers:new Headers(),json:async()=>data});
  const fetchFn=async url=>{
    const u=new URL(url), resource=u.pathname.split('/api/').at(-1), date=u.searchParams.get('date');
    if(resource==='topology/lines')return reply([lines[0]]);
    if(resource==='topology/routes')return reply([routes[0]]);
    if(resource==='topology/stops')return reply(stops);
    if(resource==='cartography/operators')return reply([operator]);
    if(resource==='cartography/routeCoordinates')return reply(shape);
    if(resource==='timetable/trips')return reply(schedule(date));
    if(resource==='timetable/theoreticalarrivaltimes'){
      arrivalsCount++;
      if(date===day(2)&&onContradiction){const run=onContradiction;onContradiction=null;await run();}
      const trip=schedule(date).find(t=>t.iIdExpedicion===u.searchParams.get('serviceJourneyAppId'));
      return reply([{iIdParada:stops[0].iIdParada,iOrden:0,dtHora:trip.dtHora},
        {iIdParada:stops[1].iIdParada,iOrden:changed&&date===day(2)?2:1,dtHora:trip.dtHoraLlegada}]);
    }
    throw Error(resource);
  };
  const app=createService({fetchFn,ttl:{static:0,schedule:0,realtime:0}});
  await new Promise((r,j)=>{app.once('error',j);app.listen(0,'127.0.0.1',r);});
  const env={PATH:process.env.PATH,HOME:process.env.HOME,LINE_REQUEST_INTERVAL_MS:'0',
    LINE_SOURCE_URL:'http://127.0.0.1:'+app.address().port};
  const generate=async (name,extra={})=>{
    const result=await python(['feeds/generate-line.py','--line',id(1),'--operator','TEST',
      '--start-date',day(0),'--days','3','--output',path.join(root,name)],{...env,...extra});
    assert.equal(result.code,0,result.err);
    return path.join(root,name,id(1),'current');
  };
  try {
    await generate('training');
    const model=path.join(root,'model.json');
    const trained=await python(['feeds/template_patterns.py',path.join(root,'training'),
      '--train-until',day(2),'--model-out',model],env);
    assert.equal(trained.code,0,trained.err);
    const opt={LINE_STATIC_MODE:'template',LINE_TEMPLATE_MODEL:model};
    arrivalsCount=0;
    await generate('optimized',opt);
    assert.equal(arrivalsCount,6);
    arrivalsCount=0;
    await generate('optimized',opt);
    assert.equal(arrivalsCount,6);
    await generate('exact',{LINE_STATIC_MODE:'exact'});
    arrivalsCount=0;
    await generate('exact',{LINE_STATIC_MODE:'exact'});
    assert.equal(arrivalsCount,15);
    const compare=async (a,b)=>{
      const result=await python(['-c',"import sys,zipfile; a,b=map(zipfile.ZipFile,sys.argv[1:]); assert set(a.namelist())==set(b.namelist()); assert all(a.read(n)==b.read(n) for n in a.namelist())",
        path.join(root,a,id(1),'current','gtfs-static.zip'),path.join(root,b,id(1),'current','gtfs-static.zip')],env);
      assert.equal(result.code,0,result.err);
    };
    await compare('optimized','exact');
    changed=true;
    arrivalsCount=0;
    const repaired=await generate('repaired',opt);
    const manifest=JSON.parse(await readFile(path.join(repaired,'manifest.json'),'utf8'));
    assert.equal(arrivalsCount,15);
    assert.equal(manifest.templateQuarantine.length,1);
    assert.equal(manifest.zipSha256,createHash('sha256').update(await readFile(path.join(repaired,'gtfs-static.zip'))).digest('hex'));
    assert.equal(manifest.templateMetrics.repairRequests,6);
    await generate('changed-exact');
    await compare('repaired','changed-exact');

    // A stored trip without its route stops the repair before any request for it.
    const generations=path.join(root,'damaged',id(1),'generations');
    onContradiction=async()=>{
      const stage=(await readdir(generations)).find(name=>name.startsWith('.')),file=path.join(generations,stage,day(0)+'.json');
      const snapshot=JSON.parse(await readFile(file,'utf8'));
      for(const entry of snapshot.trips)delete entry.trip.iIdLineaTrayecto;
      await writeFile(file,JSON.stringify(snapshot));
    };
    arrivalsCount=0;
    const damaged=await python(['feeds/generate-line.py','--line',id(1),'--operator','TEST','--start-date',day(0),'--days','3',
      '--output',path.join(root,'damaged')],{...env,...opt});
    assert.notEqual(damaged.code,0);assert.match(damaged.err,/Generation failed: 'iIdLineaTrayecto'/);
    assert.equal(arrivalsCount,15-6);
  } finally {app.closeAllConnections();await new Promise(r=>app.close(r));await rm(root,{recursive:true,force:true});}
});
