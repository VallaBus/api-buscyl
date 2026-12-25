import {test} from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import {mkdtemp, rm, readFile, readlink} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {spawn} from 'node:child_process';
import {id, lines, routes, stops, operator, shape} from '../fixtures/synthetic.mjs';

const day=n=>new Date(Date.UTC(2030,0,1+n)).toISOString().slice(0,10);
function run(args,env) {
 return new Promise((resolve,reject)=>{
  const p=spawn('python3',['feeds/generate-line.py',...args],{env});
  let err='';p.stdout.resume();p.stderr.on('data',x=>err+=x);
  p.on('error',reject);p.on('close',code=>resolve({code,err}));
 });
}

test('new exact contradiction repairs earlier derived dates and persists quarantine on failed repair',async()=>{
 const root=await mkdtemp(path.join(tmpdir(),'cross-date-'));
 let failRepair=false, counts=[];
 const extra={iIdParada:id(23),sDenominacion:'Third',dLat:40.03,dLong:-3};
 const server=http.createServer((req,res)=>{
  const u=new URL(req.url,'http://localhost'), name=u.pathname.split('/').at(-1), date=u.searchParams.get('date');
  const trip={iIdExpedicion:id(100),iIdLineaTrayecto:id(11),iIdPlantilla:id(200),
   dtHora:date+'T10:00:00Z',dtHoraLlegada:date+'T10:10:00Z'};
  let data;
  if(name==='lines')data=[lines[0]];
  if(name==='routes')data=[routes[0]];
  if(name==='stops')data=[...stops,extra];
  if(name==='routeStops')data=[stops[0],extra,stops[1]].map((s,i)=>({iIdLinea: id(1),iIdTrayecto:id(11),iIdParada:s.iIdParada,iOrdenEnTrayecto:[0,1,3][i]}));
  if(name==='operators')data=[operator];
  if(name==='geometry')data=shape;
  if(name==='trips')data=[trip];
  if(name==='arrivals'){
   counts.push(date);
   if(failRepair&&date===day(2)){res.writeHead(503,{'X-Origin-Budget':'exhausted','X-Origin-Reset':'2030-01-02T00:00:00Z'});res.end('{}');return;}
   data=[{iIdParada:stops[0].iIdParada,iOrden:0,dtHora:trip.dtHora},
    {iIdParada:extra.iIdParada,iOrden:date===day(3)?2:1,dtHora:date+'T10:05:00Z'},
    {iIdParada:stops[1].iIdParada,iOrden:3,dtHora:trip.dtHoraLlegada}];
  }
  if(data===undefined){res.writeHead(404);res.end();return;}
  const old=name==='trips'&&date===day(3);
  res.setHeader('content-type','application/json');
  res.end(JSON.stringify({data,meta:{cache:old?'fresh':'refreshed',
   receivedAt:new Date(Date.now()-(old?600000:0)).toISOString()}}));
 });
 await new Promise(r=>server.listen(0,'127.0.0.1',r));
 const env={PATH:process.env.PATH,HOME:process.env.HOME,LINE_REQUEST_INTERVAL_MS:'0',
  LINE_STATIC_MODE:'incremental',LINE_CROSS_DATE_REUSE_ENABLED:'true',
  LINE_CROSS_DATE_MAX_AGE_SECONDS:'604800',LINE_CROSS_DATE_LIST_CACHE_MAX_AGE_SECONDS:'0',
  LINE_CROSS_DATE_MAX_LEAD_DAYS:'2',
  LINE_SOURCE_URL:'http://127.0.0.1:'+server.address().port};
 const generate=(folder,start,days)=>run(['--line',id(1),'--operator','TEST','--start-date',day(start),
  '--days',String(days),'--output',path.join(root,folder),'--workers','1'],env);
 try {
  let result=await generate('ok',0,4);assert.equal(result.code,0,result.err);
  const current=path.join(root,'ok',id(1),'current');
  const m=JSON.parse(await readFile(path.join(current,'manifest.json')));
  assert.equal(m.crossDateMetrics.repairRequests,1);
  assert.equal(m.crossDateMetrics.patternHits,0);
  assert.equal(counts.filter(d=>d===day(2)).length,1,'inferred day was fetched only during repair');
  assert.equal(Object.keys(JSON.parse(await readFile(path.join(root,'ok',id(1),'.cross-date-quarantine.json')))).length,1);
  result=await generate('failure',-1,1);assert.equal(result.code,0,result.err);
  const pointer=path.join(root,'failure',id(1),'current'), before=await readlink(pointer);
  failRepair=true;result=await generate('failure',0,4);
  assert.equal(result.code,76,result.err);assert.equal(await readlink(pointer),before);
  failRepair=false;counts=[];
  result=await generate('failure',0,4);assert.equal(result.code,0,result.err);
  assert.ok(counts.includes(day(2)),'quarantine survives failed generation and restart');
 } finally {server.closeAllConnections();await new Promise(r=>server.close(r));await rm(root,{recursive:true,force:true});}
});
