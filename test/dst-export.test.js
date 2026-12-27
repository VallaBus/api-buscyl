import {test} from 'node:test';
import assert from 'node:assert/strict';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {mkdtemp,readFile,rm,writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {indexStatic,validateStatic} from '../feeds/line-feed.mjs';
import {gtfsService,serviceStart} from '../feeds/gtfs-time.mjs';

const run=promisify(execFile);
const stops=['a','b'].map((id,i)=>({iIdParada:id,sDenominacion:id,dLat:40+i/100,dLong:-3}));
const text=async(zip,name)=>(await run('python3',['-c','import sys,zipfile;print(zipfile.ZipFile(sys.argv[1]).read(sys.argv[2]).decode())',zip,name])).stdout.trim().split('\n').slice(1);
// Reads the feed like a consumer: noon minus 12 h of the service date, plus the times.
async function read(date,...instants){
 const directory=await mkdtemp(path.join(tmpdir(),'dst-'));
 const suffix='@'+date.replaceAll('-','');
 const snapshot=id=>({date,line:{iIdLinea:'line',sCodigoPublico:'T1',sDenominacion:'Synthetic',iColor:0x224466},
  operator:{iIdOperator:'operator',sName:'Synthetic operator'},stops,
  trips:[{trip:{iIdExpedicion:id,iIdLineaTrayecto:'route'},shape:stops.map(({dLat,dLong})=>({dLat,dLong})),
   arrivals:instants.map((dtHora,iOrden)=>({iIdParada:stops[iOrden].iIdParada,iOrden,dtHora}))}]});
 const source=path.join(directory,'snapshot.json'),zip=path.join(directory,'gtfs.zip');
 try{
  await writeFile(source,JSON.stringify(snapshot('trip'+suffix)));
  await run('python3',['feeds/exportar.py',source,zip]);
  const index=indexStatic(await readFile(zip));
  validateStatic(snapshot('trip'),index); // exporter and validator must agree
  const calendar=new Map((await text(zip,'calendar_dates.txt')).map(row=>row.trim().split(',').slice(0,2)));
  const service=calendar.get([...index.trips.values()][0].service_id),clocks=[...index.times.values()].map(row=>row.arrival_time);
  const noon=[9,10,11,12].map(h=>Date.UTC(service.slice(0,4),service.slice(4,6)-1,service.slice(6),h)).find(at=>new Date(at).toLocaleTimeString('en-GB',{timeZone:'Europe/Madrid'})==='12:00:00');
  const seen=clocks.map(clock=>{const [hours,minutes,seconds]=clock.split(':').map(Number);return new Date(noon+((hours-12)*3600+minutes*60+seconds)*1000).toISOString().replace('.000','');});
  assert.deepEqual(seen,instants);
  return [service,...clocks];
 }finally{await rm(directory,{recursive:true,force:true});}
}


test('every trip of the day of the change is read at its real time',async()=>{
 // Autumn: 03:00 CEST becomes 02:00 CET.
 assert.deepEqual(await read('2030-10-27','2030-10-26T23:10:00Z','2030-10-26T23:50:00Z'),['20301027','00:10:00','00:50:00']); // before
 assert.deepEqual(await read('2030-10-27','2030-10-27T00:50:00Z','2030-10-27T01:10:00Z'),['20301027','01:50:00','02:10:00']); // across
 assert.deepEqual(await read('2030-10-27','2030-10-27T08:00:00Z','2030-10-27T08:10:00Z'),['20301027','09:00:00','09:10:00']); // after
 // Spring: 02:00 CET becomes 03:00 CEST.
 assert.deepEqual(await read('2030-03-31','2030-03-30T23:10:00Z','2030-03-31T00:30:00Z'),['20300331','01:10:00','02:30:00']);
 assert.deepEqual(await read('2030-03-31','2030-03-31T00:50:00Z','2030-03-31T01:10:00Z'),['20300331','02:50:00','03:10:00']);
 assert.deepEqual(await read('2030-03-31','2030-03-31T07:00:00Z','2030-03-31T07:10:00Z'),['20300331','09:00:00','09:10:00']);
});

test('trips of the previous day are read at their real time',async()=>{
 assert.deepEqual(await read('2030-10-26','2030-10-27T00:50:00Z','2030-10-27T01:10:00Z'),['20301026','26:50:00','27:10:00']); // across
 assert.deepEqual(await read('2030-10-26','2030-10-27T02:00:00Z','2030-10-27T02:10:00Z'),['20301026','28:00:00','28:10:00']); // after
 assert.deepEqual(await read('2030-03-30','2030-03-31T00:50:00Z','2030-03-31T01:10:00Z'),['20300330','25:50:00','26:10:00']);
 assert.deepEqual(await read('2030-03-30','2030-03-31T02:00:00Z','2030-03-31T02:10:00Z'),['20300330','27:00:00','27:10:00']);
});

test('the first hour of the October change belongs to the previous service day',async()=>{
 assert.deepEqual(await read('2030-10-27','2030-10-26T22:10:00Z','2030-10-26T22:20:00Z'),['20301026','24:10:00','24:20:00']);
 assert.deepEqual(await read('2030-10-27','2030-10-26T22:50:00Z','2030-10-27T01:30:00Z'),['20301026','24:50:00','27:30:00']);
 // Realtime uses the same service date as the timetable.
 assert.equal(gtfsService('2030-10-27',Date.parse('2030-10-26T22:59:59Z')).date,'20301026');
 assert.equal(gtfsService('2030-10-27',Date.parse('2030-10-26T23:00:00Z')).date,'20301027');
});

test('Python and JavaScript give the same service day to any departure',async()=>{
 const dates=['2027-03-27','2027-03-28','2027-03-29','2027-10-30','2027-10-31','2027-11-01','2028-03-26','2028-10-29','2028-02-29','2027-01-01'];
 const cases=dates.flatMap(date=>Array.from({length:12*31},(_,i)=>[date,new Date(Date.parse(date+'T00:00:00Z')+(i-60)*300000-1000*(i%2)).toISOString()]));
 const code=`import sys,json,datetime as d
sys.path.insert(0,'feeds')
from exportar import service_for
from zoneinfo import ZoneInfo
out=[]
for date,at in json.load(open(sys.argv[1])):
 try:
  suffix,day,start=service_for(d.date.fromisoformat(date),d.datetime.fromisoformat(at.replace('Z','+00:00')),ZoneInfo('Europe/Madrid'))
  out.append([date.replace('-','')+suffix,day.strftime('%Y%m%d'),round(start.timestamp()*1000)])
 except ValueError:out.append(None)
print(json.dumps(out))`;
 const directory=await mkdtemp(path.join(tmpdir(),'rule-'));
 try{
  const file=path.join(directory,'cases.json');await writeFile(file,JSON.stringify(cases));
  const python=JSON.parse((await run('python3',['-c',code,file],{maxBuffer:4194304})).stdout);
  const js=cases.map(([date,at])=>{try{const s=gtfsService(date,Date.parse(at));return [s.id,s.date,s.start];}catch{return null;}});
  assert.deepEqual(js,python);
  const kinds=js.map(x=>x===null?'refused':x[0].endsWith('-previous')?'previous':'same');
  for(const kind of ['refused','previous','same'])assert.ok(kinds.includes(kind),kind);
 }finally{await rm(directory,{recursive:true,force:true});}
});

test('a service on another date, on several or cancelled is not accepted',()=>{
 const at='2030-10-26T22:10:00Z',end='2030-10-26T22:20:00Z',id='trip@20301027';
 const snapshot={date:'2030-10-27',line:{iIdLinea:'line',iColor:0x224466},stops,trips:[{trip:{iIdExpedicion:'trip',iIdLineaTrayecto:'route'},arrivals:[at,end].map((dtHora,iOrden)=>({iIdParada:stops[iOrden].iIdParada,iOrden,dtHora}))}]};
 const index=days=>({routes:[{route_id:'line',route_color:'224466',route_text_color:'FFFFFF'}],stops:new Map(stops.map(s=>[s.iIdParada,s])),
  trips:new Map([[id,{trip_id:id,route_id:'line',shape_id:'route',service_id:'20301027-previous'}]]),
  times:new Map([[id+':1',{stop_id:'a',arrival_time:'24:10:00'}],[id+':2',{stop_id:'b',arrival_time:'24:20:00'}]]),services:new Map(days&&[['20301027-previous',days]])});
 validateStatic(snapshot,index(['20301026:1']));
 for(const wrong of [null,['20301027:1'],['20301026:2'],['20301026:1','20301027:1']])assert.throws(()=>validateStatic(snapshot,index(wrong)),/service date mismatch/,String(wrong));
});

test('the other days keep their local clock times',async()=>{
 assert.deepEqual(await read('2030-01-01','2030-01-01T22:55:00Z','2030-01-01T23:10:00Z'),['20300101','23:55:00','24:10:00']);
 assert.deepEqual(await read('2030-07-01','2030-06-30T22:00:00Z','2030-07-01T10:00:00Z'),['20300701','00:00:00','12:00:00']);
 for(let day=0;day<366;day++){
  const date=new Date(Date.UTC(2028,0,1+day)).toISOString().slice(0,10);if(['2028-03-26','2028-10-29'].includes(date))continue;
  assert.equal(new Date(serviceStart(date)).toLocaleString('sv-SE',{timeZone:'Europe/Madrid'}),date+' 00:00:00');
 }
});

test('arrivals that go back in time or start the day before are rejected',async()=>{
 await assert.rejects(read('2030-10-26','2030-10-27T01:10:00Z','2030-10-27T00:50:00Z'),/nonmonotonic/);
 await assert.rejects(read('2030-10-27','2030-10-26T21:50:00Z','2030-10-26T22:10:00Z'),/previous-day/);
});
