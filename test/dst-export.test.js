import {test} from 'node:test';
import assert from 'node:assert/strict';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {mkdtemp,readFile,rm,writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {indexStatic,validateStatic} from '../feeds/line-feed.mjs';

const run=promisify(execFile);
const stops=['a','b'].map((id,i)=>({iIdParada:id,sDenominacion:id,dLat:40+i/100,dLong:-3}));
async function times(date,...instants){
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
  return [...index.times.values()].map(row=>row.arrival_time);
 }finally{await rm(directory,{recursive:true,force:true});}
}

test('trips crossing a clock change keep their real duration',async()=>{
 // Autumn: 02:50 CEST and 02:10 CET are twenty minutes apart.
 const autumn=['2030-10-27T00:50:00Z','2030-10-27T01:10:00Z'];
 assert.deepEqual(await times('2030-10-26',...autumn),['26:50:00','27:10:00']);
 assert.deepEqual(await times('2030-10-27',...autumn),['01:50:00','02:10:00']);
 // Spring: 01:50 CET and 03:10 CEST are twenty minutes apart.
 const spring=['2030-03-31T00:50:00Z','2030-03-31T01:10:00Z'];
 assert.deepEqual(await times('2030-03-30',...spring),['25:50:00','26:10:00']);
 assert.deepEqual(await times('2030-03-31',...spring),['02:50:00','03:10:00']);
});

test('other trips keep their local clock times, also on the day of the change',async()=>{
 assert.deepEqual(await times('2030-10-27','2030-10-26T23:30:00Z','2030-10-26T23:50:00Z'),['01:30:00','01:50:00']);
 assert.deepEqual(await times('2030-10-27','2030-10-27T08:00:00Z','2030-10-27T08:10:00Z'),['09:00:00','09:10:00']);
 assert.deepEqual(await times('2030-01-01','2030-01-01T22:55:00Z','2030-01-01T23:10:00Z'),['23:55:00','24:10:00']);
});

test('arrivals that really go back in time are still rejected',async()=>{
 await assert.rejects(times('2030-10-26','2030-10-27T01:10:00Z','2030-10-27T00:50:00Z'),/nonmonotonic/);
});
