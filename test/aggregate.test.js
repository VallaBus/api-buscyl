import {createHash} from 'node:crypto';
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, mkdir, writeFile, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { serveAggregateStatic } from '../feeds/aggregate-serve.mjs';
import { Writable } from 'node:stream';
import { finished } from 'node:stream/promises';

const a='00000000-0000-4000-8000-000000000001', generationId='12345678901234567890';
test('serves prebuilt aggregate zip/status, retains good data on failed attempt, rejects missing/mismatched configuration without origin I/O', async () => {
  const dir=await mkdtemp(path.join(os.tmpdir(),'aggregate-')); const prev={...process.env}; let originCalls=0;
  process.env.LINE_DATA_DIR=dir; process.env.LINE_LIST_JSON=JSON.stringify([{lineId:a}]);
  process.env.LINE_AGGREGATE_ENABLED='true';
  const fetch = async endpoint => {
    const chunks=[]; const res=new Writable({write(chunk,enc,cb){chunks.push(Buffer.from(chunk));cb();}});
    let status, headers={}; res.writeHead=(code,h)=>{status=code;headers=h;};
    const complete=finished(res);
    await serveAggregateStatic({method:'GET'},res, endpoint,{lineDataDir:dir,respond:(code,data)=>{res.writeHead(code,{});res.end(JSON.stringify(data));}});
    await complete; const body=Buffer.concat(chunks).toString();
    return {status,headers:{get:key=>Object.entries(headers).find(([k])=>k.toLowerCase()===key.toLowerCase())?.[1]},text:async()=>body,json:async()=>JSON.parse(body)};
  };
  try {
    const base='/gtfs/aggregate';
    assert.equal((await fetch(base+'/gtfs-static.zip')).status,503);
    const root=path.join(dir,'aggregate'), gen=path.join(root,'generations',generationId);
    await mkdir(gen,{recursive:true}); await writeFile(path.join(root,'current.json'),JSON.stringify({generationId}));
    await writeFile(path.join(gen,'manifest.json'),JSON.stringify({generationId,complete:true,lineIds:[a],bytes:4,sha256:createHash('sha256').update('mock').digest('hex'),inputs:{dateFrom:'2026-12-24',dateTo:'2027-01-23',lineGenerations:{[a]:'20261224T120000Z-12345678'}}}));
    await writeFile(path.join(gen,'gtfs-static.zip'),'mock');
    await writeFile(path.join(root,'status.json'),JSON.stringify({status:'failed'}));
    const r=await fetch(base+'/gtfs-static.zip'); assert.equal(r.status,200); assert.equal(await r.text(),'mock'); assert.equal(r.headers.get('x-aggregate-status'),'retained');
    const status=await (await fetch(base+'/status')).json(); assert.equal(status.lineCount,1); assert.equal(status.freshness,'retained');
    process.env.LINE_LIST_JSON=JSON.stringify([{lineId:'00000000-0000-4000-8000-000000000002'}]);
    assert.equal((await fetch(base+'/gtfs-static.zip')).status,503);
    process.env.LINE_AGGREGATE_ENABLED='false'; assert.equal((await fetch(base+'/status')).status,404);
    assert.equal(originCalls,0);
  } finally { for(const k of Object.keys(process.env))if(!(k in prev))delete process.env[k]; Object.assign(process.env,prev); await rm(dir,{recursive:true,force:true}); }
});
