import {createHash} from 'node:crypto';
import {spawnSync} from 'node:child_process';
import {mkdtemp,mkdir,writeFile,rm,symlink} from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import assert from 'node:assert/strict';
import {serveStopMetadata} from '../feeds/stop-metadata.mjs';
const canonical=value=>JSON.stringify(value,(_,v)=>v&&typeof v==='object'&&!Array.isArray(v)?Object.fromEntries(Object.keys(v).sort().map(k=>[k,v[k]])):v);
const hash=s=>createHash('sha256').update(s).digest('hex');
const digest='a'.repeat(64),other='b'.repeat(64);
const document={schemaVersion:1,feedSha256:digest,stops:[{stopId:'test-stop',municipality:'Town A'}]};
const proof={feedSha256:digest,metadataSha256:hash(canonical(document)),stopCount:1};
test('optional SHA-bound endpoint returns only document, never upstream, rejects mismatch/tampering/race',async()=>{
 const dir=await mkdtemp(path.join(os.tmpdir(),'metadata-'));const original=process.env.LINE_STOP_METADATA_ENABLED;
 const root=await (await import('node:fs/promises')).realpath(dir);
 const folder=path.join(root,'metadata');await mkdir(folder);const file=path.join(folder,digest+'.json');
 const zip=spawnSync('python3',['-c',`import io,zipfile,sys;b=io.BytesIO();z=zipfile.ZipFile(b,'w');z.writestr('stops.txt','stop_id,stop_name\\ntest-stop,Test\\n');z.close();sys.stdout.buffer.write(b.getvalue())`]);
 assert.equal(zip.status,0);const bytes=zip.stdout;
 let generationId='first';let changed=false;let verified=0;
 const verifier={current:async()=>({root,bytes,generationId:changed&&verified++?'second':generationId,manifest:{sha256:digest,tables:{'stops.txt':1}}})};
 const request=async(q='',method='GET',enabled=true)=>serveStopMetadata({method},{},{query:new URLSearchParams(q),respond:(status,body)=>({status,body}),verifier,enabled});
 try{
  process.env.LINE_STOP_METADATA_ENABLED='false';assert.equal((await request()).status,404);
  process.env.LINE_STOP_METADATA_ENABLED='true';assert.equal((await request()).status,503);
  await writeFile(file,JSON.stringify({document,provenance:proof}));
  assert.deepEqual(await request('sha256='+digest),{status:200,body:document});
  assert.equal((await request('sha256='+other)).status,503);assert.equal((await request('sha256=bad')).status,400);
  assert.equal((await request('','POST')).status,405);assert.equal((await request('','GET',false)).status,404);
  await writeFile(file,JSON.stringify({document:{...document,stops:[{stopId:'test-stop',municipality:'Different'}]},provenance:proof}));
  assert.equal((await request()).status,503);
  const foreign={...document,stops:[{stopId:'foreign-stop',municipality:'Town A'}]};
  await writeFile(file,JSON.stringify({document:foreign,provenance:{...proof,metadataSha256:hash(canonical(foreign))}}));
  assert.equal((await request()).status,503);
  await writeFile(file,JSON.stringify({document,provenance:proof}));changed=true;verified=0;assert.equal((await request()).status,503);changed=false;
  await rm(file);await symlink(path.join(root,'missing'),file);assert.equal((await request()).status,503);
 } finally {if(original===undefined)delete process.env.LINE_STOP_METADATA_ENABLED;else process.env.LINE_STOP_METADATA_ENABLED=original;await rm(dir,{recursive:true,force:true});}
});
