import {test} from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import {createHash,randomBytes} from 'node:crypto';
import {appendFile,mkdtemp,open,readdir,readlink,rm,symlink,writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {createLineArchives} from '../feeds/line-archive.mjs';

const MiB=1024*1024,sha=b=>createHash('sha256').update(b).digest('hex');
async function withArchives({files,size,shas={},...options},run){
 const dir=await mkdtemp(path.join(tmpdir(),'archives-')),made=[];
 for(let i=0;i<files;i++){const bytes=randomBytes(size),file=path.join(dir,i+'.zip');await writeFile(file,bytes);made.push({file,etag:`"${sha(bytes)}"`});}
 const archives=createLineArchives(options);
 const server=http.createServer((req,res)=>{const i=Number(req.url.slice(1));
  archives.serve(req,res,made[i].file,shas[i]).catch(()=>{res.writeHead(503);res.end();});});
 await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
 try{await run({base:`http://127.0.0.1:${server.address().port}/`,made,archives,dir});}
 finally{server.closeAllConnections();await new Promise(resolve=>server.close(resolve));await rm(dir,{recursive:true,force:true});}
}
// Hashes while it reads, so the client does not hold the archives either.
async function download(url,headers={}){
 const response=await fetch(url,{headers}),digest=createHash('sha256');
 for await(const chunk of response.body??[])digest.update(chunk);
 return {status:response.status,etag:response.headers.get('etag'),digest:`"${digest.digest('hex')}"`};
}
// Linux only: how many descriptors of this process point to an archive.
const held=async()=>(await Promise.all((await readdir('/proc/self/fd')).map(fd=>readlink('/proc/self/fd/'+fd).catch(()=>'')))).filter(x=>x.endsWith('0.zip')).length;
async function until(ready){for(let i=0;i<1000;i++){if(await ready())return;await new Promise(resolve=>setTimeout(resolve,5));}assert.fail('timed out');}
async function growth(work){
 globalThis.gc?.();const start=process.memoryUsage().arrayBuffers;let peak=start;
 const timer=setInterval(()=>{peak=Math.max(peak,process.memoryUsage().arrayBuffers);},1);
 try{await work();}finally{clearInterval(timer);}
 return (peak-start)/MiB;
}

test('simultaneous requests for one large archive hash it once and do not hold it in memory',async()=>{
 let hashed=0,largest=0;
 await withArchives({files:1,size:32*MiB,onHashChunk:async(_,c)=>{hashed+=c.length;largest=Math.max(largest,c.length);}},async({base,made:[{etag}]})=>{
  const conditional=await growth(async()=>{
   for(const r of await Promise.all(Array.from({length:16},()=>download(base+'0',{'if-none-match':etag}))))assert.equal(r.status,304);
  });
  assert.equal(hashed,32*MiB);assert.ok(largest<=64*1024,'read in chunks');
  // Sixteen whole copies would be 512 MiB. The margin is for chunks not collected yet.
  assert.ok(conditional<128,`conditional requests grew ${conditional} MiB`);
  for(const r of await Promise.all(Array.from({length:4},()=>download(base+'0'))))assert.deepEqual([r.status,r.digest],[200,etag]);
  assert.equal(hashed,32*MiB,'later downloads reuse the verification');
 });
});
test('several large archives are verified two at a time',async()=>{
 const active=new Map();let most=0;
 await withArchives({files:6,size:16*MiB,onHashChunk:async(file,c)=>{
  const left=(active.get(file)??16*MiB)-c.length;active.set(file,left);
  most=Math.max(most,[...active.values()].filter(Boolean).length);if(!left)active.delete(file);
 }},async({base,made,archives})=>{
  const grown=await growth(async()=>{
   const answers=await Promise.all(made.flatMap((m,i)=>[0,1,2].map(()=>download(base+i,{'if-none-match':m.etag}))));
   assert.ok(answers.every(r=>r.status===304));
  });
  assert.equal(most,2);assert.ok(grown<96,`grew ${grown} MiB`);
  assert.deepEqual(archives.status(),{verifying:0,waiting:0,remembered:6});
 });
});
test('a full queue refuses and recovers',async()=>{
 let open;const gate=new Promise(resolve=>{open=resolve;});
 await withArchives({files:4,size:1000,maxVerifying:1,maxWaiting:1,onHashChunk:()=>gate},async({base,archives})=>{
  const first=[0,1].map(i=>download(base+i));
  for(let i=0;i<1000&&archives.status().waiting<1;i++)await new Promise(resolve=>setTimeout(resolve,2));
  try{assert.deepEqual(archives.status(),{verifying:1,waiting:1,remembered:0});}catch(e){open();throw e;}
  assert.equal((await download(base+'2')).status,503);
  open();for(const r of await Promise.all(first))assert.equal(r.status,200);
  assert.equal((await download(base+'2')).status,200);
 });
});
test('an archive changed while it is sent never arrives complete',async()=>{
 let served=0,change;
 await withArchives({files:1,size:4*MiB,onServeChunk:async()=>{if(++served===3)await change();}},async({base,made:[{file,etag}]})=>{
  change=async()=>{const h=await open(file,'r+');await h.write(Buffer.from('changed'),0,7,4*MiB-7);await h.close();};
  await assert.rejects(download(base+'0'));
  change=async()=>{};const after=await download(base+'0',{'if-none-match':etag});
  assert.equal(after.status,200);assert.equal(after.digest,after.etag);assert.notEqual(after.etag,etag);
 });
});
test('a change right after the verification is never answered with the old digest',async()=>{
 let change=async()=>{};
 await withArchives({files:1,size:2000,onVerified:()=>change()},async({base,made:[{file,etag}]})=>{
  const swap=async()=>{await writeFile(file,randomBytes(2000));};
  change=swap;let answer=await download(base+'0',{'if-none-match':etag});
  assert.equal(answer.status,503,'first verification');assert.equal(answer.etag,null);
  change=async()=>{};const current=(await download(base+'0')).etag;
  assert.equal((await download(base+'0',{'if-none-match':current})).status,304);
  change=swap;answer=await download(base+'0',{'if-none-match':current});
  assert.equal(answer.status,503,'remembered digest');assert.equal(answer.etag,null);
  assert.equal((await download(base+'0')).status,503,'full download');
 });
});
test('a file that grows is never read past its validated size',async()=>{
 let hashed=0,sent=0,grow=true;const once=file=>async()=>{if(grow){grow=false;await appendFile(file,randomBytes(4*MiB));}};let more=async()=>{};
 await withArchives({files:1,size:MiB,maxBytes:MiB,onHashChunk:async(_,c)=>{hashed+=c.length;await more();},onServeChunk:async c=>{sent+=c.length;await more();}},async({base,made:[{file}]})=>{
  more=once(file);
  assert.equal((await download(base+'0')).status,503);assert.equal(hashed,MiB);
  const bytes=randomBytes(MiB);await writeFile(file,bytes);assert.equal((await download(base+'0',{'if-none-match':`"${sha(bytes)}"`})).status,304);
  grow=true;hashed=sent=0;
  await assert.rejects(download(base+'0'));assert.equal(hashed,0);assert.equal(sent,MiB);
 });
});
test('clients waiting for a shared verification hold no descriptors',{skip:process.platform!=='linux'},async()=>{
 let release;const gate=new Promise(resolve=>{release=resolve;});let arrived=0;
 await withArchives({files:1,size:2000,onHashChunk:()=>gate},async({base,archives,made})=>{
  const {serve}=archives;archives.serve=(...a)=>{arrived++;return serve(...a);};
  const leaving=Array.from({length:16},()=>new AbortController());
  const gone=leaving.map(c=>fetch(base+'0',{signal:c.signal}).catch(()=>null)),staying=Array.from({length:16},()=>download(base+'0'));
  try{
   await until(()=>arrived===32&&archives.status().verifying===1);await new Promise(resolve=>setTimeout(resolve,50));
   assert.equal(await held(),1,'only the verification');
   for(const c of leaving)c.abort();await Promise.all(gone);assert.equal(await held(),1);
  }finally{release();}
  for(const r of await Promise.all(staying))assert.deepEqual([r.status,r.digest],[200,made[0].etag]);
  await until(async()=>!await held());
 });
});
test('too large, linked or mismatching archives are refused, also when already verified',async()=>{
 await withArchives({files:2,size:2000,maxBytes:2000,shas:{1:'0'.repeat(64)}},async({base,made,dir})=>{
  for(let i=0;i<2;i++)assert.equal((await download(base+'1',{'if-none-match':made[1].etag})).status,503);
  assert.equal((await download(base+'0')).status,200);
  await writeFile(made[0].file,randomBytes(2001));assert.equal((await download(base+'0')).status,503);
  await rm(made[0].file);await symlink(made[1].file,made[0].file);assert.equal((await download(base+'0')).status,503);
 });
});
test('clients that leave early do not leak open files or slots',async()=>{
 await withArchives({files:1,size:16*MiB},async({base,archives,made})=>{
  for(let i=0;i<10;i++){const c=new AbortController(),r=await fetch(base+'0',{signal:c.signal});await r.body.getReader().read();c.abort();}
  assert.equal((await download(base+'0')).digest,made[0].etag);assert.equal(archives.status().verifying,0);
  if(process.platform==='linux')await until(async()=>!await held());
 });
});
