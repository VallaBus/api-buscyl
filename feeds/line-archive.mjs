import {lstat,open} from 'node:fs/promises';
import {constants as fs} from 'node:fs';
import {createHash} from 'node:crypto';
import {Readable} from 'node:stream';
import {pipeline} from 'node:stream/promises';
import {DEFAULT_MAX_ZIP_BYTES} from './aggregate-serve.mjs';
import {matchesEtag} from './http-caching.mjs';

const flags=fs.O_RDONLY|fs.O_NOFOLLOW,CHUNK=64*1024;
const identity=s=>[s.dev,s.ino,s.size,s.mtimeNs,s.ctimeNs].join(':');
const corrupt=()=>Error('line_archive_corrupt');
// Never reads past the validated size, even if the file grows meanwhile.
const chunksOf=(h,size)=>size>0n?h.createReadStream({autoClose:false,start:0,end:Number(size)-1,highWaterMark:CHUNK}):[];

// Line archives are hashed once per file identity and never held in memory:
// only digests are remembered, and both hashing and serving read in chunks.
export function createLineArchives({maxBytes=DEFAULT_MAX_ZIP_BYTES,maxVerifying=2,maxWaiting=64,maxRemembered=512,
  onHashChunk=async()=>{},onVerified=async()=>{},onServeChunk=async()=>{}}={}){
  const digests=new Map(),pending=new Map(),waiting=[];let verifying=0;
  async function slot(){
    if(verifying<maxVerifying){verifying++;return;}
    if(waiting.length>=maxWaiting)throw Error('line_archive_busy');
    await new Promise(resolve=>waiting.push(resolve));
  }
  // A finished verification hands its slot to the next one in the queue.
  const release=()=>{const next=waiting.shift();if(next)next();else verifying--;};
  async function verify(file,expected,size){
    await slot();
    try{
      const h=await open(file,flags);
      try{
        if(identity(await h.stat({bigint:true}))!==expected)throw corrupt();
        const digest=createHash('sha256');
        for await(const chunk of chunksOf(h,size)){
          digest.update(chunk);await onHashChunk(file,chunk);
        }
        if(identity(await h.stat({bigint:true}))!==expected)throw corrupt();
        return digest.digest('hex');
      }finally{await h.close();}
    }finally{release();}
  }
  async function digestOf(file,id,size){
    const key=file+'|'+id;let digest=digests.get(key);
    if(!digest){
      let work=pending.get(key);
      if(!work){
        work=verify(file,id,size).finally(()=>pending.delete(key));
        pending.set(key,work);
      }
      digest=await work;
    }
    digests.delete(key);digests.set(key,digest);
    if(digests.size>maxRemembered)digests.delete(digests.keys().next().value);
    return digest;
  }
  // The last chunk waits until the file is known to be the verified one, so a
  // change while it is being sent breaks the download instead of completing it.
  async function* content(h,id,size){
    let held=null;
    for await(const chunk of chunksOf(h,size)){
      if(held)yield held;
      held=chunk;await onServeChunk(chunk);
    }
    if(identity(await h.stat({bigint:true}))!==id)throw corrupt();
    if(held)yield held;
  }
  async function serve(req,res,file,expectedSha){
    // Nothing stays open while waiting: a queue of clients holds no descriptors.
    const info=await lstat(file,{bigint:true}),id=identity(info),size=info.size;
    if(!info.isFile()||size>BigInt(maxBytes))throw Error('line_archive_too_large');
    const digest=await digestOf(file,id,size),etag=`"${digest}"`;
    // Generations made before this field existed have nothing to compare with.
    if(expectedSha!==undefined&&expectedSha!==digest)throw corrupt();
    await onVerified();
    if(res.destroyed)return;
    const h=await open(file,flags);
    try{
      // The digest describes that identity: check it is still the file, also for a 304.
      if(identity(await h.stat({bigint:true}))!==id)throw corrupt();
      const headers={etag,'cache-control':'no-cache'};
      if(matchesEtag(req.headers['if-none-match'],etag)){res.writeHead(304,headers);res.end();return;}
      if(res.destroyed)return;
      res.writeHead(200,{...headers,'content-type':'application/zip','content-length':Number(size)});
      // Headers are already sent: a failure from here on can only cut the connection.
      await pipeline(Readable.from(content(h,id,size),{highWaterMark:1}),res).catch(()=>res.destroy());
    }finally{await h.close();}
  }
  return {serve,status:()=>({verifying,waiting:waiting.length,remembered:digests.size})};
}
