import {open} from 'node:fs/promises';
import {constants as fs} from 'node:fs';
import {createHash} from 'node:crypto';
import {Readable} from 'node:stream';
import {pipeline} from 'node:stream/promises';
import {DEFAULT_MAX_ZIP_BYTES} from './aggregate-serve.mjs';
import {matchesEtag} from './http-caching.mjs';

const flags=fs.O_RDONLY|fs.O_NOFOLLOW,CHUNK=64*1024;
const identity=s=>[s.dev,s.ino,s.size,s.mtimeNs,s.ctimeNs].join(':');
const corrupt=()=>Error('line_archive_corrupt');

// Line archives are hashed once per file identity and never held in memory:
// only digests are remembered, and both hashing and serving read in chunks.
export function createLineArchives({maxBytes=DEFAULT_MAX_ZIP_BYTES,maxVerifying=2,maxWaiting=64,maxRemembered=512,
  onHashChunk=async()=>{},onServeChunk=async()=>{}}={}){
  const digests=new Map(),pending=new Map(),waiting=[];let verifying=0;
  async function slot(){
    if(verifying<maxVerifying){verifying++;return;}
    if(waiting.length>=maxWaiting)throw Error('line_archive_busy');
    await new Promise(resolve=>waiting.push(resolve));
  }
  // A finished verification hands its slot to the next one in the queue.
  const release=()=>{const next=waiting.shift();if(next)next();else verifying--;};
  async function verify(file,expected){
    await slot();
    try{
      const h=await open(file,flags);
      try{
        if(identity(await h.stat({bigint:true}))!==expected)throw corrupt();
        const digest=createHash('sha256');
        for await(const chunk of h.createReadStream({autoClose:false,start:0,highWaterMark:CHUNK})){
          digest.update(chunk);await onHashChunk(file,chunk);
        }
        if(identity(await h.stat({bigint:true}))!==expected)throw corrupt();
        return digest.digest('hex');
      }finally{await h.close();}
    }finally{release();}
  }
  async function digestOf(file,id){
    const key=file+'|'+id;let digest=digests.get(key);
    if(!digest){
      let work=pending.get(key);
      if(!work){
        work=verify(file,id).finally(()=>pending.delete(key));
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
  async function* content(h,id){
    let held=null;
    for await(const chunk of h.createReadStream({autoClose:false,start:0,highWaterMark:CHUNK})){
      if(held)yield held;
      held=chunk;await onServeChunk();
    }
    if(identity(await h.stat({bigint:true}))!==id)throw corrupt();
    if(held)yield held;
  }
  async function serve(req,res,file,expectedSha){
    const h=await open(file,flags);
    try{
      const info=await h.stat({bigint:true}),id=identity(info);
      if(!info.isFile()||info.size>BigInt(maxBytes))throw Error('line_archive_too_large');
      const digest=await digestOf(file,id),etag=`"${digest}"`;
      // Generations made before this field existed have nothing to compare with.
      if(expectedSha!==undefined&&expectedSha!==digest)throw corrupt();
      const headers={etag,'cache-control':'no-cache'};
      if(matchesEtag(req.headers['if-none-match'],etag)){res.writeHead(304,headers);res.end();return;}
      if(res.destroyed)return;
      res.writeHead(200,{...headers,'content-type':'application/zip','content-length':Number(info.size)});
      // Headers are already sent: a failure from here on can only cut the connection.
      await pipeline(Readable.from(content(h,id),{highWaterMark:1}),res).catch(()=>res.destroy());
    }finally{await h.close();}
  }
  return {serve,status:()=>({verifying,waiting:waiting.length,remembered:digests.size})};
}
