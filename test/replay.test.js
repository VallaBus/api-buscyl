import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp, mkdir, writeFile, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {replay} from '../feeds/replay-inference.mjs';
import {id} from '../fixtures/synthetic.mjs';

test('offline replay rejects repeated times and does not enable publication on empty evidence',async()=>{
  const root=await mkdtemp(path.join(tmpdir(),'replay-test-'));
  try {
    const dir=path.join(root,id(1),'current');
    await mkdir(dir,{recursive:true});
    await writeFile(path.join(dir,'2030-01-01.json'),JSON.stringify({date:'2030-01-01',trips:[],stops:[]}));
    const round={lineId:id(1),serviceDate:'2030-01-01',capturedAt:'2030-01-01T10:00:00Z',
      positionReceivedAt:'2030-01-01T10:00:00Z',estimates:[],positions:{}};
    const result=await replay(root,[round]);
    assert.equal(result.eligibleForReview,false);
    assert.equal(result.publicationEnabled,false);
    await assert.rejects(replay(root,[round,round]),/chronological/);
  } finally {await rm(root,{recursive:true,force:true});}
});
