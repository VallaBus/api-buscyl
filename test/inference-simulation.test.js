import {test} from 'node:test';
import assert from 'node:assert/strict';
import {RULES,SCENARIOS,simulate,summarize} from '../simulation/inference.mjs';

const wrong=(run,rule)=>run.rules[rule].wrong,linked=(run,rule)=>run.rules[rule].right+run.rules[rule].wrong;
test('the simulation is repeatable and every observation is counted once per rule',()=>{
 const run=simulate({headway:60},1);
 assert.deepEqual(simulate({headway:60},1),run);assert.notDeepEqual(simulate({headway:60},2),run);
 assert.ok(run.observations>0);assert.deepEqual(Object.keys(run.rules),Object.keys(RULES));
 for(const r of Object.values(run.rules))assert.equal(r.right+r.wrong+r.none,run.observations);
 assert.equal(new Set(SCENARIOS.map(s=>s.name)).size,SCENARIOS.length);
});
test('punctual and distant trips are linked without errors',()=>{
 const run=simulate({headway:60,delay:'punctual',cancelled:0},1);
 for(const rule of ['nearest','current','guarded','tracked','anchored','chained']){assert.equal(wrong(run,rule),0,rule);assert.ok(linked(run,rule)>0,rule);}
});
test('following a whole journey does not solve a delay equal to the headway; a true reference does',()=>{
 const run=simulate({headway:10,delay:'headway',cancelled:0,coverage:1},1);
 for(const rule of ['nearest','tracked'])assert.ok(wrong(run,rule)>0.9*linked(run,rule),rule);
 for(const rule of ['anchored','chained'])assert.deepEqual([wrong(run,rule),linked(run,rule)],[0,run.observations],rule);
});
test('references that are missing or wrong are not hidden',()=>{
 const none=simulate({headway:30,coverage:0},1);
 for(const rule of ['anchored','chained'])assert.equal(linked(none,rule),0,rule);
 const all=simulate({headway:30,coverage:1,wrong:1},1);
 for(const rule of ['anchored','chained'])assert.equal(wrong(all,rule),all.observations,rule);
});
test('buses of a route first seen in the same round have no order',()=>{
 const calm=simulate({headway:60,delay:'punctual',cancelled:0},1),crowded=simulate({headway:10,delay:'strong',lost:0.4},1);
 assert.equal(calm.rules.order.none,0);
 assert.ok(crowded.rules.order.none>0);assert.equal(crowded.rules.departure.right+crowded.rules.departure.wrong+crowded.rules.departure.none,crowded.observations);
});
test('a summary adds its runs and gives rates over links and observations',()=>{
 const two=summarize({headway:60},2),runs=[simulate({headway:60},1),simulate({headway:60},2)],r=two.rules.nearest;
 assert.equal(two.observations,runs[0].observations+runs[1].observations);
 assert.equal(r.coverage,(r.right+r.wrong)/two.observations);assert.equal(r.falseLinks,r.wrong/(r.right+r.wrong));
 assert.equal(summarize({headway:60,coverage:0},1).rules.chained.falseLinks,null);
});
