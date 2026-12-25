import test from 'node:test';
import assert from 'node:assert/strict';
import gtfs from 'gtfs-realtime-bindings';
import { mergeRealtimeFeeds } from '../feeds/realtime-merge.mjs';
const codec=gtfs.transit_realtime.FeedMessage;
const encode=f=>codec.encode(f).finish(), decode=b=>codec.decode(b);
const feed=(timestamp,entity=[])=>encode({header:{gtfsRealtimeVersion:'2.0',incrementality:0,timestamp},entity});
test('real protobuf codec preserves exact IDs, empty feeds, and oldest source timestamp',()=>{
 const entity={id:'v1',vehicle:{trip:{tripId:'source-trip-id'},vehicle:{id:'1'},position:{latitude:41.6,longitude:-4.7}}};
 const result=mergeRealtimeFeeds([{lineId:'a',buffer:feed(12,[entity])},{lineId:'b',buffer:feed(13,[entity])}],{decode,encode,requestedLineIds:['a','b']});
 const parsed=decode(result.body); assert.equal(parsed.entity.length,1); assert.equal(parsed.entity[0].vehicle.trip.tripId,'source-trip-id'); assert.equal(String(parsed.header.timestamp),'12');
 const empty=mergeRealtimeFeeds([{lineId:'a',buffer:feed(12)}],{decode,encode,requestedLineIds:['a']}); assert.equal(decode(empty.body).entity.length,0);
 const missing=mergeRealtimeFeeds([],{decode,encode,requestedLineIds:['a']});assert.equal(missing.status,503);
});
