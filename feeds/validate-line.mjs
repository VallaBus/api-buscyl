import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { validateStatic, indexStatic } from './line-feed.mjs';
const dir = process.argv[2];
if (!dir) throw Error('A generation directory is required');
const manifest = JSON.parse(await readFile(path.join(dir, 'manifest.json')));
const index = indexStatic(await readFile(path.join(dir, 'gtfs-static.zip')));
let trips = 0;
for (const day of manifest.counts) {
  const snapshot = JSON.parse(await readFile(path.join(dir, `${day.date}.json`)));
  if (snapshot.date !== day.date || snapshot.line.iIdLinea !== manifest.lineId || snapshot.trips.length !== day.trips) throw Error(`Invalid snapshot ${day.date}`);
  if (snapshot.trips.length) trips += validateStatic(snapshot, index).tripIds.size;
}
if (!trips || trips !== manifest.counts.reduce((sum, day) => sum + day.trips, 0)) throw Error('Invalid trip count');
console.log(`Validated ${manifest.lineId}: ${trips} trips`);
