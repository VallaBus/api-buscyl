// Offline replay of a rolling GTFS refresh with live demand in the same cache.
// Run this file from the checkout being measured. See docs/static-efficiency.md.
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { cp, mkdir, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { promisify } from 'node:util';

const run = promisify(execFile);
const fixture = name => import(pathToFileURL(path.resolve('fixtures', name)));
const { createService } = await fixture('mock-service.mjs');
const { id, lines, routes, stops, operator, shape, trips, arrivals } = await fixture('synthetic.mjs');
const [output, mode, first = '2026-10-22'] = process.argv.slice(2);
assert(output && ['incremental', 'exact'].includes(mode), 'Expected a new output directory, mode and optional start date');
await mkdir(output); // Never overwrite a previous run.

const start = Date.parse(first + 'T02:30:00Z');
const dateAt = day => new Date(start + day * 86400000).toISOString().slice(0, 10);
const variants = routes.map(r => ({ ...r, iIdLinea: lines[0].iIdLinea }));
const topology = ['lines', 'routes', 'stops', 'operators', ...variants.map(r => 'geometry?routeAppId=' + r.iIdLineaTrayecto)];
const capacity = 500;
let clock, day, phase, requests, local;

function source(url) {
  const u = new URL(url), name = u.pathname.split('/api/').at(-1), date = u.searchParams.get('date');
  const route = u.searchParams.get('routeAppId'), trip = u.searchParams.get('serviceJourneyAppId');
  requests.push([phase, name, date, route || trip || '']);
  const night = route === id(12) || trip === id(32);
  const holiday = date === '2026-11-01' || date === '2026-04-03';
  let data;
  if (name === 'topology/lines') data = [lines[0]];
  else if (name === 'topology/routes') data = variants;
  else if (name === 'topology/stops') data = stops.map((s, i) =>
    i === 1 && day >= 4 ? { ...s, sDenominacion: 'Library West' } : s);
  else if (name === 'cartography/operators') data = [operator];
  else if (name === 'cartography/routeCoordinates') data = shape.map(p => ({ ...p, dLat: p.dLat + (day >= 6 ? 0.001 : 0) }));
  else if (name === 'estimations') data = [];
  else if (name === 'timetable/trips') {
    data = holiday && night ? [] : trips(route, date);
    if (day >= 2 && date === dateAt(3) && !night) data[0].iIdExpedicion = id(99);
    if (night && !holiday) {
      data[0].dtHora = date + 'T22:55:00Z';
      data[0].dtHoraLlegada = date + 'T23:05:00Z';
    }
  } else if (name === 'timetable/theoreticalarrivaltimes') {
    data = arrivals(date);
    if (night) {
      data[0].dtHora = date + 'T22:55:00Z';
      data[1].dtHora = date + 'T23:05:00Z';
    }
  } else throw Error('Unexpected fixture request ' + name);
  return { ok: true, status: 200, headers: new Headers(), json: async () => data };
}

const app = createService({ maxEntries: capacity, now: () => clock, fetchFn: source,
  ttl: { static: 3600000, schedule: 300000, realtime: 15000 }, staleMs: 60000 });
app.on('request', () => { local[phase]++; });
await new Promise((resolve, reject) => {
  app.once('error', reject);
  app.listen(0, '127.0.0.1', resolve);
});
const base = 'http://127.0.0.1:' + app.address().port;
async function get(route) {
  const result = await fetch(base + '/v1/' + route);
  assert.equal(result.status, 200);
  await result.arrayBuffer();
}
async function estimates(begin, end) {
  for (let i = begin; i < end; i++) await get('estimations?routePointAppId=' + id(100 + i));
}

// The generator and the mock must agree on the physical receipt time.
// Use a new disk topology directory each day, independent of the host clock.
const generate = `import runpy,sys,time
now=int(sys.argv[1])/1000
sys.argv=sys.argv[2:]
sys.path.insert(0,'feeds')
time.time=lambda: now
runpy.run_path(sys.argv[0],run_name='__main__')`;
try {
  const work = path.resolve(output, 'work');
  for (day = 0; day < 8; day++) {
    const started = performance.now(), date = dateAt(day);
    clock = start + day * 86400000;
    requests = [];
    local = { warm: 0, collect: 0 };
    phase = 'warm';
    if (mode === 'incremental') {
      for (const route of topology) await get(route);
      clock += 1000;
      await estimates(0, capacity - topology.length);
      // Only the estimates are beyond both their TTL and stale allowance.
      clock += 76000;
      await estimates(capacity - topology.length, capacity);
    } else clock += 77000;

    phase = 'collect';
    await run('python3', ['-c', generate, String(clock), 'feeds/generate-line.py', '--line', id(1), '--operator', 'TEST',
      '--days', '31', '--workers', '1', '--start-date', date, '--base-url', base, '--output', work], {
      env: { PATH: process.env.PATH, HOME: process.env.HOME, TMPDIR: process.env.TMPDIR, PYTHONDONTWRITEBYTECODE: '1',
        LINE_SOURCE_CACHE_DIR: path.resolve(output, 'topology', date), LINE_TOPOLOGY_CACHE_SECONDS: '0',
        LINE_REQUEST_INTERVAL_MS: '0', LINE_STATIC_MODE: mode, LINE_LIST_REFRESH_MODE: 'rolling' }
    });
    const current = path.join(work, id(1), 'current'), shot = path.join(output, date);
    const snapshot = JSON.parse(await readFile(path.join(current, date + '.json'), 'utf8'));
    assert.equal(snapshot.stops.some(x => x.sDenominacion === 'Library West'), day >= 4);
    await cp(current, shot, { recursive: true, dereference: true });
    const counts = {};
    for (const [stage, name] of requests) if (stage === 'collect') counts[name] = (counts[name] || 0) + 1;
    const stats = { date, ms: Math.round(performance.now() - started), local, physical: requests.length, counts };
    await writeFile(path.join(shot, 'traffic.json'), JSON.stringify({ stats, requests }, null, 2));
    console.log(JSON.stringify(stats));
  }
} finally {
  app.closeAllConnections();
  await new Promise(resolve => app.close(resolve));
}
