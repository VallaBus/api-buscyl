// Offline simulation of the trip inference, where the true trip of every bus is
// known. Everything is synthetic: it compares rules under stated assumptions and
// says nothing about the accuracy with real buses.
//   node simulation/inference.mjs [--seeds 20] [--from 1] [--only text] [--json]
import { fileURLToPath } from 'node:url';
import { associate, matchVehicles } from '../feeds/line-feed.mjs';
import { createInferenceTracker } from '../feeds/inference.mjs';

const MIN = 60000, DATE = '2027-01-11', T0 = Date.parse(DATE + 'T06:00:00Z');
const STOPS = 20, GAP = 500, LEG = 2 * MIN, RUN = (STOPS - 1) * LEG, LAYOVER = 10 * MIN, TURN = 2 * MIN;
const SERVICE = 6 * 60 * MIN, ROUND = 75000, MAX_DELAY = 20 * MIN;

export const DELAYS = { punctual: [1, 2], medium: [4, 4], strong: [8, 6] }; // mean and deviation, minutes
export const RULES = {
  nearest: 'first candidate of associate(), without margin',
  current: 'code in main: confirmed_in_shadow',
  guarded: 'current margin, and no earlier trip that is still possible is left without an owner',
  tracked: 'at least 5 rounds with a candidate for the same operating identity, 90 % of those with the same one',
  departure: 'observed departure from the terminus, matched to the last trip that should have left',
  order: 'n-th journey seen of the day is the n-th trip; none when several of the route appear in the same round',
  anchored: 'external reference that names the trip at the departure, kept for that journey only',
  chained: 'the same references, extended to the other journeys of the vehicle with a known rotation'
};
const BASE = { headway: 10, delay: 'medium', loop: false, cancelled: 0.02, lost: 0, swapped: 0, coverage: 0.5, wrong: 0 };
export const SCENARIOS = [
  ...[10, 15, 30, 60].flatMap(headway => Object.keys(DELAYS).map(delay => ({ name: `${headway} min, ${delay}`, headway, delay }))),
  ...[10, 30].flatMap(headway => [
    { name: `${headway} min, no cancellations`, headway, cancelled: 0 },
    { name: `${headway} min, 10 % cancelled`, headway, cancelled: 0.1 },
    { name: `${headway} min, 40 % receptions lost`, headway, lost: 0.4 },
    { name: `${headway} min, loop`, headway, loop: true },
    { name: `${headway} min, delay equal to headway`, headway, delay: 'headway', cancelled: 0 },
    { name: `${headway} min, references on 10 %`, headway, coverage: 0.1 },
    { name: `${headway} min, references on 100 %`, headway, coverage: 1 },
    { name: `${headway} min, 5 % wrong references`, headway, wrong: 0.05 },
    { name: `${headway} min, 5 % vehicle swaps`, headway, swapped: 0.05 }
  ])
];

function random(seed) {
  const next = () => {
    seed = seed + 0x6D2B79F5 | 0;
    let t = Math.imul(seed ^ seed >>> 15, 1 | seed);
    t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t;
    return ((t ^ t >>> 14) >>> 0) / 4294967296;
  };
  return { next, normal: () => Math.sqrt(-2 * Math.log(1 - next())) * Math.cos(2 * Math.PI * next()) };
}
const iso = t => new Date(t).toISOString(), idOf = trip => `${trip}@${DATE.replaceAll('-', '')}`;

// Two straight directions, or a loop whose last stop is also the first one.
function network(loop) {
  const metresLat = 111195, metresLon = metresLat * Math.cos(41.6 * Math.PI / 180), radius = (STOPS - 1) * GAP / (2 * Math.PI);
  const point = metres => loop
    ? { dLat: 41.6 + radius * Math.sin(metres / radius) / metresLat, dLong: -4.7 + radius * Math.cos(metres / radius) / metresLon }
    : { dLat: 41.6, dLong: -4.7 + metres / metresLon };
  return (loop ? ['loop'] : ['out', 'back']).map((id, i) => {
    const at = metres => point(i ? (STOPS - 1) * GAP - metres : metres);
    return { id, at, offset: i * (RUN + LAYOVER), shape: Array.from({ length: (STOPS - 1) * 10 + 1 }, (_, k) => at(k * GAP / 10)),
      stops: Array.from({ length: STOPS }, (_, k) => ({ iIdParada: `${id}-${String(loop && k === STOPS - 1 ? 0 : k).padStart(2, '0')}`, ...at(k * GAP) })) };
  });
}

function world(options, rng) {
  const { headway, delay, loop, cancelled, swapped } = options, h = headway * MIN, routes = network(loop), trips = [], journeys = [];
  const fleet = Math.ceil(routes.length * (RUN + LAYOVER) / h), rounds = Math.ceil(SERVICE / h), [mean, sd] = DELAYS[delay] ?? [headway, 0.5];
  const free = Array(fleet).fill(-Infinity), rotation = Array.from({ length: fleet }, () => []);
  const driving = Array.from({ length: fleet }, (_, i) => i); // vehicle of each block
  for (let k = 0; k < rounds; k++) {
    const planned = k % fleet, runs = rng.next() >= cancelled;
    // A swap: two vehicles exchange their blocks from now on, and nobody announces it.
    if (rng.next() < swapped) { const other = (planned + 1) % fleet; [driving[planned], driving[other]] = [driving[other], driving[planned]]; }
    const vehicle = driving[planned];
    for (const route of routes) {
      const start = T0 + k * h + route.offset, id = `${route.id}-${k}`, tripId = idOf(id);
      trips.push({ trip: { iIdExpedicion: id, iIdLineaTrayecto: route.id, dtHora: iso(start), dtHoraLlegada: iso(start + RUN) }, shape: route.shape,
        arrivals: route.stops.map((s, i) => ({ iIdParada: s.iIdParada, iOrden: i, dtHora: iso(start + i * LEG) })) });
      rotation[planned].push({ tripId, start });
      if (!runs) continue;
      let t = Math.max(start + Math.max(-1, mean + sd * rng.normal()) * MIN, free[vehicle] + TURN);
      const pass = [t];
      for (let i = 1; i < STOPS; i++) pass.push(t += Math.max(MIN, LEG + rng.normal() * 15000));
      free[vehicle] = t;
      journeys.push({ id: `op-${journeys.length}`, route, vehicle, pass, truth: tripId, index: k });
    }
  }
  const stops = [...new Map(routes.flatMap(r => r.stops).map(s => [s.iIdParada, s])).values()];
  return { snapshot: { date: DATE, stops, trips }, journeys, rotation, routes, rounds };
}

export function simulate(overrides, seed) {
  const options = { ...BASE, ...overrides }, rng = random(seed * 7919 + options.headway);
  const { snapshot, journeys, rotation, routes, rounds } = world(options, rng);
  // References come from outside this data. A wrong one names the next trip.
  for (const j of journeys) {
    const given = rng.next() < options.coverage, wrong = rng.next() < options.wrong, k = j.index + (j.index + 1 < rounds ? 1 : -1);
    j.reference = given ? wrong ? idOf(`${j.route.id}-${k}`) : j.truth : null;
  }
  const starts = new Map(routes.map(r => [r.id, snapshot.trips.filter(t => t.trip.iIdLineaTrayecto === r.id).map(t => ({ tripId: idOf(t.trip.iIdExpedicion), start: Date.parse(t.trip.dtHora) }))]));
  const place = new Map(rotation.flatMap((list, block) => list.map((trip, at) => [trip.tripId, { block, at }])));
  const tracker = createInferenceTracker(), owners = new Map(), votes = new Map(), seen = new Map(), departed = new Map(), blocks = new Map();
  const results = Object.fromEntries(Object.keys(RULES).map(name => [name, { right: 0, wrong: 0, none: 0, journeysWrong: new Set() }]));
  let observations = 0;

  // What each journey can know from its first reception on. Those first received in
  // the same round have no known order among them, but they all count for the next.
  function meet(j, now, together) {
    const list = starts.get(j.route.id), nth = departed.get(j.route.id) ?? 0;
    const witnessed = now - j.pass[0] < ROUND; // seen in the first round after leaving
    const departure = witnessed ? list.findLast(t => t.start <= now)?.tripId : null;
    if (j.reference) blocks.set(j.vehicle, place.get(j.reference).block);
    // Trips of one vehicle are a whole cycle apart, so its rotation leaves one option.
    const near = blocks.has(j.vehicle) ? rotation[blocks.get(j.vehicle)].filter(t => t.tripId.startsWith(j.route.id + '-') && t.start <= now && now - t.start <= MAX_DELAY + ROUND) : [];
    seen.set(j.id, { departure, order: together === 1 ? list[nth]?.tripId : null, anchored: j.reference, chained: j.reference ?? (near.length === 1 ? near[0].tripId : null) });
  }

  for (let now = T0; now < T0 + SERVICE + 4 * 60 * MIN; now += ROUND) {
    const estimates = [], positions = {}, active = [], fresh = new Map();
    for (const j of journeys) {
      if (now < j.pass[0] || now >= j.pass[STOPS - 4] || options.lost && rng.next() < options.lost) continue;
      const i = j.pass.findLastIndex(t => t <= now), metres = (i + (now - j.pass[i]) / (j.pass[i + 1] - j.pass[i])) * GAP;
      for (let k = i + 1; k <= i + 4; k++) estimates.push({ bReal: true, iIdLineaTrayecto: j.route.id, iIdExpedicionOPR: j.id, iIdParada: j.route.stops[k].iIdParada,
        dtHora: iso(j.pass[k] + rng.normal() * 20000 * Math.sqrt(k - i)), iMetros: Math.max(1, k * GAP - metres + rng.normal() * 20), receivedAt: now });
      (positions[j.route.id] ??= []).push({ sCostado: `bus-${j.vehicle}`, ...j.route.at(metres + rng.normal() * 10) });
      active.push(j);
      if (!seen.has(j.id)) fresh.set(j.route.id, [...(fresh.get(j.route.id) ?? []), j]);
    }
    for (const [route, group] of fresh) {
      for (const j of group) meet(j, now, group.length);
      departed.set(route, (departed.get(route) ?? 0) + group.length);
    }
    const loose = new Map(associate(snapshot, estimates, { margin: 0, diagnostic: true }).map(m => [m.operationalTripId, m]));
    const margin = associate(snapshot, estimates), current = associate(snapshot, estimates);
    matchVehicles(current, positions, snapshot);
    tracker.observe(current, { now, positionReceivedAt: now });
    const confirmed = new Map(current.filter(m => m.inference.status === 'confirmed_in_shadow').map(m => [m.operationalTripId, m.candidates[0].tripId])), guarded = new Map();
    for (const m of margin.filter(m => m.status === 'candidate').sort((a, b) => a.candidates[0].start - b.candidates[0].start)) {
      const first = m.candidates[0], free = c => (owners.get(c.tripId) ?? m.operationalTripId) === m.operationalTripId;
      if (!free(first) || m.candidates.some(c => c.start < first.start && free(c))) continue;
      owners.set(first.tripId, m.operationalTripId); guarded.set(m.operationalTripId, first.tripId);
    }
    for (const j of active) {
      const first = loose.get(j.id)?.candidates[0]?.tripId, vote = votes.get(j.id) ?? { total: 0, by: new Map() };
      votes.set(j.id, vote);
      if (first) { vote.total++; vote.by.set(first, (vote.by.get(first) ?? 0) + 1); }
      const top = [...vote.by].sort((a, b) => b[1] - a[1])[0];
      const links = { nearest: first, current: confirmed.get(j.id), guarded: guarded.get(j.id),
        tracked: vote.total >= 5 && top[1] >= 0.9 * vote.total ? top[0] : null, ...seen.get(j.id) };
      observations++;
      for (const [name, result] of Object.entries(results)) {
        if (!links[name]) result.none++;
        else if (links[name] === j.truth) result.right++;
        else { result.wrong++; result.journeysWrong.add(j.id); }
      }
    }
  }
  return { observations, journeys: seen.size, rules: Object.fromEntries(Object.entries(results).map(([name, r]) => [name, { ...r, journeysWrong: r.journeysWrong.size }])) };
}

export function summarize(overrides, seeds, from = 1) {
  const total = { observations: 0, journeys: 0, rules: Object.fromEntries(Object.keys(RULES).map(name => [name, { right: 0, wrong: 0, none: 0, journeysWrong: 0 }])) };
  for (let seed = from; seed < from + seeds; seed++) {
    const run = simulate(overrides, seed);
    total.observations += run.observations; total.journeys += run.journeys;
    for (const [name, r] of Object.entries(run.rules)) for (const key of Object.keys(r)) total.rules[name][key] += r[key];
  }
  for (const r of Object.values(total.rules)) {
    const links = r.right + r.wrong;
    r.falseLinks = links ? r.wrong / links : null; // among the links made
    r.coverage = total.observations ? links / total.observations : null;
  }
  return total;
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  const option = (name, fallback) => { const i = process.argv.indexOf('--' + name); return i < 0 ? fallback : process.argv[i + 1]; };
  const seeds = Number(option('seeds', 20)), from = Number(option('from', 1)), only = option('only', ''), json = process.argv.includes('--json');
  if (!Number.isInteger(seeds) || seeds < 1 || !Number.isInteger(from) || from < 0) throw Error('--seeds and --from must be whole numbers');
  const percent = x => x === null ? '-' : (100 * x).toFixed(1), names = Object.keys(RULES);
  if (!json) console.log(`Synthetic data. False links among those made % / coverage %. Seeds ${from}-${from + seeds - 1}.\n\n| Scenario | ${names.join(' | ')} | Observations |\n|${'---|'.repeat(names.length + 2)}`);
  for (const { name, ...overrides } of SCENARIOS.filter(s => s.name.includes(only))) {
    const total = summarize(overrides, seeds, from);
    console.log(json ? JSON.stringify({ name, options: { ...BASE, ...overrides }, from, seeds, ...total })
      : `| ${name} | ${names.map(rule => `${percent(total.rules[rule].falseLinks)} / ${percent(total.rules[rule].coverage)}`).join(' | ')} | ${total.observations} |`);
  }
}
