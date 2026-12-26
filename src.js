import {
  classifyTransportFailure,
  markTransientOrigin,
  transientOriginKind,
} from './feeds/transient-origin.mjs';
import http from 'node:http';
import https from 'node:https';
import { SocksProxyAgent } from 'socks-proxy-agent';
import { pathToFileURL, fileURLToPath } from 'node:url';
import { readFile, realpath, stat } from 'node:fs/promises';
import { createReadStream, readFileSync } from 'node:fs';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { createSchedulerSupervisor, schedulerProcessGroup } from './feeds/scheduler-supervisor.mjs';
import { createDemandRT } from './feeds/demand-rt.mjs';
import { features, selection } from './feeds/features.mjs';
import { createOriginBudget } from './feeds/origin-budget.mjs';
import { createLineFeed } from './feeds/line-feed.mjs';
import {
  serveAggregateStatic,
  createAggregateVerifier,
  aggregateSummary,
  configuredIds,
} from './feeds/aggregate-serve.mjs';
import { createCors, matchesEtag } from './feeds/http-caching.mjs';
import { createAggregateRT, publishedInputs } from './feeds/aggregate-rt.mjs';
import { serveStopMetadata } from './feeds/stop-metadata.mjs';

const API_VERSION = JSON.parse(readFileSync(new URL('./package.json', import.meta.url), 'utf8')).version;
const specs = {
  lines: ['topology/lines', [], 'static'],
  routes: ['topology/routes', [], 'static'],
  stops: ['topology/stops', [], 'static'],
  routeStops: ['topology/routestops', [], 'static'],
  operators: ['cartography/operators', [], 'static'],
  provinces: ['cartography/provinces', [], 'static'],
  municipalities: ['cartography/municipalities', [], 'static'],
  version: ['topology/version', [], 'static'],
  geometry: ['cartography/routeCoordinates', ['routeAppId'], 'static'],
  trips: ['timetable/trips', ['organizationAppId', 'routeAppId', 'date'], 'schedule'],
  arrivals: [
    'timetable/theoreticalarrivaltimes',
    ['organizationAppId', 'serviceJourneyAppId', 'date'],
    'schedule',
  ],
  estimations: ['estimations', ['routePointAppId'], 'realtime'],
};
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
// Parameters each known origin route accepts; the compatible API drops the rest.
const routeParameters = new Map(Object.values(specs).map(([route, names]) => [route, names]));
const numeric = (name, fallback) => {
  const v = process.env[name];
  if (v === undefined) return fallback;
  if (!/^\d+$/.test(v) || !Number.isSafeInteger(Number(v))) throw Error(`Invalid ${name}`);
  return Number(v);
};
// Keep the complete body within the same ledger reservation; never follow
// redirects (every origin attempt must be separately budgeted).
export async function directFetch(url, options = {}) {
  const response = await fetch(url, { ...options, redirect: 'manual' });
  const { status, ok, headers } = response;
  if ([401, 403, 429].includes(status) || (status >= 300 && status < 400)) {
    // Preserve status so the ledger sees access denial/rate limit even if the
    // error body is huge, invalid, or the peer closes the stream.
    await response.body?.cancel().catch(() => {});
    return { status, ok, headers, json: async () => ({}) };
  }
  const reader = response.body?.getReader(),
    chunks = [];
  let size = 0;
  try {
    if (reader)
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        size += value.byteLength;
        if (size > 20 * 1024 * 1024) throw Error('Origin response too large');
        chunks.push(Buffer.from(value));
      }
  } catch (error) {
    await reader?.cancel().catch(() => {});
    throw error;
  } finally {
    reader?.releaseLock();
  }
  const body = Buffer.concat(chunks, size);
  return { status, ok, headers, json: async () => JSON.parse(body.toString('utf8')) };
}
export function proxyFetch(proxyUrl) {
  const parsed = new URL(proxyUrl);
  if (!['socks5h:', 'socks5:'].includes(parsed.protocol)) throw new Error('Unsupported proxy protocol');
  const agent = new SocksProxyAgent(parsed);
  return (url, options = {}) =>
    new Promise((resolve, reject) => {
      const target = new URL(url);
      if (target.protocol !== 'https:') return reject(new Error('Origin must use HTTPS'));
      const request = https.request(
        target,
        { method: options.method, headers: options.headers, signal: options.signal, agent },
        (response) => {
          const chunks = [];
          let size = 0;
          if ([401, 403, 429].includes(response.statusCode)) {
            resolve({
              ok: false,
              status: response.statusCode,
              headers: { get: (name) => response.headers[name.toLowerCase()] },
              json: async () => ({}),
            });
            response.on('error', () => {});
            response.destroy();
            return;
          }
          response.on('data', (chunk) => {
            size += chunk.length;
            if (size > 20 * 1024 * 1024) response.destroy(new Error('Origin response too large'));
            else chunks.push(chunk);
          });
          response.on('error', reject);
          response.on('end', () =>
            resolve({
              ok: response.statusCode >= 200 && response.statusCode < 300,
              status: response.statusCode,
              headers: { get: (name) => response.headers[name.toLowerCase()] },
              json: async () => JSON.parse(Buffer.concat(chunks).toString('utf8')),
            }),
          );
        },
      );
      request.on('error', reject);
      if (options.body) request.write(options.body);
      request.end();
    });
}
export function createService({
  getWorkerStatus = () => ({ enabled: features().updates, state: 'not_started', running: false }),
  verifiedLinks,
  baseUrl = process.env.ORIGIN_URL || 'https://jcylits.gmv.com/mobileappgatewayserviceapi/api/',
  fetchFn = process.env.OUTBOUND_PROXY_URL ? proxyFetch(process.env.OUTBOUND_PROXY_URL) : directFetch,
  timeout = numeric('ORIGIN_TIMEOUT_MS', 10000),
  ttl = {
    static: numeric('STATIC_TTL_MS', 3600000),
    schedule: numeric('SCHEDULE_TTL_MS', 300000),
    realtime: numeric('REALTIME_TTL_MS', 15000),
  },
  staleMs = numeric('STALE_MAX_MS', 60000),
  vehicleRetentionMs = numeric('VEHICLE_RETENTION_MS', 90000),
  maxEntries = numeric('CACHE_MAX_ENTRIES', 500),
  negativeTtlMs = numeric('NEGATIVE_TTL_MS', 30000),
  clientMissLimit = numeric('CLIENT_MISS_LIMIT_PER_MINUTE', 0),
  clientAddressHeader = (process.env.CLIENT_ADDRESS_HEADER || '').toLowerCase(),
  now = () => Date.now(),
  readLineManifest = readFile,
  readSnapshotFile = readFile,
  originBudget = createOriginBudget({
    directory: process.env.LINE_DATA_DIR || fileURLToPath(new URL('./data/lines/', import.meta.url)),
  }),
} = {}) {
  const enabled = features();
  const entries = new Map(),
    inflight = new Map(),
    vehicles = new Map(),
    missing = new Map();
  // Optional per-client limit on requests that would reach the origin. Cached
  // reads are never counted. Loopback without a proxy header is the scheduler.
  const clientMisses = new Map();
  let missWindow = -1;
  function admitMiss(req) {
    if (!clientMissLimit) return;
    const forwarded = clientAddressHeader
      ? String(req.headers[clientAddressHeader] || '')
          .split(',')
          .at(-1)
          .trim()
      : '';
    const client = forwarded || req.socket.remoteAddress || 'unknown';
    if (!forwarded && ['127.0.0.1', '::1', '::ffff:127.0.0.1'].includes(client)) return;
    const t = now(),
      window = Math.floor(t / 60000);
    if (window !== missWindow) {
      missWindow = window;
      clientMisses.clear();
    }
    const count = clientMisses.get(client) || 0;
    if (count >= clientMissLimit)
      throw Object.assign(Error('client_rate_limited'), {
        status: 429,
        code: 'client_rate_limited',
        retryAfter: String(Math.max(1, Math.ceil(((window + 1) * 60000 - t) / 1000))),
      });
    clientMisses.delete(client);
    clientMisses.set(client, count + 1);
    if (clientMisses.size > 10000) clientMisses.delete(clientMisses.keys().next().value);
  }
  async function originFetch(url, options, admissionClass) {
    let response;
    try {
      response = await originBudget.fetch(url, options, fetchFn, admissionClass);
    } catch (error) {
      throw markTransientOrigin(error, classifyTransportFailure(error, options?.signal));
    }
    const data =
      response.status === 429
        ? {}
        : response.ok
          ? await response.json()
          : await response.json().catch(() => ({}));
    return { ok: response.ok, status: response.status, headers: response.headers, json: async () => data };
  }

  // rememberMissing keeps an origin 404 for a single resource, so repeating the
  // request does not spend budget. Never use it for batches shared by several IDs.
  async function cached(key, kind, load, { rememberMissing = false } = {}) {
    const absent = missing.get(key);
    if (absent) {
      if (now() < absent.until) throw absent.error;
      missing.delete(key);
    }
    const t = now(),
      old = entries.get(key);
    if (old && t - old.at < ttl[kind]) {
      entries.delete(key);
      entries.set(key, old);
      /* keep recently used entries longest */ return {
        data: old.data,
        meta: { source: 'origin', receivedAt: new Date(old.at).toISOString(), cache: 'fresh' },
      };
    }
    if (!inflight.has(key)) {
      const pending = (async () => {
        try {
          const data = await load();
          const at = now();
          entries.delete(key);
          entries.set(key, { data, at });
          while (entries.size > maxEntries) entries.delete(entries.keys().next().value);
          return {
            data,
            meta: { source: 'origin', receivedAt: new Date(at).toISOString(), cache: 'refreshed' },
          };
        } catch (err) {
          if (rememberMissing && err.status === 404 && negativeTtlMs > 0) {
            missing.set(key, { error: err, until: now() + negativeTtlMs });
            while (missing.size > maxEntries) missing.delete(missing.keys().next().value);
          }
          const prev = entries.get(key);
          if (!err.status && prev && now() - prev.at <= ttl[kind] + staleMs) {
            const meta = {
              source: 'origin',
              receivedAt: new Date(prev.at).toISOString(),
              cache: 'stale',
              warning: 'origin_unavailable',
            };
            const transient = transientOriginKind(err);
            if (transient) Object.defineProperty(meta, 'transientFailure', { value: transient });
            return { data: prev.data, meta };
          }
          throw err;
        }
      })();
      inflight.set(key, pending);
      pending.finally(() => inflight.delete(key)).catch(() => {});
    }
    return inflight.get(key);
  }
  // Cache positions per route while batching misses into one origin request.
  async function positionsFor(routes, deadline, admit) {
    const ids = [...new Set(routes)].sort(),
      t = now();
    const pendingIds = ids.filter((id) => {
      const key = 'position-route:' + id,
        entry = entries.get(key);
      return !inflight.has(key) && (!entry || t - entry.at >= ttl.realtime);
    });
    let batch;
    const results = await Promise.all(
      ids.map((id) =>
        cached('position-route:' + id, 'realtime', async () => {
          if (!batch) {
            admit?.();
            batch = upstream(
              'vehiclestatus/vehiclepositions',
              {},
              pendingIds.length ? pendingIds : ids,
              deadline,
            );
          }
          const data = await batch;
          if (
            !data ||
            typeof data !== 'object' ||
            Array.isArray(data) ||
            (data[id] !== undefined && !Array.isArray(data[id]))
          )
            throw Error('Invalid origin response');
          // Retain internal presence evidence: legacy callers still receive [] for
          // omitted shape keys, but a scoped cache read must not claim verified empty.
          return { rows: data[id] || [], present: Object.hasOwn(data, id) && Array.isArray(data[id]) };
        }),
      ),
    );
    const data = Object.fromEntries(ids.map((id, i) => [id, results[i].data.rows]));
    const receivedAt = results.map((r) => r.meta.receivedAt).sort()[0];
    const stale = results.some((r) => r.meta.cache === 'stale');
    const meta = {
      source: 'origin',
      receivedAt,
      cache: stale ? 'stale' : results.some((r) => r.meta.cache === 'refreshed') ? 'refreshed' : 'fresh',
      ...(stale ? { warning: 'origin_unavailable' } : {}),
    };
    // Non-enumerable internal metadata keeps all legacy/public JSON shapes and
    // the existing conservative aggregate timestamp byte-compatible.
    Object.defineProperty(meta, 'shapeReceipts', {
      value: Object.fromEntries(
        ids.map((id, i) => [
          id,
          {
            present: results[i].data.present,
            receivedAt: results[i].meta.receivedAt,
            cache: results[i].meta.cache,
            transientFailure: results[i].meta.transientFailure,
          },
        ]),
      ),
    });
    return { data, meta };
  }
  async function upstream(path, params, body, deadline, admissionClass) {
    const url = new URL(path, baseUrl.endsWith('/') ? baseUrl : baseUrl + '/');
    for (const [k, v] of Object.entries(params)) url.searchParams.set(k, v);
    const remaining = deadline === undefined ? timeout : Math.min(timeout, Math.ceil(deadline - now()));
    if (!(remaining > 0)) throw markTransientOrigin(Error('demand_expired'), 'queue');
    const response = await originFetch(
      url,
      {
        method: body ? 'POST' : 'GET',
        headers: body ? { 'content-type': 'application/json' } : {},
        body: body ? JSON.stringify(body) : undefined,
        signal: AbortSignal.timeout(remaining),
      },
      admissionClass,
    );
    if (!response.ok) {
      const error = Error(`origin_http_${response.status}`);
      error.status = response.status;
      error.retryAfter = response.headers?.get?.('retry-after');
      throw markTransientOrigin(
        error,
        response.status === 429 || (response.status >= 500 && response.status <= 599) ? 'http' : null,
      );
    }
    return response.json();
  }
  function validate(name, query) {
    const spec = specs[name];
    if (!spec) return null;
    const p = {};
    for (const key of spec[1]) {
      const v = query.get(key);
      if (!v || v.length > 128) throw Error(`Invalid ${key}`);
      if (['routeAppId', 'routePointAppId', 'serviceJourneyAppId'].includes(key) && !uuid.test(v))
        throw Error(`Invalid ${key}`);
      if (key === 'organizationAppId' && !/^[A-Za-z0-9_-]{1,32}$/.test(v)) throw Error(`Invalid ${key}`);
      if (key === 'date') {
        const d = new Date(v + 'T00:00:00Z');
        if (
          !/^\d{4}-\d{2}-\d{2}$/.test(v) ||
          !Number.isFinite(d.getTime()) ||
          d.toISOString().slice(0, 10) !== v
        )
          throw Error('Invalid date');
      }
      p[key] = v;
    }
    return { spec, p };
  }
  const lineFeeds = new Map(),
    pendingLineFeeds = new Map();
  const lineDataDir = process.env.LINE_DATA_DIR || fileURLToPath(new URL('./data/lines/', import.meta.url));
  const verifier = createAggregateVerifier({
    lineDataDir,
    now,
    getRuntimeStatus: () => ({ scheduler: getWorkerStatus(), budget: originBudget.status() }),
  });
  async function getLineFeed(id) {
    if (!uuid.test(id)) throw new Error('invalid_line_id');
    id = id.toLowerCase();
    const directory = await realpath(path.join(lineDataDir, id, 'current'));
    const key = JSON.stringify([id, directory]);
    if (lineFeeds.has(key)) return lineFeeds.get(key);
    if (pendingLineFeeds.has(key)) return pendingLineFeeds.get(key);
    if (pendingLineFeeds.size >= 64) throw Error('line_feed_queue_full');
    const pending = (async () => {
      const manifest = JSON.parse(await readLineManifest(path.join(directory, 'manifest.json'), 'utf8'));
      if (
        manifest.lineId !== id ||
        !Array.isArray(manifest.routeIds) ||
        !manifest.routeIds.length ||
        manifest.routeIds.length > 50 ||
        manifest.routeIds.some((route) => !uuid.test(route))
      )
        throw new Error('invalid_line_manifest');
      const links = verifiedLinks ?? [];
      if (
        !Array.isArray(links) ||
        links.some(
          (link) =>
            !link ||
            !uuid.test(link.routeId || '') ||
            !uuid.test(link.operationalId || '') ||
            typeof link.tripId !== 'string' ||
            !/^([0-9a-f-]{36})@\d{8}$/i.test(link.tripId) ||
            !/^\d{4}-\d{2}-\d{2}$/.test(link.date || '') ||
            typeof link.evidence !== 'string' ||
            !link.evidence.trim(),
        )
      )
        throw Error('invalid_verified_links');
      const minStops = numeric('LINE_MATCH_MIN_STOPS', 2);
      if (minStops < 2) throw Error('invalid_min_stops');
      const inferenceMode = process.env.LINE_INFERENCE_MODE || 'shadow';
      const inferenceOptions = {
        maxScore: numeric('LINE_INFERENCE_MAX_SCORE_SECONDS', 300),
        maxSpread: numeric('LINE_INFERENCE_MAX_SPREAD_SECONDS', 180),
        minMargin: numeric('LINE_INFERENCE_MIN_MARGIN_SECONDS', 180),
        maxPositionError: numeric('LINE_INFERENCE_MAX_DISTANCE_ERROR_METRES', 400),
        minRoundSeconds: numeric('LINE_INFERENCE_MIN_ROUND_SECONDS', 15),
        maxSkewMs: numeric('LINE_INFERENCE_MAX_SKEW_MS', 30000),
      };
      const realtimeSampling = {
        maxStopsPerRoute: numeric('LINE_RT_MAX_STOPS_PER_ROUTE', 4),
        maxStopsTotal: numeric('LINE_RT_MAX_STOPS_TOTAL', 36),
        lookAheadSeconds: numeric('LINE_RT_LOOKAHEAD_SECONDS', 1200),
        lookBehindSeconds: numeric('LINE_RT_LOOKBEHIND_SECONDS', 1200),
      };
      if (
        realtimeSampling.maxStopsPerRoute < 2 ||
        realtimeSampling.maxStopsPerRoute > 50 ||
        realtimeSampling.maxStopsTotal < 2 ||
        realtimeSampling.maxStopsTotal > 256 ||
        realtimeSampling.lookAheadSeconds > 3600 ||
        realtimeSampling.lookBehindSeconds > 3600
      )
        throw Error('invalid_realtime_sampling_limits');
      if (
        inferenceOptions.minRoundSeconds < 15 ||
        inferenceOptions.minMargin < 60 ||
        inferenceOptions.maxScore > 1200 ||
        inferenceOptions.maxSpread > 600 ||
        inferenceOptions.maxPositionError > 800 ||
        inferenceOptions.maxSkewMs > 90000
      )
        throw Error('unsafe_inference_thresholds');
      const feed = createLineFeed({
        cached,
        upstream,
        positionsFor,
        now,
        inferenceMode,
        inferenceOptions,
        routes: manifest.routeIds,
        responseCacheMs: 15000,
        receptionTimestamp: false,
        verifiedLinks: links,
        minStops,
        minSpanSeconds: numeric('LINE_MATCH_MIN_SPAN_SECONDS', 60),
        snapshotDir: directory,
        staticZip: path.join(directory, 'gtfs-static.zip'),
        readSourceFile: readSnapshotFile,
        maxAgeMs: numeric('LINE_REALTIME_MAX_AGE_MS', 90000),
        maxDelay: numeric('LINE_MAX_DELAY_SECONDS', 1200),
        margin: numeric('LINE_MATCH_MARGIN_SECONDS', 180),
        maxSpread: numeric('LINE_MAX_SPREAD_SECONDS', 600),
        distanceTolerance: numeric('LINE_DISTANCE_TOLERANCE_METRES', 800),
        realtimeSampling,
      });
      if (lineFeeds.size >= 64) lineFeeds.delete(lineFeeds.keys().next().value);
      const entry = { feed, directory };
      lineFeeds.set(key, entry);
      return entry;
    })();
    pendingLineFeeds.set(key, pending);
    try {
      return await pending;
    } finally {
      if (pendingLineFeeds.get(key) === pending) pendingLineFeeds.delete(key);
    }
  }
  const answerCors = createCors(process.env.CORS_ALLOW_ORIGIN || '');
  const aggregateRT =
    enabled.rt && enabled.selected && enabled.rtMode === 'periodic'
      ? createAggregateRT({
          getPublishedInputs: () => publishedInputs(lineDataDir, verifier),
          getLineFeed,
          now,
          vpIntervalMs: numeric('LINE_AGGREGATE_VP_INTERVAL_MS', 60000),
          tuIntervalMs: numeric('LINE_AGGREGATE_TU_INTERVAL_MS', 30000),
          vpBatch: numeric('LINE_AGGREGATE_VP_BATCH', 1),
          tuBatch: numeric('LINE_AGGREGATE_TU_BATCH', 1),
          maxAgeMs: Math.min(90000, numeric('LINE_REALTIME_MAX_AGE_MS', 90000)),
          predictionsEnabled: enabled.predictions,
          vpEnabled: enabled.vp,
          tuEnabled: enabled.tu,
          batchedPositionsFor: enabled.batchedVp ? positionsFor : null,
        })
      : null;
  const demandRT =
    enabled.rt && enabled.selected && enabled.rtMode === 'demand'
      ? createDemandRT({
          getPublishedInputs: () => publishedInputs(lineDataDir, verifier),
          getLineFeed,
          now,
          fetchEstimates: (id, deadline, admissionClass) =>
            cached('estimations:' + id, 'realtime', () =>
              upstream('estimations', { routePointAppId: id }, undefined, deadline, admissionClass),
            ),
          fetchPositions: positionsFor,
          getBudgetStatus: () => originBudget.status(),
          token: process.env.LINE_RT_DEMAND_TOKEN || '',
          vpEnabled: enabled.vp,
          predictionsEnabled: enabled.predictions,
          ttlMs: numeric('LINE_RT_DEMAND_TTL_MS', 60000),
          maxAgeMs: Math.min(90000, numeric('LINE_REALTIME_MAX_AGE_MS', 90000)),
          queueExpiryMs: numeric('LINE_RT_DEMAND_QUEUE_EXPIRY_MS', 20000),
          negativeMs: numeric('LINE_RT_DEMAND_NEGATIVE_MS', 30000),
          maxQueue: numeric('LINE_RT_DEMAND_MAX_QUEUE', 128),
          requestRate: numeric('LINE_RT_DEMAND_REQUESTS_PER_MINUTE', 120),
          linkMode: process.env.LINE_DEMAND_LINK_MODE || 'disabled',
        })
      : null;
  const rtService = aggregateRT ?? demandRT;
  const handle = async (req, res) => {
    const respond = (code, data) => {
      res.writeHead(code, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
      res.end(JSON.stringify(data));
    };
    let u;
    try {
      u = new URL(req.url, 'http://localhost');
    } catch {
      return respond(400, { error: 'invalid_url' });
    }
    if (u.pathname.startsWith('/v1/')) u.pathname = u.pathname.slice(3);
    const compatible = new Map([
      ['topology/lines', 'static'],
      ['topology/routes', 'static'],
      ['topology/stops', 'static'],
      ['topology/routestops', 'static'],
      ['topology/version', 'static'],
      ['cartography/operators', 'static'],
      ['cartography/provinces', 'static'],
      ['cartography/municipalities', 'static'],
      ['cartography/coordinates', 'static'],
      ['cartography/routeCoordinates', 'static'],
      ['timetable/routes', 'schedule'],
      ['timetable/trips', 'schedule'],
      ['timetable/theoreticalarrivaltimes', 'schedule'],
      ['estimations', 'realtime'],
      ['time/zeroTime', 'static'],
      ['vehiclestatus/vehiclepositions', 'realtime'],
      ['incident', 'realtime'],
    ]);
    if (answerCors(req, res)) return;
    const prefix = '/mobileappgatewayserviceapi/api/';
    if (u.pathname.startsWith(prefix)) {
      const path = u.pathname.slice(prefix.length),
        kind = compatible.get(path);
      if (!kind) return respond(404, { error: 'not_found' });
      const expected = ['incident', 'vehiclestatus/vehiclepositions'].includes(path) ? 'POST' : 'GET';
      if (req.method !== expected) return respond(405, { error: 'method_not_allowed' });
      if (u.search.length > 4096) return respond(400, { error: 'query_too_large' });
      const accepted = routeParameters.get(path);
      if (accepted) {
        const kept = new URLSearchParams();
        for (const name of accepted) {
          const value = u.searchParams.get(name);
          if (value !== null) kept.set(name, value);
        }
        u.search = kept.toString();
      }
      let body = '';
      try {
        for await (const chunk of req) {
          body += chunk;
          if (Buffer.byteLength(body) > 65536) return respond(413, { error: 'body_too_large' });
        }
        if (expected === 'POST') JSON.parse(body);
      } catch {
        return respond(400, { error: 'invalid_json' });
      }
      const key =
        path === 'estimations' &&
        expected === 'GET' &&
        [...u.searchParams].length === 1 &&
        uuid.test(u.searchParams.get('routePointAppId') || '')
          ? 'estimations:' + u.searchParams.get('routePointAppId')
          : JSON.stringify([expected, path, u.search, body]);
      try {
        const result = await cached(
          key,
          kind,
          async () => {
            admitMiss(req);
            const url = new URL(path, baseUrl.endsWith('/') ? baseUrl : baseUrl + '/');
            url.search = u.search;
            const response = await originFetch(url, {
              method: expected,
              headers: expected === 'POST' ? { 'content-type': 'application/json' } : {},
              body: expected === 'POST' ? body : undefined,
              signal: AbortSignal.timeout(timeout),
            });
            const data = await response.json();
            if (!response.ok) {
              const err = Error('origin_http_error');
              err.status = response.status;
              err.data = data;
              err.retryAfter = response.headers?.get?.('retry-after');
              throw err;
            }
            return data;
          },
          { rememberMissing: true },
        );
        res.setHeader('X-Cache-Status', result.meta.cache);
        res.setHeader('X-Received-At', result.meta.receivedAt);
        return respond(200, result.data);
      } catch (e) {
        if (e.status === 429 && e.code?.startsWith('origin_static_')) {
          res.setHeader('X-Origin-Admission', 'static_wait');
          if (e.retryAfter) res.setHeader('Retry-After', e.retryAfter);
          return respond(429, { error: e.code, retryAt: e.resetAt });
        }
        if (e.code === 'origin_circuit_open') {
          res.setHeader('X-Origin-Budget', 'cooldown');
          res.setHeader('X-Origin-Reset', e.resetAt);
          return respond(503, { error: e.code });
        }
        if (e.status === 429 && e.retryAfter) res.setHeader('Retry-After', e.retryAfter);
        if (
          e.code?.startsWith('origin_') &&
          e.status === 503 &&
          e.code !== 'origin_budget_exhausted' &&
          e.code !== 'origin_access_blocked'
        ) {
          res.setHeader('X-Origin-Budget', 'unavailable');
          return respond(503, { error: e.code });
        }
        if (e.code === 'origin_access_blocked') {
          return respond(403, { error: e.code });
        }
        if (e.code === 'origin_budget_exhausted') {
          res.setHeader('X-Origin-Budget', 'exhausted');
          res.setHeader('X-Origin-Reset', e.resetAt);
          return respond(503, { error: e.code, resetAt: e.resetAt });
        }
        if (e.status)
          return respond(
            e.status,
            e.data || {
              error: e.code || e.message,
              ...(e.code === 'origin_rate_limited' && e.resetAt ? { retryAt: e.resetAt } : {}),
            },
          );
        return respond(502, { error: 'origin_unavailable' });
      }
    }
    // Preserve the generic line-feed URL used by existing clients.
    if (u.pathname.startsWith('/experimental/lines/'))
      u.pathname = u.pathname.replace('/experimental/lines/', '/gtfs/lines/');
    if (u.pathname === '/realtime/interest') {
      if (!demandRT) return respond(404, { error: 'realtime_demand_disabled' });
      return demandRT.serveInterest(req, res, respond);
    }
    if (
      u.pathname === '/gtfs/aggregate/linked-trip-updates' ||
      u.pathname === '/gtfs/aggregate/linked-vehicle-positions'
    ) {
      if (!demandRT) return respond(404, { error: 'linked_realtime_disabled' });
      return demandRT.serveLinked(req, res, u.pathname.split('/').at(-1).replace('linked-', ''), respond);
    }
    if (
      u.pathname === '/gtfs/aggregate/trip-updates' ||
      u.pathname === '/gtfs/aggregate/vehicle-positions' ||
      u.pathname === '/gtfs/aggregate/stop-predictions'
    ) {
      if (!rtService) return respond(404, { error: 'aggregate_realtime_disabled' });
      return rtService.serve(req, res, u.pathname.split('/').at(-1), respond);
    }
    if (u.pathname === '/gtfs/aggregate/stop-metadata') {
      return serveStopMetadata(req, res, {
        query: u.searchParams,
        respond,
        verifier,
        enabled: enabled.aggregate,
      });
    }
    if (u.pathname === '/gtfs/aggregate/status' || u.pathname === '/gtfs/aggregate/gtfs-static.zip') {
      return serveAggregateStatic(req, res, u.pathname, { lineDataDir, respond, verifier });
    }
    if (u.pathname === '/ready') {
      if (req.method !== 'GET') return respond(405, { error: 'method_not_allowed' });
      const local = { liveness: 'ok' },
        scheduler = getWorkerStatus(),
        budget = originBudget.status();
      const realtime = { enabled: !!rtService };
      if (!enabled.aggregate)
        return respond(503, {
          local,
          scheduler,
          budget,
          realtime,
          static: { enabled: false, operational: false, reason: 'aggregate_disabled' },
        });
      try {
        const v = await verifier.current();
        if (rtService && v.operational) Object.assign(realtime, rtService.status(v.generationId));
        let progress = null;
        try {
          const states = JSON.parse(await readFile(path.join(lineDataDir, '.scheduler-status.json'), 'utf8'));
          const dates = Object.values(states)
            .map((x) => Date.parse(x.updatedAt))
            .filter(Number.isFinite);
          if (dates.length) progress = new Date(Math.max(...dates)).toISOString();
        } catch {}
        return respond(v.operational ? 200 : 503, {
          local,
          scheduler: { ...scheduler, lastPassAt: progress },
          budget,
          realtime,
          static: {
            ...aggregateSummary(v),
            reason: v.operational
              ? null
              : v.status === 'not_yet_valid'
                ? 'coverage_not_started'
                : 'coverage_expired',
          },
        });
      } catch {
        return respond(503, {
          local,
          scheduler,
          budget,
          realtime,
          static: { enabled: true, operational: false, verified: false, reason: 'aggregate_unavailable' },
        });
      }
    }
    if (u.pathname === '/gtfs/status') {
      if (req.method !== 'GET') return respond(405, { error: 'method_not_allowed' });
      try {
        const optional = async (name) => {
          try {
            return JSON.parse(await readFile(path.join(lineDataDir, name), 'utf8'));
          } catch (error) {
            if (error.code === 'ENOENT') return null;
            throw error;
          }
        };
        const [lines, coverage, cooldown, blocked, selectionState, edfProgress] = await Promise.all([
          optional('.scheduler-status.json'),
          optional('.coverage.json'),
          optional('.origin-cooldown.json'),
          optional('.origin-blocked.json'),
          optional('.selection-status.json'),
          optional('.static-edf-status.json'),
        ]);
        const today = new Intl.DateTimeFormat('sv-SE', {
          timeZone: 'Europe/Madrid',
          year: 'numeric',
          month: '2-digit',
          day: '2-digit',
        }).format(new Date(now()));
        let chosen = null,
          invalidSelection = false;
        try {
          chosen = selection();
        } catch {
          invalidSelection = true;
        }
        let ids = null;
        try {
          ids = await configuredIds();
        } catch {}
        const allowed = new Set(ids || []),
          known = Array.isArray(coverage) ? coverage.filter((x) => allowed.has(x.lineId)) : [];
        const currentLines = Object.fromEntries(
          Object.entries(lines || {}).filter(([id]) => allowed.has(id)),
        );
        const currentSelection =
          !invalidSelection &&
          chosen !== null &&
          JSON.stringify(selectionState?.selection) === JSON.stringify(chosen)
            ? selectionState
            : null;
        const updated = Object.values(currentLines).filter(
          (x) => x?.date === today && x?.status === 'published',
        ).length;
        const ready = known.filter(
          (x) => x.dateFrom <= today && x.dateTo >= today && !x.missingDates?.includes(today),
        ).length;
        const expired = known.filter((x) => x.dateTo && x.dateTo < today).length;
        const expected =
          ids?.length ??
          (Array.isArray(chosen) ? chosen.length : chosen === 'all' || invalidSelection ? null : 0);
        return respond(200, {
          version: API_VERSION,
          schedulerEnabled: enabled.updates,
          lines: currentLines,
          coverage: known,
          progress: {
            expected,
            ready,
            expired,
            unknown: expected === null ? null : Math.max(0, expected - ready - expired),
            updatedToday: updated,
            remainingToday: expected === null ? null : Math.max(0, expected - updated),
          },
          cooldownUntil: cooldown?.until || null,
          accessBlocked: Boolean(blocked) || originBudget.status().blocked,
          selection: currentSelection,
          selectionInvalid: invalidSelection,
          ...(process.env.LINE_STATIC_EDF_ENABLED === 'true' && edfProgress ? { edfProgress } : {}),
          originBudget: originBudget.status(),
        });
      } catch {
        return respond(503, { error: 'status_unavailable' });
      }
    }
    if (u.pathname.startsWith('/gtfs/lines/')) {
      if (req.method !== 'GET') return respond(405, { error: 'method_not_allowed' });
      const match = u.pathname.match(
        /^\/gtfs\/lines\/([0-9a-f-]+)\/(gtfs-static\.zip|trip-updates|vehicle-positions|diagnostics)$/i,
      );
      if (!match) return respond(404, { error: 'not_found' });
      try {
        if (enabled.rtMode === 'demand' && match[2] !== 'gtfs-static.zip') {
          if (!demandRT) return respond(404, { error: 'realtime_demand_disabled' });
          if (match[2] === 'diagnostics') return respond(200, demandRT.status());
          return demandRT.serve(req, res, match[2], respond, match[1]);
        }
        const { feed, directory } = await getLineFeed(match[1]);
        if (match[2] !== 'gtfs-static.zip') return feed.serve(req, res, match[2]);
        const file = path.join(directory, 'gtfs-static.zip');
        const info = await stat(file);
        // Published generations are immutable, so directory and file identify the bytes.
        const etag = `"${path.basename(directory)}-${info.size}-${Math.trunc(info.mtimeMs)}"`;
        const headers = { etag, 'cache-control': 'no-cache' };
        if (matchesEtag(req.headers['if-none-match'], etag)) {
          res.writeHead(304, headers);
          return res.end();
        }
        res.writeHead(200, { ...headers, 'content-type': 'application/zip', 'content-length': info.size });
        const stream = createReadStream(file);
        stream.on('error', () => res.destroy());
        res.on('close', () => stream.destroy());
        return stream.pipe(res);
      } catch (error) {
        return respond(error.code === 'ENOENT' ? 404 : 503, { error: 'line_unavailable' });
      }
    }
    if (req.method !== 'GET') return respond(405, { error: 'method_not_allowed' });
    if (u.pathname === '/health') return respond(200, { status: 'ok', version: API_VERSION });
    const name = u.pathname.split('/').filter(Boolean).join('/');
    try {
      if (name === 'positions') {
        const ids = (u.searchParams.get('routeIds') || '').split(',').filter(Boolean);
        if (ids.length === 0 || ids.length > 50 || ids.some((x) => !uuid.test(x)))
          return respond(400, { error: 'Invalid routeIds' });
        const sorted = [...new Set(ids)].sort();
        const result = await positionsFor(sorted, undefined, () => admitMiss(req));
        const observedAt = Date.parse(result.meta.receivedAt),
          present = new Set();
        if (!result.data || typeof result.data !== 'object' || Array.isArray(result.data))
          throw Error('Invalid origin response');
        for (const route of sorted) {
          const list = result.data[route] || [];
          if (!Array.isArray(list)) throw Error('Invalid origin response');
          for (const vehicle of list) {
            if (
              !vehicle ||
              !vehicle.sCostado ||
              !Number.isFinite(vehicle.dLat) ||
              !Number.isFinite(vehicle.dLong)
            )
              continue;
            const key = String(vehicle.sCostado);
            present.add(key);
            const old = vehicles.get(key);
            if (!old || observedAt >= old.lastSeen) {
              vehicles.delete(key);
              vehicles.set(key, { route, vehicle, lastSeen: observedAt });
            }
          }
        }
        for (const [key, value] of vehicles)
          if (now() - value.lastSeen > vehicleRetentionMs) vehicles.delete(key);
        while (vehicles.size > maxEntries) vehicles.delete(vehicles.keys().next().value);
        const selected = {},
          observations = {};
        for (const [key, value] of vehicles) {
          if (!sorted.includes(value.route)) continue;
          (selected[value.route] ??= []).push(value.vehicle);
          observations[key] = {
            lastReceivedAt: new Date(value.lastSeen).toISOString(),
            confirmedInResponse: present.has(key) && result.meta.cache !== 'stale',
          };
        }
        return respond(200, {
          data: selected,
          meta: {
            ...result.meta,
            positionMeasuredAt: null,
            coverage: 'unknown',
            filter: 'local',
            vehicles: observations,
          },
        });
      }
      const checked = validate(name, u.searchParams);
      if (!checked) return respond(404, { error: 'not_found' });
      const { spec, p } = checked;
      const result = await cached(
        name === 'estimations' ? 'estimations:' + p.routePointAppId : name + ':' + JSON.stringify(p),
        spec[2],
        () => {
          admitMiss(req);
          return upstream(spec[0], p);
        },
        { rememberMissing: true },
      );
      return respond(200, result);
    } catch (e) {
      if (e.message.startsWith('Invalid ')) return respond(400, { error: e.message });
      if (e.code === 'client_rate_limited') {
        res.setHeader('Retry-After', e.retryAfter);
        return respond(429, { error: e.code });
      }
      console.error('Origin request failed:', e.message);
      if (e.code === 'origin_circuit_open') {
        res.setHeader('X-Origin-Budget', 'cooldown');
        res.setHeader('X-Origin-Reset', e.resetAt);
        return respond(503, { error: e.code });
      }
      if (
        e.code?.startsWith('origin_') &&
        e.status === 503 &&
        e.code !== 'origin_budget_exhausted' &&
        e.code !== 'origin_access_blocked'
      ) {
        res.setHeader('X-Origin-Budget', 'unavailable');
        return respond(503, { error: e.code });
      }
      if (e.code === 'origin_access_blocked') return respond(403, { error: e.code });
      if (e.code === 'origin_budget_exhausted') {
        res.setHeader('X-Origin-Budget', 'exhausted');
        res.setHeader('X-Origin-Reset', e.resetAt);
        return respond(503, { error: e.code, resetAt: e.resetAt });
      }
      if (e.status === 401 || e.status === 403) return respond(e.status, { error: 'origin_access_rejected' });
      if (e.status === 429 && e.code?.startsWith('origin_static_')) {
        res.setHeader('X-Origin-Admission', 'static_wait');
        if (e.retryAfter) res.setHeader('Retry-After', e.retryAfter);
        return respond(429, { error: e.code, retryAt: e.resetAt });
      }
      if (e.status === 429) {
        if (e.retryAfter) res.setHeader('Retry-After', e.retryAfter);
        return respond(429, {
          error: 'origin_rate_limited',
          ...(e.code === 'origin_rate_limited' && e.resetAt ? { retryAt: e.resetAt } : {}),
        });
      }
      return respond(502, { error: 'origin_unavailable' });
    }
  };
  // An unexpected failure ends one request, never the process.
  const server = http.createServer((req, res) => {
    handle(req, res).catch((error) => {
      console.error('Request failed:', error.message);
      if (res.headersSent) return res.destroy();
      res.writeHead(500, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
      res.end(JSON.stringify({ error: 'internal_error' }));
    });
  });
  server.on('listening', () => {
    originBudget.start?.().catch(() => {});
  });
  server.on('close', () => originBudget.close());
  if (aggregateRT) {
    server.on('listening', () => aggregateRT.start());
    server.on('close', () => aggregateRT.stop());
  }
  if (demandRT) server.on('close', () => demandRT.stop());
  return server;
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const port = numeric('PORT', 3102);
  const supervisor = createSchedulerSupervisor({
    enabled: features().updates,
    group: schedulerProcessGroup,
    spawn: () =>
      spawn(
        'python3',
        [
          fileURLToPath(
            new URL(
              process.env.LINE_STATIC_EDF_ENABLED === 'true'
                ? './feeds/static-deadline-scheduler.py'
                : './feeds/line-scheduler.py',
              import.meta.url,
            ),
          ),
        ],
        {
          detached: true,
          stdio: 'inherit',
          env: {
            ...process.env,
            LINE_AGGREGATE_ENABLED: String(features().aggregate),
            LINE_SOURCE_URL: process.env.LINE_SOURCE_URL || `http://127.0.0.1:${port}`,
          },
        },
      ),
  });
  const server = createService({ getWorkerStatus: supervisor.status });
  server.listen(port, process.env.HOST || '0.0.0.0', () => {
    console.log(`Listening on ${port}`);
    supervisor.start();
  });
  let closing = false;
  async function shutdown() {
    if (closing) return;
    closing = true;
    const deadline = setTimeout(() => process.exit(1), 25000);
    deadline.unref();
    const closed = new Promise((resolve) => server.close(resolve));
    await Promise.all([supervisor.stop(), closed]);
    clearTimeout(deadline);
  }
  process.once('SIGTERM', shutdown);
  process.once('SIGINT', shutdown);
  process.on('exit', () => {
    supervisor.stop();
  });
}
