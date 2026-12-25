#!/usr/bin/env python3
"""Generate one line's full available static feed and matching realtime snapshots."""
import argparse
import concurrent.futures
import csv
import datetime as dt
import fcntl
import importlib.util
import io
from email.utils import parsedate_to_datetime
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import subprocess
import time
import threading
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zipfile
import template_patterns as patterns
import journey_patterns as journeys
from collections import Counter

ROOT = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('exporter', ROOT / 'exportar.py')
exporter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(exporter)


class BudgetExhausted(RuntimeError):
    pass


class OriginRejected(RuntimeError):
    pass


class RateLimited(RuntimeError):
    def __init__(self, delay):
        self.delay = delay
        super().__init__('Origin rate limited')


request_lock = threading.Lock()
request_count = 0
next_request = 0.0


def get(base, endpoint, params=None, receipt=False, proof=False):
    global request_count, next_request
    url = base.rstrip('/') + '/' + endpoint
    if params:
        url += '?' + urllib.parse.urlencode(params)
    interval = int(os.environ.get('LINE_REQUEST_INTERVAL_MS', '100')) / 1000
    if interval < 0:
        raise ValueError('Invalid request interval')
    last = None
    for attempt in range(3):
        with request_lock:
            request_count += 1
            if request_count > int(os.environ.get('LINE_MAX_REQUESTS', '20000')):
                raise RuntimeError('Generation request limit exceeded')
            time.sleep(max(0, next_request - time.monotonic()))
            next_request = time.monotonic() + interval
        try:
            with urllib.request.urlopen(url, timeout=30) as response:
                value = json.load(response)
                if not isinstance(value, dict) or 'data' not in value:
                    raise ValueError(f'Unexpected response for {endpoint}')
                if value.get('meta', {}).get('cache') == 'stale':
                    raise ValueError(f'Stale source response for {endpoint}')
                if receipt:
                    try:
                        observed_at = patterns.instant(value.get('meta', {}).get('receivedAt', '')).timestamp()
                        if observed_at > time.time():
                            observed_at = None
                    except (ValueError, TypeError, AttributeError):
                        observed_at = None
                    return (value['data'], observed_at, value.get('meta', {}).get('cache')) if proof else (value['data'], observed_at)
                return value['data']
        except (OSError, ValueError, urllib.error.URLError) as exc:
            last = exc
            if isinstance(exc, urllib.error.HTTPError) and exc.code == 503 and exc.headers.get('X-Origin-Budget') == 'cooldown':
                reset = dt.datetime.fromisoformat(exc.headers['X-Origin-Reset'].replace('Z', '+00:00')).timestamp()
                raise RateLimited(max(1, int(reset-time.time())+1)) from exc
            if isinstance(exc, urllib.error.HTTPError) and exc.code == 503 and exc.headers.get('X-Origin-Budget') == 'unavailable':
                raise OriginRejected('Origin budget unavailable; operator review required') from exc
            if isinstance(exc, urllib.error.HTTPError) and exc.code == 503 and exc.headers.get('X-Origin-Budget') == 'exhausted':
                raise BudgetExhausted(exc.headers.get('X-Origin-Reset')) from exc
            if isinstance(exc, urllib.error.HTTPError) and exc.code == 429:
                delay = exc.headers.get('Retry-After', '1800')
                try:
                    seconds = int(delay) if delay.isdigit() else int(parsedate_to_datetime(delay).timestamp()-time.time())
                except (ValueError, TypeError, OverflowError):
                    seconds = 1800
                raise RateLimited(max(1, seconds)) from exc
            if isinstance(exc, urllib.error.HTTPError) and 400 <= exc.code < 500:
                if exc.code in (401, 403):
                    raise OriginRejected(f'Origin access rejected: HTTP {exc.code}') from exc
                raise RuntimeError(f'Origin rejected {endpoint}: HTTP {exc.code}') from exc
            if attempt < 2:
                time.sleep(2 ** attempt)
    raise RuntimeError(f'Unable to fetch {endpoint}: {last}')


def topology(base, endpoint, cache_dir):
    """Share successful topology responses across sequential line generations."""
    import hashlib
    directory = Path(cache_dir)
    directory.mkdir(parents=True, exist_ok=True)
    key = hashlib.sha256((base + '/' + endpoint).encode()).hexdigest()
    target = directory / (key + '.json')
    ttl = int(os.environ.get('LINE_TOPOLOGY_CACHE_SECONDS', '3600'))
    if ttl < 0:
        raise ValueError('Invalid topology cache TTL')
    with open(directory / (key + '.lock'), 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if target.exists() and time.time() - target.stat().st_mtime < ttl:
            try:
                return json.loads(target.read_text(encoding='utf8'))
            except ValueError:
                pass
        value = get(base, endpoint)
        if not isinstance(value, list):
            raise ValueError(f'Invalid topology: {endpoint}')
        temporary = target.with_suffix('.tmp')
        temporary.write_text(json.dumps(value, ensure_ascii=False), encoding='utf8')
        os.replace(temporary, target)
        return value



def exact_seed(previous, manifest, date, line, operator, operator_id, route_ids,
               geometry, stop_lookup, now, reuse_seconds):
    """Return reusable, individually evidenced exact arrivals for this service date.

    Legacy exact snapshots carry a date-level receipt timestamp and actual source
    geometry/stops/trips. Never infer receipt time from filesystem mtime or a new
    generation. Validate each trip when matching the newly fetched official list.
    """
    if (manifest.get('lineId') != line['iIdLinea'] or manifest.get('operatorId') != operator_id
            or set(manifest.get('routeIds', [])) != set(route_ids)
            or manifest.get('templateModelHash') is not None
            or any(manifest.get('templateInferred', {}).get(date, {}).values())):
        return {}
    try:
        snapshot = json.loads((previous / (date + '.json')).read_text(encoding='utf8'))
        if snapshot.get('date') != date or snapshot.get('line') != line or snapshot.get('operator') != operator:
            return {}
        old_stops = {stop['iIdParada']: stop for stop in snapshot['stops']}
        if len(old_stops) != len(snapshot['stops']):
            return {}
        old_shapes, conflicts, entries = {}, set(), {}
        for entry in snapshot['trips']:
            trip = entry['trip']
            route = trip['iIdLineaTrayecto']
            tid = trip['iIdExpedicion']
            if tid in entries:
                return {}
            entries[tid] = entry
            if entry.get('shape'):
                if route in old_shapes and old_shapes[route] != entry['shape']:
                    conflicts.add(route)
                old_shapes[route] = entry['shape']
        valid = {}
        timestamps = manifest.get('arrivalFetchedAt')
        per_trip = timestamps.get(date, {}) if isinstance(timestamps, dict) else None
        date_at = manifest.get('fetchedAt', {}).get(date)
        for tid, entry in entries.items():
            route = entry['trip']['iIdLineaTrayecto']
            # New manifests must prove each reused arrival age separately. Exact
            # legacy manifests may use the genuine date-level receipt evidence.
            if tid in manifest.get('crossDateEvidence', {}).get(date, {}):
                continue
            if manifest.get('crossDatePatterns') and per_trip is None:
                continue
            at = per_trip.get(tid) if per_trip is not None else date_at
            if type(at) not in (int, float) or not 0 <= now - at < reuse_seconds:
                continue
            if route in conflicts or not old_shapes.get(route) or old_shapes[route] != geometry.get(route):
                continue
            arrivals = entry.get('arrivals')
            if not isinstance(arrivals, list) or not arrivals:
                continue
            try:
                orders = [a['iOrden'] for a in arrivals]
                if any(type(n) is not int or n < 0 for n in orders) or len(orders) != len(set(orders)):
                    continue
                if any(a['iIdParada'] not in old_stops or old_stops[a['iIdParada']] != stop_lookup.get(a['iIdParada'])
                       for a in arrivals):
                    continue
                for arrival in arrivals:
                    patterns.instant(arrival['dtHora'])
            except (TypeError, KeyError, ValueError):
                continue
            valid[tid] = (entry, at)
        return valid
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        # A legacy seed is an optimization, not a dependency. An unknown or
        # damaged seed is re-read exactly and never silently trusted.
        return {}



def list_seed(previous, manifest, date, line, operator, operator_id, route_ids,
              geometry, stop_lookup, fingerprint, now, reuse_seconds):
    """Previous exact per-route list evidence, independently aged from arrivals."""
    try:
        if (manifest.get('lineId') != line['iIdLinea'] or manifest.get('operatorId') != operator_id
                or set(manifest.get('routeIds', [])) != set(route_ids)
                or manifest.get('templateModelHash') is not None
                or any(manifest.get('templateInferred', {}).get(date, {}).values())):
            return {}
        prior_fp = manifest.get('sourceFingerprint')
        if prior_fp is not None and prior_fp != fingerprint:
            return {}
        snapshot = json.loads((previous / (date + '.json')).read_text(encoding='utf8'))
        if snapshot.get('date') != date or snapshot.get('line') != line or snapshot.get('operator') != operator:
            return {}
        count = next((x['trips'] for x in manifest.get('counts', []) if x['date'] == date), None)
        if count != len(snapshot['trips']):
            return {}
        old_stops = {s['iIdParada']: s for s in snapshot['stops']}
        grouped = {r: [] for r in route_ids}
        shapes, conflicts, invalid, ids = {}, set(), set(), set()
        for entry in snapshot['trips']:
            trip = entry['trip']; route = trip['iIdLineaTrayecto']; tid = trip['iIdExpedicion']
            if route not in grouped or tid in ids:
                return {}
            ids.add(tid); grouped[route].append(trip)
            if entry.get('shape'):
                if route in shapes and shapes[route] != entry['shape']:
                    conflicts.add(route)
                shapes[route] = entry['shape']
            arrivals = entry.get('arrivals')
            if not isinstance(arrivals, list) or not arrivals or any(a['iIdParada'] not in old_stops or
                    old_stops[a['iIdParada']] != stop_lookup.get(a['iIdParada']) for a in arrivals):
                invalid.add(route)
        timestamps = manifest.get('listFetchedAt')
        receipts = timestamps.get(date, {}) if isinstance(timestamps, dict) else None
        result = {}
        for route, items in grouped.items():
            if (route in invalid or route in conflicts or (items and shapes.get(route) != geometry.get(route))
                    or (not items and prior_fp is None)):
                continue
            # A legacy exact manifest's documented dated fetch is older than or
            # equal to the detail acquisition completion; do not renew it.
            at = receipts.get(route) if receipts is not None else manifest.get('fetchedAt', {}).get(date)
            fresh = type(at) in (int, float) and 0 <= now - at < reuse_seconds
            result[route] = {'items':items, 'at':at, 'fresh':fresh}
        return result
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return {}


def same_list(a, b):
    return sorted(a, key=lambda x: x['iIdExpedicion']) == sorted(b, key=lambda x: x['iIdExpedicion'])


def same_journey(previous_trip, current_trip):
    # Full source record equivalence includes ID, route, template and start/end
    # times; retaining other metadata differences is deliberately conservative.
    return previous_trip == current_trip


def generate(args):
    line_id = str(uuid.UUID(args.line))
    first = dt.date.fromisoformat(args.start_date) if args.start_date else dt.datetime.now(dt.timezone.utc).astimezone(__import__('zoneinfo').ZoneInfo('Europe/Madrid')).date()
    if args.days < 1 or args.days > 31:
        raise ValueError('days must be between 1 and 31')
    cache_dir = os.environ.get('LINE_SOURCE_CACHE_DIR', str(Path(args.output) / '.source-cache'))
    lines, routes, stops, operators = [topology(args.base_url, endpoint, cache_dir)
                                      for endpoint in ('lines', 'routes', 'stops', 'operators')]
    line = next((x for x in lines if x.get('iIdLinea') == line_id), None)
    if not line:
        raise ValueError('line not found')
    line = dict(line)
    if args.short_name:
        line['sCodigoPublico'] = args.short_name
    operator_id = args.operator or line.get('iIdFlota')
    if args.operator and args.operator not in (line.get('ltIdOperador') or [line.get('iIdFlota')]):
        raise ValueError('Configured operator does not belong to line')
    operator = next((x for x in operators if x.get('iIdOperator') == operator_id), None)
    if not operator:
        raise ValueError('operator not found; supply --operator')
    route_list = [x for x in routes if x.get('iIdLinea') == line_id]
    if not route_list or len(route_list) > 50:
        raise ValueError('line must have 1–50 routes')
    route_ids = [str(uuid.UUID(x['iIdLineaTrayecto'])) for x in route_list]
    if len(set(route_ids)) != len(route_ids):
        raise ValueError('duplicate route IDs')
    route_lookup = {r['iIdLineaTrayecto']: r for r in route_list}
    stop_lookup = {s['iIdParada']: s for s in stops}
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
        geometry = dict(zip(route_ids, pool.map(lambda r: get(args.base_url, 'geometry', {'routeAppId': r}), route_ids)))
    destination = Path(args.output) / line_id
    generations = destination / 'generations'
    generations.mkdir(parents=True, exist_ok=True)
    generation_id = dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8]
    stage = generations / ('.' + generation_id)
    final = generations / generation_id
    stage.mkdir()
    # Line-relevant metadata only. Every reused trip separately checks the actual
    # stops it uses and its old geometry against today's source.
    fingerprint = hashlib.sha256(json.dumps(
        [line, operator, sorted(route_list, key=lambda r: r['iIdLineaTrayecto']), geometry],
        sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()
    refresh_days = int(os.environ.get('LINE_REFRESH_INTERVAL_DAYS', '7'))
    if not 1 <= refresh_days <= 31:
        raise ValueError('Invalid refresh interval')
    all_tables = {}
    counts = []
    optimization = Counter()
    inferred_by_date = {}
    generated_dates = set()
    static_mode = os.environ.get('LINE_STATIC_MODE')
    if static_mode is not None and static_mode not in ('incremental', 'exact', 'template'):
        raise ValueError('Invalid static mode')
    mode = ('validated' if static_mode == 'template' else 'exact') if static_mode else os.environ.get('LINE_TEMPLATE_MODE', 'exact')
    if mode not in ('exact', 'validated'):
        raise ValueError('Invalid template mode')
    model, model_hash = {}, None
    if mode == 'validated':
        model_path = os.environ.get('LINE_TEMPLATE_MODEL')
        if not model_path:
            raise ValueError('Validated mode requires LINE_TEMPLATE_MODEL')
        raw = Path(model_path).read_bytes()
        document = json.loads(raw)
        if document.get('version') != patterns.VERSION or not isinstance(document.get('groups'), dict):
            raise ValueError('Invalid template model')
        model, model_hash = document['groups'], hashlib.sha256(raw).hexdigest()
    quarantine = set()
    fetched_at = {}
    arrival_fetched_at = {}
    list_fetched_at = {}
    incremental_metrics = Counter()
    previous = destination / 'current'
    previous_manifest = {}
    if previous.exists():
        previous_manifest = json.loads((previous / 'manifest.json').read_text(encoding='utf8'))
    reuse_seconds = int(os.environ.get('LINE_SNAPSHOT_REUSE_SECONDS', str(refresh_days * 86400)))
    if reuse_seconds < 0:
        raise ValueError('Invalid snapshot reuse TTL')
    list_mode = os.environ.get('LINE_LIST_REFRESH_MODE', 'rolling')
    if list_mode not in ('all', 'rolling'):
        raise ValueError('Invalid list refresh mode')
    if static_mode == 'exact' or mode == 'validated':
        list_mode = 'all'
    list_days = int(os.environ.get('LINE_LIST_REFRESH_INTERVAL_DAYS', '7'))
    list_ttl = int(os.environ.get('LINE_LIST_REUSE_SECONDS', str(list_days * 86400)))
    extra_limit = int(os.environ.get('LINE_LIST_EXTRA_REFRESH_PER_ROUTE', '3'))
    if not 1 <= list_days <= 7 or not 0 <= list_ttl <= list_days * 86400 or not 0 <= extra_limit <= 7:
        raise ValueError('Invalid list refresh settings')
    # Changes are a signal for the same route, never an instruction to re-fetch
    # the whole regional network. Extra requests are capped per run and route.
    promoted = set(r for r in previous_manifest.get('listRefreshPending', []) if r in route_ids)
    promoted_used = Counter()
    if previous_manifest.get('templateModelHash') == model_hash and previous_manifest.get('lineId') == line_id:
        quarantine.update(previous_manifest.get('templateQuarantine', []))
    cross_requested = (static_mode == 'incremental' and
                       os.environ.get('LINE_CROSS_DATE_REUSE_ENABLED', 'false') == 'true')
    cross_values = [os.environ.get('LINE_CROSS_DATE_MAX_AGE_SECONDS', ''),
                    os.environ.get('LINE_CROSS_DATE_LIST_CACHE_MAX_AGE_SECONDS', ''),
                    os.environ.get('LINE_CROSS_DATE_MAX_LEAD_DAYS', '')]
    # Missing or empty configuration never authorizes reuse.
    cross_enabled = cross_requested and all(v != '' for v in cross_values)
    cross_ttl, list_admit, max_lead = (int(v or '0') for v in cross_values)
    if not 0 <= cross_ttl <= 31 * 86400 or not 0 <= list_admit <= 300:
        raise ValueError('Invalid cross-date evidence TTL')
    if not 0 <= max_lead <= 30:
        raise ValueError('Invalid cross-date admission horizon')
    cross_enabled = cross_enabled and cross_ttl > 0
    pass_started = time.time()
    quarantine_path = destination / '.cross-date-quarantine.json'
    def persist_quarantine(values):
        temporary = quarantine_path.with_suffix('.tmp')
        with open(temporary, 'w', encoding='utf8') as f:
            json.dump(values, f, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temporary, quarantine_path)
        fd = os.open(destination, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    durable_quarantine = (json.loads(quarantine_path.read_text(encoding='utf8'))
                          if quarantine_path.exists() else {})
    if not isinstance(durable_quarantine, dict):
        raise ValueError('Invalid cross-date quarantine')
    evidence = journeys.Evidence(previous_manifest.get('crossDatePatterns', {}) if cross_enabled else {},
                                 durable_quarantine, time.time(), cross_ttl)
    cross_by_date, cross_metrics, cross_targets = {}, Counter(), {}
    topology_digest = journeys.digest(stop_lookup) if cross_enabled else None
    route_stops = {}
    if cross_enabled:
        try:
            rows, receipt, status = get(args.base_url, 'routeStops', receipt=True, proof=True)
        except (BudgetExhausted, RateLimited, OriginRejected):
            raise
        except RuntimeError:
            rows, receipt, status = None, None, None
        if (isinstance(rows, list) and status in ('refreshed', 'fresh') and
                journeys.valid_receipt(receipt, time.time(), min(cross_ttl, 3600))):
            route_stops = journeys.route_stop_index(rows, line_id, route_lookup, stop_lookup)
    def cross_identity(trip, date):
        return journeys.identity_for(operator_id, line_id, trip, date, route_lookup,
                                     stop_lookup, geometry, topology_digest, route_stops)
    def cross_key(trip, date):
        return journeys.digest(cross_identity(trip, date))
    def remember(entry, date, at, cache):
        try:
            key = cross_key(entry['trip'], date)
        except (KeyError, TypeError, ValueError, OverflowError):
            return
        try:
            rows = route_stops[entry['trip']['iIdLineaTrayecto']]
            if not journeys.route_membership(entry['arrivals'], rows):
                raise ValueError('stop_or_order_outside_route')
            sig = journeys.observe(entry['trip'], entry['arrivals'], date, stop_lookup, entry['shape'])
        except (KeyError, TypeError, ValueError, OverflowError):
            if key in evidence.records and key not in evidence.quarantine:
                evidence.quarantine[key] = {'reason': 'invalid_exact_pattern', 'receipts': [[date, at]]}
                persist_quarantine(evidence.quarantine)
                cross_metrics['quarantinedKeys'] += 1
            return
        evidence.now = time.time()
        before = key in evidence.quarantine
        if key in evidence.records and evidence.audit_due(key) and (at is None or at < pass_started):
            return  # Cached receipts cannot satisfy a due audit.
        evidence.add(key, date, sig, at, cross_identity(entry['trip'], date))
        if not before and key in evidence.quarantine:
            cross_metrics['quarantinedKeys'] += 1
            persist_quarantine(evidence.quarantine)
    def list_verified(at, cache):
        now = time.time()
        return (type(at) in (int, float) and 0 <= now-at and cache in ('refreshed', 'fresh')
                and ((cache == 'refreshed' and at >= pass_started) or
                     (cache == 'fresh' and list_admit > 0 and now-at <= list_admit)))
    try:
        for offset in range(args.days):
            date = (first + dt.timedelta(days=offset)).isoformat()
            # Lists near service and at the far end of the rolling horizon are
            # always checked. Other dates rotate and expire on physical receipt age.
            due = first.toordinal() % refresh_days == dt.date.fromisoformat(date).toordinal() % refresh_days
            list_due = offset <= 2 or offset == args.days - 1 or offset % list_days == 0
            old_lists = list_seed(previous, previous_manifest, date, line, operator, operator_id,
                                  route_ids, geometry, stop_lookup, fingerprint, time.time(), list_ttl)
            dates_receipts, selected, reused = {}, [], {}
            for route in route_ids:
                old = old_lists.get(route)
                required = list_mode == 'all' or list_due or due or not old or not old['fresh']
                extra = not required and route in promoted and promoted_used[route] < extra_limit
                if required or extra:
                    selected.append(route)
                    if extra:
                        promoted_used[route] += 1
                        incremental_metrics['priorityListRequests'] += 1
                else:
                    reused[route] = old['items']; dates_receipts[route] = old['at']
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
                results = list(pool.map(lambda route: get(args.base_url, 'trips',
                    {'organizationAppId': operator_id, 'routeAppId': route, 'date': date}, receipt=True, proof=True), selected))
            verified_routes = set()
            for route, (items, at, cache_status) in zip(selected, results):
                if list_verified(at, cache_status):
                    verified_routes.add(route)
                if not isinstance(items, list):
                    raise ValueError(f'Invalid trips on {date}')
                old = old_lists.get(route)
                if old and not same_list(old['items'], items):
                    promoted.add(route)
                    incremental_metrics['changedRouteLists'] += 1
                reused[route] = items; dates_receipts[route] = at
            per_route = [reused[route] for route in route_ids]
            list_fetched_at[date] = dates_receipts
            incremental_metrics['tripListRequests'] += len(selected)
            incremental_metrics['tripListsReused'] += len(route_ids) - len(selected)
            if any(not isinstance(items, list) for items in per_route):
                raise ValueError(f'Invalid trips on {date}')
            if any(t.get('iIdLineaTrayecto') != route for route, items in zip(route_ids, per_route) for t in items):
                raise ValueError(f'Unexpected route on {date}')
            scheduled = [trip for items in per_route for trip in items]
            if len({t['iIdExpedicion'] for t in scheduled}) != len(scheduled):
                raise ValueError(f'Duplicate trips on {date}')
            fresh_receipts = {}
            fresh_cache = {}
            def fetch_details(items):
                def detail(trip):
                    arrivals, at, cache_status = get(args.base_url, 'arrivals', {'organizationAppId': operator_id, 'serviceJourneyAppId': trip['iIdExpedicion'], 'date': date}, receipt=True, proof=True)
                    fresh_cache[trip['iIdExpedicion']] = cache_status
                    fresh_receipts[trip['iIdExpedicion']] = at
                    shape = geometry[trip['iIdLineaTrayecto']]
                    if not isinstance(arrivals, list) or not arrivals or not isinstance(shape, list) or not shape:
                        raise ValueError(f'Missing arrivals or geometry on {date}')
                    return {'trip': trip, 'arrivals': arrivals, 'shape': shape}
                with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
                    return list(pool.map(detail, items))
            if mode == 'validated':
                if model:
                    details, inferred, counters = patterns.collect(
                        line_id, scheduled, date, stop_lookup, geometry, model, quarantine, fetch_details)
                    generated_dates.add(date)
                    inferred_by_date[date] = inferred
                    optimization.update(counters)
                else:
                    details = fetch_details(scheduled)
                    optimization['arrivalRequests'] += len(scheduled)
                fetched_at[date] = time.time()
            else:
                seed = {}
                if static_mode != 'exact' and offset > 0 and not due and reuse_seconds > 0:
                    seed = exact_seed(previous, previous_manifest, date, line, operator, operator_id,
                                      route_ids, geometry, stop_lookup, time.time(), reuse_seconds)
                retained, missing, timestamps = {}, [], {}
                for trip in scheduled:
                    tid = trip['iIdExpedicion']
                    old = seed.get(tid)
                    if old is not None and same_journey(old[0]['trip'], trip):
                        retained[tid] = {'trip': trip, 'arrivals': old[0]['arrivals'], 'shape': geometry[trip['iIdLineaTrayecto']]}
                        timestamps[tid] = old[1]
                    else:
                        missing.append(trip)
                inferred_ids = {}
                required_audits = {}
                exact_missing = []
                for trip in missing:
                    key = None
                    if cross_enabled and 0 < offset <= max_lead and trip['iIdLineaTrayecto'] in verified_routes:
                        try:
                            key = cross_key(trip, date)
                        except (KeyError, TypeError, ValueError, OverflowError):
                            pass
                    evidence.now = time.time()
                    if key and evidence.usable(key):
                        if evidence.audit_due(key):
                            cross_metrics['requiredAudits'] += 1
                            required_audits[trip['iIdExpedicion']] = max(
                                r['receivedAt'] for r in evidence.records[key].values())
                        else:
                            tid = trip['iIdExpedicion']
                            retained[tid] = {'trip': trip, 'arrivals': evidence.infer(key, trip),
                                             'shape': geometry[trip['iIdLineaTrayecto']]}
                            timestamps[tid] = None
                            inferred_ids[tid] = key
                            cross_targets.setdefault(key, []).append((date, tid))
                            cross_metrics['patternHits'] += 1
                            age = int(evidence.now - max(r['receivedAt'] for r in evidence.records[key].values()))
                            cross_metrics['maxSourceAgeSeconds'] = max(cross_metrics['maxSourceAgeSeconds'], age)
                            continue
                    exact_missing.append(trip)
                new_details = fetch_details(exact_missing)
                if cross_enabled:
                    for entry in new_details:
                        tid = entry['trip']['iIdExpedicion']
                        at = fresh_receipts.get(tid)
                        status = fresh_cache.get(tid)
                        if tid in required_audits and (status not in ('refreshed', 'fresh') or
                                at is None or at < pass_started or at <= required_audits[tid]):
                            raise ValueError('Required cross-date audit lacks new origin evidence')
                        if status in ('refreshed', 'fresh'):
                            remember(entry, date, at, status)
                cross_by_date[date] = inferred_ids
                # Record the API cache's actual origin receipt for fresh requests.
                # Missing receipt evidence must never renew an old timestamp.
                at = time.time()
                for entry in new_details:
                    tid = entry['trip']['iIdExpedicion']
                    retained[tid] = entry
                    timestamps[tid] = fresh_receipts.get(tid)
                details = [retained[trip['iIdExpedicion']] for trip in scheduled]
                arrival_fetched_at[date] = timestamps
                fetched_at[date] = (min(timestamps.values(), default=at)
                                    if all(t is not None for t in timestamps.values()) else None)
                optimization['arrivalRequests'] += len(exact_missing)
                incremental_metrics['arrivalRequests'] += len(exact_missing)
                incremental_metrics['exactArrivalsReused'] += len(scheduled) - len(missing)
                if seed and 'arrivalFetchedAt' not in previous_manifest:
                    incremental_metrics['legacyArrivalsReused'] += len(scheduled) - len(missing)
            used = {a['iIdParada'] for t in details for a in t['arrivals']}
            if not used.issubset(stop_lookup):
                raise ValueError(f'Unknown stops on {date}')
            snapshot = {'date': date, 'line': line, 'operator': operator, 'stops': [stop_lookup[x] for x in sorted(used)], 'trips': details}
            counts.append({'date': date, 'trips': len(details)})
            seen = set()
            for trip in details:
                route = trip['trip']['iIdLineaTrayecto']
                if route in seen:
                    trip.pop('shape')
                seen.add(route)
            (stage / (date + '.json')).write_text(json.dumps(snapshot, ensure_ascii=False, separators=(',', ':')), encoding='utf8')
            print(f'{line_id} {date}: {len(details)} trips', flush=True)
        # Repair every derived instance of a quarantined key, including earlier dates.
        for date, inferred in cross_by_date.items():
            affected = {tid for tid, key in inferred.items() if key in evidence.quarantine}
            if not affected:
                continue
            snapshot_path = stage / (date + '.json')
            snapshot = json.loads(snapshot_path.read_text(encoding='utf8'))
            entries = [e for e in snapshot['trips'] if e['trip']['iIdExpedicion'] in affected]
            for entry in entries:
                tid = entry['trip']['iIdExpedicion']
                arrivals, at, status = get(args.base_url, 'arrivals', {'organizationAppId': operator_id,
                    'serviceJourneyAppId': tid, 'date': date}, receipt=True, proof=True)
                if (not isinstance(arrivals, list) or not arrivals or status not in ('refreshed', 'fresh')
                        or at is None or at < pass_started):
                    raise ValueError('Cross-date repair failed')
                entry['arrivals'] = arrivals
                arrival_fetched_at[date][tid] = at
                inferred.pop(tid)
                cross_metrics['repairRequests'] += 1
                cross_metrics['patternHits'] -= 1
                incremental_metrics['arrivalRequests'] += 1
                optimization['arrivalRequests'] += 1
            used = {a['iIdParada'] for e in snapshot['trips'] for a in e['arrivals']}
            if not used.issubset(stop_lookup):
                raise ValueError('Unknown stops in cross-date repair')
            snapshot['stops'] = [stop_lookup[x] for x in sorted(used)]
            fetched_at[date] = min((v for v in arrival_fetched_at[date].values() if v is not None), default=None) if not inferred else None
            snapshot_path.write_text(json.dumps(snapshot, ensure_ascii=False, separators=(',', ':')), encoding='utf8')
        # A later discrepancy invalidates all inferred instances of that group
        # in this generation, including reused dates. Fetch them before export.
        for date, groups in inferred_by_date.items():
            affected = set(tid for key, ids in groups.items() if key in quarantine for tid in ids)
            if not affected:
                continue
            snapshot_path = stage / (date + '.json')
            snapshot = json.loads(snapshot_path.read_text(encoding='utf8'))
            for entry in snapshot['trips']:
                tid = entry['trip']['iIdExpedicion']
                if tid not in affected:
                    continue
                route = entry['trip']['iIdLineaTrayecto']
                arrivals = get(args.base_url, 'arrivals', {'organizationAppId': operator_id,
                    'serviceJourneyAppId': tid, 'date': date})
                if not isinstance(arrivals, list) or not arrivals:
                    raise ValueError('Exact fallback failed')
                entry['arrivals'] = arrivals
                optimization['arrivalRequests'] += 1
                optimization['repairRequests'] += 1
                if date in generated_dates:
                    optimization['avoidedRequests'] -= 1
                else:
                    optimization['reusedRepairRequests'] += 1
            used = {a['iIdParada'] for entry in snapshot['trips'] for a in entry['arrivals']}
            if not used.issubset(stop_lookup):
                raise ValueError('Unknown stops in exact fallback')
            snapshot['stops'] = [stop_lookup[x] for x in sorted(used)]
            inferred_by_date[date] = {key: ids for key, ids in groups.items() if key not in quarantine}
            snapshot_path.write_text(json.dumps(snapshot, ensure_ascii=False, separators=(',', ':')), encoding='utf8')
        # Assemble the ZIP only after all dates and fallbacks have been checked.
        for offset in range(args.days):
            date = (first + dt.timedelta(days=offset)).isoformat()
            snapshot = json.loads((stage / (date + '.json')).read_text(encoding='utf8'))
            details = snapshot['trips']
            for entry in details:
                entry['shape'] = geometry[entry['trip']['iIdLineaTrayecto']]
            if details:
                tables, _ = exporter.tables(snapshot)
                if tables:
                    for name, content in tables.items():
                        rows = list(csv.reader(io.StringIO(content)))
                        if name in ('trips.txt', 'stop_times.txt'):
                            index = rows[0].index('trip_id')
                            for row in rows[1:]:
                                row[index] += '@' + date.replace('-', '')
                        if name not in all_tables:
                            all_tables[name] = rows
                        elif name in ('trips.txt', 'stop_times.txt', 'calendar_dates.txt'):
                            all_tables[name].extend(rows[1:])
                        elif name in ('stops.txt', 'shapes.txt'):
                            existing = {tuple(row) for row in all_tables[name][1:]}
                            all_tables[name].extend(row for row in rows[1:] if tuple(row) not in existing)
        if not all_tables:
            raise ValueError('No trips available in requested range')
        with zipfile.ZipFile(stage / 'gtfs-static.zip', 'w', zipfile.ZIP_DEFLATED) as archive:
            for name, rows in all_tables.items():
                fields, data = list(rows[0]), rows[1:]
                if name == 'stops.txt':
                    fields.append('stop_code')
                    data = [row + [str(stop_lookup[row[0]].get('sIdParada') or '')] for row in data]
                if name == 'trips.txt':
                    fields.append('trip_headsign')
                    index = rows[0].index('shape_id')
                    data = [row + [(route_lookup[row[index]].get('sTextoPI') or route_lookup[row[index]].get('sDenominacion') or '').strip()] for row in data]
                output = io.StringIO(newline='')
                writer = csv.writer(output, lineterminator='\n')
                writer.writerows([fields, *data])
                archive.writestr(name, output.getvalue())
        optimization['netRequestsSaved'] = optimization['avoidedRequests'] - optimization['reusedRepairRequests']
        manifest = {'lineId': line_id, 'routeIds': route_ids, 'generationId': generation_id, 'dateFrom': first.isoformat(), 'dateTo': (first + dt.timedelta(days=args.days - 1)).isoformat(), 'counts': counts, 'operatorId': operator_id, 'fetchedAt': fetched_at, 'sourceFingerprint': fingerprint,
                    'arrivalFetchedAt': arrival_fetched_at, 'listFetchedAt': list_fetched_at,
                    'listRefreshMode': list_mode, 'listRefreshPending': sorted(r for r in promoted if promoted_used[r] < extra_limit and list_mode == 'rolling'),
                    'incrementalMetrics': dict(incremental_metrics),
                    'crossDateEvidence': cross_by_date, 'crossDateMetrics': dict(cross_metrics),
                    'crossDatePatterns': evidence.document() if cross_enabled else {},
                    'templateModelHash': model_hash, 'templateQuarantine': sorted(quarantine),
                    'templateInferred': inferred_by_date, 'templateMetrics': dict(optimization)}
        (stage / 'manifest.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding='utf8')
        subprocess.run(['node', str(ROOT / 'validate-line.mjs'), str(stage)], check=True)
        stage.rename(final)
        pointer = destination / ('.current-' + uuid.uuid4().hex)
        pointer.symlink_to(Path('generations') / generation_id)
        old_current = previous.resolve() if previous.is_symlink() else None
        os.replace(pointer, destination / 'current')
        # The generation lock protects publication and pruning. Readers resolve current
        # before opening files; retain the previous generation for in-flight readers.
        keep = {final.resolve(), old_current}
        for entry in generations.iterdir():
            if entry.resolve() in keep or not entry.is_dir() or entry.is_symlink():
                continue
            if entry.name.startswith('.') or (entry / 'manifest.json').is_file():
                if time.time() - entry.stat().st_mtime >= int(os.environ.get('LINE_PRUNE_MIN_AGE_SECONDS', '3600')):
                    try:
                        shutil.rmtree(entry)
                    except OSError as exc:
                        print(f'Cleanup deferred: {exc}', file=sys.stderr)
        print(json.dumps({'lineId': line_id, 'generationId': generation_id, 'totalTrips': sum(x['trips'] for x in counts), 'output': str(final)}, ensure_ascii=False), flush=True)
    except BaseException:
        shutil.rmtree(stage, ignore_errors=True)
        raise


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--line', required=True)
    p.add_argument('--base-url', default=os.environ.get('LINE_SOURCE_URL', 'http://127.0.0.1:3102'))
    p.add_argument('--output', default=os.environ.get('LINE_DATA_DIR', str(ROOT.parent / 'data/lines')))
    p.add_argument('--start-date')
    p.add_argument('--days', type=int, default=31)
    p.add_argument('--operator')
    p.add_argument('--short-name')
    p.add_argument('--workers', type=int, choices=range(1, 5), default=3)
    args = p.parse_args()
    line_id = str(uuid.UUID(args.line))
    directory = Path(args.output) / line_id
    directory.mkdir(parents=True, exist_ok=True)
    with open(directory / '.generation.lock', 'w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            generate(args)
        except BudgetExhausted as exc:
            state = Path(args.output) / '.origin-budget-exhausted.json'
            temporary = state.with_suffix('.tmp')
            temporary.write_text(json.dumps({'resetAt': str(exc)}))
            os.replace(temporary, state)
            raise
        except RateLimited as exc:
            cooldown = Path(args.output) / '.origin-cooldown.json'
            temporary = cooldown.with_suffix('.tmp')
            temporary.write_text(json.dumps({'until': time.time() + max(1, exc.delay)}))
            os.replace(temporary, cooldown)
            raise


if __name__ == '__main__':
    try:
        main()
    except BudgetExhausted as exc:
        print(f'Generation deferred by origin budget until {exc}', file=sys.stderr)
        sys.exit(76)
    except RateLimited as exc:
        print(f'Generation deferred: {exc}', file=sys.stderr)
        sys.exit(75)
    except OriginRejected as exc:
        print(f'Generation blocked: {exc}', file=sys.stderr)
        sys.exit(78)
    except Exception as exc:
        print(f'Generation failed: {exc}', file=sys.stderr)
        sys.exit(1)
