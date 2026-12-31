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
import static_checkpoint as checkpoints
import static_date_work as date_work
import static_edf as edf
import night_topology as night
import local_source
from collections import Counter

ROOT = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('exporter', ROOT / 'exportar.py')
exporter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(exporter)


class BudgetExhausted(RuntimeError):
    pass


class OriginRejected(RuntimeError):
    pass


class LocalStaticDeferred(RuntimeError):
    """Local authority refused admission; provider cooldown is not implied."""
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
    attempt=0
    edf_enabled=os.environ.get('LINE_STATIC_EDF_ENABLED','false')=='true'
    if edf_enabled:
        parsed=urllib.parse.urlparse(base)
        allowed={'127.0.0.1','::1','localhost',os.environ.get('HOST','127.0.0.1')}
        if parsed.scheme!='http' or parsed.hostname not in allowed or parsed.username or parsed.password or parsed.path not in ('','/') or parsed.query or parsed.fragment:raise ValueError('EDF source must be local authority')
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self,*args,**kwargs):return None
        direct=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
        opener=lambda address,timeout:direct.open(local_source.identified(address),timeout=timeout)
        deadline=float(os.environ['LINE_STATIC_EDF_DEADLINE_UNIX'])
    else:opener=local_source.open_source;deadline=None
    while attempt<3:
        if deadline is not None and time.time()>=deadline:raise LocalStaticDeferred('local static window ended')
        with request_lock:
            request_count += 1
            if request_count > int(os.environ.get('LINE_MAX_REQUESTS', '20000')):
                raise RuntimeError('Generation request limit exceeded')
            time.sleep(max(0, next_request - time.monotonic()))
            next_request = time.monotonic() + interval
        try:
            with opener(url, timeout=30) as response:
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
            if isinstance(exc, urllib.error.HTTPError) and exc.code == 429 and edf_enabled and exc.headers.get('X-Origin-Admission')=='static_wait':
                try:
                    body=json.loads(exc.read(4096));retry=float(exc.headers.get('Retry-After','1'))
                    if body.get('error') not in ('origin_static_priority','origin_static_rate_limited','origin_static_window_closed') or not 1<=retry<=3600:raise ValueError('invalid static wait')
                except (ValueError,TypeError,AttributeError):raise LocalStaticDeferred('invalid local static wait') from exc
                if body['error']=='origin_static_window_closed' or time.time()+retry>=deadline:raise LocalStaticDeferred('local static window ended') from exc
                time.sleep(retry);continue # local admission only, not a physical retry or global cooldown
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
            attempt+=1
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



def dated_topology(base,endpoint,cache_dir,params=None,return_receipt=False,cache_only=False):
    """Share exact physical receipt evidence, including geometry, across EDF workers.

    This is optional local acceleration; never renew a source receipt by mtime.
    A stale/malformed/foreign record is a miss. One exact key, bounded TTL and
    existing origin authority handle all physical requests.
    """
    night_mode=night.enabled() and not return_receipt # municipality proof always original <=1h
    night_dir=Path(cache_dir)/'edf-topology-night-v1'
    directory=night_dir if night_mode else Path(cache_dir)/'edf-topology-v1';directory.mkdir(parents=True,exist_ok=True)
    ttl=night.TTL if night_mode else int(os.environ.get('LINE_TOPOLOGY_CACHE_SECONDS','3600'))
    if not 0<ttl<=(night.TTL if night_mode else 3600):raise ValueError('invalid EDF topology TTL')
    key=checkpoints.digest([endpoint,params or {}]);target=directory/(key+'.json')
    if directory.is_symlink():raise ValueError('invalid EDF topology directory')
    with open(directory/'.cache.lock','a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        floor=night.floors(night.state(night_dir,time.time())).get(key,0) if night.enabled() else 0
        def fresh(at):return (night.usable(at,time.time(),floor) if night_mode else checkpoints.fresh(at,time.time(),ttl,False) and (floor==0 or at>floor))
        try:
            record=date_work.read_envelope(target)
            if record['key']!=key or not fresh(record['receivedAt']) or not isinstance(record['data'],list) or not record['data']:raise ValueError('invalid topology evidence')
            return (record['data'],record['receivedAt']) if return_receipt else record['data']
        except (OSError,ValueError,TypeError,KeyError):pass
        if cache_only:raise LocalStaticDeferred('exact cached metadata receipt unavailable')
        data,at,status=get(base,endpoint,params,receipt=True,proof=True)
        if status not in ('fresh','refreshed') or not isinstance(data,list) or not data:raise ValueError('missing genuine dated topology receipt')
        if not fresh(at):
            if night.enabled():raise LocalStaticDeferred('waiting for genuine newer topology receipt')
            raise ValueError('missing genuine dated topology receipt')
        tmp=target.with_name('.date-work-'+target.name+'.tmp')
        if tmp.exists() and not tmp.is_symlink():tmp.unlink()
        # Bounded optional cache; if a large topology cannot fit, exact fresh
        # returned data remains usable and no stale or synthetic receipt is made.
        try:
            files=list(directory.glob('*.json'))
            for path in files:
                if path==target or path.is_symlink():continue
                try:
                    # mtime is only a disposable-cache eviction hint, never a
                    # source receipt or authorization to reuse any record.
                    if not night_mode and time.time()-path.stat().st_mtime>ttl*2:path.unlink()
                except OSError:pass
            files=[p for p in directory.glob('*.json') if p.is_file() and not p.is_symlink() and p!=target]
            payload={'key':key,'receivedAt':at,'data':data};size=len(checkpoints.encoded(date_work.envelope(payload)))
            if len(files)<4096 and sum(p.stat().st_size for p in files)+size<=128*1024*1024:date_work._atomic(target,payload)
        except (OSError,ValueError,TypeError):pass
        return (data,at) if return_receipt else data


def invalidate_night(cache_dir,event,at):
    directory=Path(cache_dir)/'edf-topology-night-v1'
    with open(directory/'.cache.lock','a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX);now=time.time()
        if night.invalidate(directory,night.state(directory,now),event,at,now):
            raise LocalStaticDeferred('exact source contradiction requires newer topology evidence')


def prior_stop_sequences(destination,namespace,date,now):
    """Prior actual ordered source stops, only for contradiction detection.

    Never used to infer missing trips or renew any receipt.
    """
    try:
        d=date_work.read_envelope(date_work.work_root(destination)/(date+'.json'))
        if d['sourceNamespace']!=namespace or d['date']!=date:return {}
        snap=d['snapshot'];receipts=d['arrivalReceivedAt']
    except (OSError,ValueError,TypeError,KeyError):
        try:
            current=Path(destination)/'current';m=json.loads((current/'manifest.json').read_text())
            if m.get('dateWork',{}).get('sourceNamespace')!=namespace:return {}
            snap=json.loads((current/(date+'.json')).read_text());receipts=m['arrivalFetchedAt'][date]
        except (OSError,ValueError,TypeError,KeyError):return {}
    result={}
    try:
        lookup={s['iIdParada']:s for s in snap['stops']}
        for entry in snap['trips']:
            trip=entry['trip'];tid=trip['iIdExpedicion'];at=receipts.get(tid)
            if not checkpoints.fresh(at,now,7*86400,False):continue
            checkpoints.validate_arrivals(date,trip,entry['arrivals'],lookup,patterns.instant)
            result[tid]=(trip['iIdLineaTrayecto'],tuple((a['iOrden'],a['iIdParada']) for a in sorted(entry['arrivals'],key=lambda x:x['iOrden'])),at)
    except (ValueError,TypeError,KeyError,AttributeError):return {}
    return result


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


def assemble_static(stage, dates, geometry, stop_lookup, route_lookup):
    """Export exact staged snapshots to GTFS without any source transport.

    This is the former generation-local assembly verbatim; caller still owns
    complete date validation, the manifest and atomic publication pointer.
    """
    all_tables = {}
    for date in dates:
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


def date_work_policy():
    refresh_days=int(os.environ.get('LINE_REFRESH_INTERVAL_DAYS','7'))
    list_days=int(os.environ.get('LINE_LIST_REFRESH_INTERVAL_DAYS','7'))
    list_ttl=int(os.environ.get('LINE_LIST_REUSE_SECONDS',str(list_days*86400)))
    arrival_ttl=int(os.environ.get('LINE_SNAPSHOT_REUSE_SECONDS',str(refresh_days*86400)))
    mode=os.environ.get('LINE_LIST_REFRESH_MODE','rolling')
    if refresh_days!=7 or list_days!=7 or not 0<list_ttl<=7*86400 or not 0<arrival_ttl<=7*86400 or mode not in ('all','rolling'):
        raise ValueError('Experimental date work requires existing seven-day exact policy')
    return dict(refresh_days=refresh_days,list_days=list_days,list_ttl=list_ttl,arrival_ttl=arrival_ttl,list_all=mode=='all')


def require_date_work(args):
    if (os.environ.get('LINE_STATIC_DATE_WORK_ENABLED','false')!='true' or os.environ.get('LINE_STATIC_CHECKPOINT_ENABLED','false')!='true'
            or os.environ.get('LINE_STATIC_MODE')!='incremental' or os.environ.get('LINE_CROSS_DATE_REUSE_ENABLED','false')!='false'):
        raise ValueError('Experimental date work is explicitly opt-in, exact incremental only')
    namespace=os.environ.get('LINE_STATIC_SOURCE_NAMESPACE','').strip()
    if os.environ.get('ORIGIN_URL') and not namespace:raise ValueError('Alternate source requires explicit namespace')
    return checkpoints.source_namespace(args.base_url,namespace)


def assemble_date_window(args,line_id,first):
    namespace=require_date_work(args);policy=date_work_policy();destination=Path(args.output)/line_id
    previous=destination/'current';prior={}
    if previous.exists():
        prior=json.loads((previous/'manifest.json').read_text(encoding='utf8'))
        if prior.get('lineId')!=line_id:raise ValueError('Prior generation identity mismatch')
        if prior.get('dateTo','')>(first+dt.timedelta(days=args.days-1)).isoformat():raise ValueError('Date work cannot shorten current coverage')
    prior_date=(first-dt.timedelta(days=1)).isoformat();retain_prior=False
    if previous.exists() and any(c.get('date')==prior_date for c in prior.get('counts',[])):
        prior_snapshot=json.loads((previous/(prior_date+'.json')).read_text(encoding='utf8'))
        retain_prior=any(patterns.instant(a['dtHora']).astimezone(checkpoints.ZONE).date()>=first for entry in prior_snapshot['trips'] for a in entry['arrivals'])
    context,docs,stops=date_work.load_window(destination,line_id,namespace,first,args.days,time.time(),retain_prior=retain_prior,**policy)
    guard=night.active_guard(args.output,namespace,time.time())
    if guard:
        if any(guard.check(d,context) for d in docs):raise ValueError('affected topology contradiction unresolved')
    if args.operator and args.operator!=context['operator']['iIdOperator']:raise ValueError('Date work operator mismatch')
    if args.short_name and args.short_name!=context['line']['sCodigoPublico']:raise ValueError('Date work short name mismatch')
    work_digest=checkpoints.digest([context,docs]);prior_work=prior.get('dateWork',{})
    if prior_work.get('digest')==work_digest and (previous/'gtfs-static.zip').is_file():
        actual_sha=hashlib.sha256((previous/'gtfs-static.zip').read_bytes()).hexdigest()
        if actual_sha==prior_work.get('zipSha256'):
            subprocess.run(['node',str(ROOT/'validate-line.mjs'),str(previous)],check=True)
            print(json.dumps({'lineId':line_id,'generationId':prior['generationId'],'dateWork':True,'unchanged':True}),flush=True);return
    generations=destination/'generations';generations.mkdir(parents=True,exist_ok=True)
    generation_id=dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')+'-'+uuid.uuid4().hex[:8];stage=generations/('.'+generation_id);final=generations/generation_id;stage.mkdir()
    try:
        dates=[doc['date'] for doc in docs]
        for doc in docs:(stage/(doc['date']+'.json')).write_text(json.dumps(doc['snapshot'],ensure_ascii=False,separators=(',',':')),encoding='utf8')
        route_lookup={r['iIdLineaTrayecto']:r for r in context['routes']}
        assemble_static(stage,dates,context['geometry'],stops,route_lookup)
        list_at={doc['date']:doc['listReceivedAt'] for doc in docs};arrival_at={doc['date']:doc['arrivalReceivedAt'] for doc in docs}
        fetched={d:min([*list_at[d].values(),*arrival_at[d].values()]) for d in dates}
        manifest={'lineId':line_id,'routeIds':[r['iIdLineaTrayecto'] for r in context['routes']], 'generationId':generation_id,'dateFrom':dates[0],'dateTo':dates[-1],
                  'counts':[{'date':doc['date'],'trips':len(doc['snapshot']['trips'])} for doc in docs],'operatorId':context['operator']['iIdOperator'],'fetchedAt':fetched,
                  'sourceFingerprint':context['fingerprint'],'arrivalFetchedAt':arrival_at,'listFetchedAt':list_at,'listRefreshMode':'all' if policy['list_all'] else 'rolling',
                  'listRefreshPending':sorted({r for doc in docs for r in doc.get('pendingRouteIds',[])}),'dateWork':{'version':1,'sourceNamespace':namespace,'digest':work_digest,'zipSha256':hashlib.sha256((stage/'gtfs-static.zip').read_bytes()).hexdigest()},'crossDateEvidence':{},'crossDatePatterns':{},'templateModelHash':None,'templateInferred':{}}
        manifest['zipSha256']=manifest['dateWork']['zipSha256']
        (stage/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2),encoding='utf8')
        subprocess.run(['node',str(ROOT/'validate-line.mjs'),str(stage)],check=True)
        # Durably stage the exact files before taking the shared topology lock.
        # A concurrent contradiction must not slip between final guard and swap.
        old_current=previous.resolve() if previous.is_symlink() else None
        for file in stage.iterdir():
            fd=os.open(file,os.O_RDONLY)
            try:os.fsync(fd)
            finally:os.close(fd)
        fd=os.open(stage,os.O_RDONLY)
        try:os.fsync(fd)
        finally:os.close(fd)
        with night.lock_guard(args.output,namespace):
            checked_context,checked_docs,_=date_work.load_window(destination,line_id,namespace,first,args.days,time.time(),retain_prior=retain_prior,**policy)
            if checked_context!=context or checked_docs!=docs:raise ValueError('Date work changed during assembly')
            guard=night.active_guard(args.output,namespace,time.time())
            if guard and any(guard.check(d,context) for d in docs):raise ValueError('affected topology contradiction unresolved')
            stage.rename(final)
            fd=os.open(generations,os.O_RDONLY)
            try:os.fsync(fd)
            finally:os.close(fd)
            pointer=destination/('.current-'+uuid.uuid4().hex);pointer.symlink_to(Path('generations')/generation_id);os.replace(pointer,destination/'current')
            fd=os.open(destination,os.O_RDONLY)
            try:os.fsync(fd)
            finally:os.close(fd)
        keep={final.resolve(),old_current}
        for entry in generations.iterdir():
            if entry.resolve() in keep or not entry.is_dir() or entry.is_symlink():continue
            if entry.name.startswith('.') or (entry/'manifest.json').is_file():
                if time.time()-entry.stat().st_mtime>=int(os.environ.get('LINE_PRUNE_MIN_AGE_SECONDS','3600')):
                    try:shutil.rmtree(entry)
                    except OSError as exc:print(f'Cleanup deferred: {exc}',file=sys.stderr)
        print(json.dumps({'lineId':line_id,'generationId':generation_id,'dateWork':True,'output':str(final)},ensure_ascii=False),flush=True)
    except BaseException:
        shutil.rmtree(stage,ignore_errors=True);raise


def resolve_line(args, line_id, lines, routes, operators):
    """Configured line with its operator and routes, or an error."""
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
    return line, operator, operator_id, route_list, route_ids


def template_settings():
    """Static mode and, only for templates, the validated local model."""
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
    return static_mode, mode, model, model_hash


def list_settings(static_mode, mode):
    """How often the official trip lists are checked again."""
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
    return list_mode, list_days, list_ttl, extra_limit


def cross_date_settings(cross_requested):
    """Evidence limits of cross-date reuse; any missing one disables it."""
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
    return cross_enabled and cross_ttl > 0, cross_ttl, list_admit, max_lead


def persist_quarantine(quarantine_path, values):
    temporary = quarantine_path.with_suffix('.tmp')
    with open(temporary, 'w', encoding='utf8') as f:
        json.dump(values, f, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temporary, quarantine_path)
    fd = os.open(quarantine_path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def repair_cross_dates(args, stage, operator_id, stop_lookup, evidence, cross_by_date, pass_started,
                       arrival_fetched_at, fetched_at, cross_metrics, incremental_metrics, optimization):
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


def repair_templates(args, stage, operator_id, stop_lookup, quarantine, inferred_by_date, generated_dates, optimization):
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
            if 'iIdLineaTrayecto' not in entry['trip']:  # Before any request.
                raise KeyError('iIdLineaTrayecto')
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


def publish_generation(destination, stage, final):
    """Switch the line to a validated generation and prune the old ones."""
    current = destination / 'current'
    stage.rename(final)
    pointer = destination / ('.current-' + uuid.uuid4().hex)
    pointer.symlink_to(Path('generations') / final.name)
    old_current = current.resolve() if current.is_symlink() else None
    os.replace(pointer, current)
    # The generation lock protects publication and pruning. Readers resolve current
    # before opening files; retain the previous generation for in-flight readers.
    keep = {final.resolve(), old_current}
    for entry in final.parent.iterdir():
        if entry.resolve() in keep or not entry.is_dir() or entry.is_symlink():
            continue
        if entry.name.startswith('.') or (entry / 'manifest.json').is_file():
            if time.time() - entry.stat().st_mtime >= int(os.environ.get('LINE_PRUNE_MIN_AGE_SECONDS', '3600')):
                try:
                    shutil.rmtree(entry)
                except OSError as exc:
                    print(f'Cleanup deferred: {exc}', file=sys.stderr)


def generate(args):
    line_id = str(uuid.UUID(args.line))
    first = dt.date.fromisoformat(args.start_date) if args.start_date else dt.datetime.now(dt.timezone.utc).astimezone(__import__('zoneinfo').ZoneInfo('Europe/Madrid')).date()
    if args.days < 1 or args.days > 31:
        raise ValueError('days must be between 1 and 31')
    work_date=getattr(args,'collect_date',None)
    if getattr(args,'assemble_dates',False):return assemble_date_window(args,line_id,first)
    if work_date:
        work_namespace=require_date_work(args);policy=date_work_policy();work_offset=(dt.date.fromisoformat(work_date)-first).days
        if not 0<=work_offset<args.days:raise ValueError('Date work target is outside anchor horizon')
    cache_dir = os.environ.get('LINE_SOURCE_CACHE_DIR', str(Path(args.output) / '.source-cache'))
    if work_date:cache_dir=str(Path(cache_dir)/('dated-'+work_namespace))
    edf_work=bool(work_date and os.environ.get('LINE_STATIC_EDF_ENABLED','false')=='true')
    topology_fn=dated_topology if edf_work else topology
    lines, routes, stops, operators = [topology_fn(args.base_url, endpoint, cache_dir)
                                      for endpoint in ('lines', 'routes', 'stops', 'operators')]
    line, operator, operator_id, route_list, route_ids = resolve_line(args, line_id, lines, routes, operators)
    route_lookup = {r['iIdLineaTrayecto']: r for r in route_list}
    stop_lookup = {s['iIdParada']: s for s in stops}
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
        geometry = dict(zip(route_ids, pool.map(lambda r: dated_topology(args.base_url,'geometry',cache_dir,{'routeAppId':r}) if edf_work else get(args.base_url, 'geometry', {'routeAppId': r}), route_ids)))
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
    counts = []
    optimization = Counter()
    inferred_by_date = {}
    generated_dates = set()
    static_mode, mode, model, model_hash = template_settings()
    quarantine = set()
    fetched_at = {}
    arrival_fetched_at = {}
    list_fetched_at = {}
    incremental_metrics = Counter()
    previous = destination / 'current'
    previous_manifest = {}
    if previous.exists():
        previous_manifest = json.loads((previous / 'manifest.json').read_text(encoding='utf8'))
    if work_date and previous_manifest.get('dateWork',{}).get('sourceNamespace')!=work_namespace:
        # Never relabel an unscoped legacy or another provider's dated
        # receipts as proof from this source, even with identical topology.
        previous_manifest={}
    reuse_seconds = int(os.environ.get('LINE_SNAPSHOT_REUSE_SECONDS', str(refresh_days * 86400)))
    if reuse_seconds < 0:
        raise ValueError('Invalid snapshot reuse TTL')
    list_mode, list_days, list_ttl, extra_limit = list_settings(static_mode, mode)
    # Changes are a signal for the same route, never an instruction to re-fetch
    # the whole regional network. Extra requests are capped per run and route.
    promoted = set(r for r in previous_manifest.get('listRefreshPending', []) if r in route_ids)
    promoted_used = Counter()
    promotion_ledger = None
    if work_date and os.environ.get("LINE_STATIC_EDF_ENABLED", "false")=="true":
        promotion_ledger=edf.Promotions(destination,work_namespace,fingerprint,first,args.days,route_ids,extra_limit,promoted)
        promoted=promotion_ledger.active()
    if previous_manifest.get('templateModelHash') == model_hash and previous_manifest.get('lineId') == line_id:
        quarantine.update(previous_manifest.get('templateQuarantine', []))
    cross_requested = (static_mode == 'incremental' and
                       os.environ.get('LINE_CROSS_DATE_REUSE_ENABLED', 'false') == 'true')
    checkpoint_flag = os.environ.get('LINE_STATIC_CHECKPOINT_ENABLED', 'false')
    if checkpoint_flag not in ('true', 'false'):
        raise ValueError('Invalid LINE_STATIC_CHECKPOINT_ENABLED')
    checkpoint = None
    if checkpoint_flag == 'true':
        if static_mode != 'incremental' or cross_requested or mode != 'exact' or reuse_seconds <= 0 or list_ttl <= 0:
            raise ValueError('Static checkpoint requires explicit incremental exact mode without cross-date reuse')
        # An alternative upstream may be configured in the local HTTP service;
        # require a distinct opaque operator-provided namespace to avoid using
        # old evidence across source switches. No credential/URI stored in cache.
        namespace = os.environ.get('LINE_STATIC_SOURCE_NAMESPACE', '').strip()
        if os.environ.get('ORIGIN_URL') and not namespace:
            raise ValueError('Static checkpoint for alternate source requires LINE_STATIC_SOURCE_NAMESPACE')
        checkpoint = checkpoints.StaticCheckpoint(destination, checkpoints.source_namespace(args.base_url, namespace), fingerprint, first, args.days, now=time.time)

    night_mode=edf_work and night.enabled()
    old_sequences=prior_stop_sequences(destination,work_namespace,work_date,time.time()) if night_mode else {}
    def events_for(date,route):
        if not night_mode:return []
        return [e for e in night.state(night.root(args.output,work_namespace),time.time())['events'].values() if e['date']==date and e['route']==route]
    def exact_fetch(kind, date, identity, endpoint, params, validator, max_age, same_day):
        route=identity if kind=='list' else identity['iIdLineaTrayecto'];tid=identity['iIdExpedicion'] if kind=='arrival' else None
        events=events_for(date,route);relevant=[e for e in events if kind=='list' or e['kind']=='arrival' and e.get('tripId')==tid]
        floor=max((e['at'] for e in relevant),default=0)
        if checkpoint:
            cached = checkpoint.load(date, kind, identity, validator, max_age, same_day)
            if cached is not None and (floor==0 or cached[1]>floor):
                return cached
        data, at, status = get(args.base_url, endpoint, params, receipt=True, proof=True)
        if work_date and (status not in ('fresh','refreshed') or not checkpoints.fresh(at,time.time(),max_age,same_day)):
            raise ValueError('Date work requires genuine fresh source receipt')
        if floor and (at is None or at<=floor):raise LocalStaticDeferred('waiting for genuinely newer exact schedule receipt')
        if night_mode and checkpoints.fresh(at,time.time(),7*86400,True) and isinstance(data,list):
            if kind=='arrival':
                old=old_sequences.get(tid);prior=next((e for e in relevant if e['kind']=='arrival'),None)
                event=night.arrival_contradiction(date,route,tid,data,stop_lookup,old,at,prior)
            else:event=night.list_contradiction(date,route,data)
            if event:invalidate_night(cache_dir,dict(event,lineId=line_id),at)
        if checkpoint:
            # Missing/old receipt or cache-validation failure disables staging
            # of this response only. Preserve existing exact GTFS validation.
            if status in ('fresh', 'refreshed') and checkpoints.fresh(at, time.time(), max_age, same_day):
                checkpoint.save(date, kind, identity, data, at, status, validator)
            else:
                checkpoint.metrics['skipped'] += 1
        return data, at, status
    cross_enabled, cross_ttl, list_admit, max_lead = cross_date_settings(cross_requested)
    pass_started = time.time()
    quarantine_path = destination / '.cross-date-quarantine.json'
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
        except (BudgetExhausted, RateLimited, OriginRejected, LocalStaticDeferred):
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
                persist_quarantine(quarantine_path, evidence.quarantine)
                cross_metrics['quarantinedKeys'] += 1
            return
        evidence.now = time.time()
        before = key in evidence.quarantine
        if key in evidence.records and evidence.audit_due(key) and (at is None or at < pass_started):
            return  # Cached receipts cannot satisfy a due audit.
        evidence.add(key, date, sig, at, cross_identity(entry['trip'], date))
        if not before and key in evidence.quarantine:
            cross_metrics['quarantinedKeys'] += 1
            persist_quarantine(quarantine_path, evidence.quarantine)
    def list_verified(at, cache):
        now = time.time()
        return (type(at) in (int, float) and 0 <= now-at and cache in ('refreshed', 'fresh')
                and ((cache == 'refreshed' and at >= pass_started) or
                     (cache == 'fresh' and list_admit > 0 and now-at <= list_admit)))
    try:
        def collect_date(offset):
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
                required = list_mode == 'all' or list_due or due or not old or not old['fresh'] or any(not old or old['at']<=e['at'] for e in events_for(date,route))
                extra = not required and route in promoted and (promotion_ledger.claim(route,date) if promotion_ledger else promoted_used[route] < extra_limit)
                if required or extra:
                    selected.append(route)
                    if extra:
                        promoted_used[route] += 1
                        incremental_metrics['priorityListRequests'] += 1
                else:
                    reused[route] = old['items']; dates_receipts[route] = old['at']
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
                results = list(pool.map(lambda route: exact_fetch('list', date, route, 'trips',
                    {'organizationAppId': operator_id, 'routeAppId': route, 'date': date},
                    lambda items: checkpoints.validate_list(date, route, items, patterns.instant), list_ttl,
                    list_mode == 'all' or list_due or due or route in promoted or bool(events_for(date,route))), selected))
            verified_routes = set()
            for route, (items, at, cache_status) in zip(selected, results):
                if list_verified(at, cache_status):
                    verified_routes.add(route)
                if not isinstance(items, list):
                    raise ValueError(f'Invalid trips on {date}')
                old = old_lists.get(route)
                if old and not same_list(old['items'], items):
                    promoted.add(route)
                    if promotion_ledger:promotion_ledger.mark(route)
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
                    arrivals, at, cache_status = exact_fetch('arrival', date, trip, 'arrivals',
                        {'organizationAppId': operator_id, 'serviceJourneyAppId': trip['iIdExpedicion'], 'date': date},
                        lambda items: checkpoints.validate_arrivals(date, trip, items, stop_lookup, patterns.instant, route_stops.get(trip['iIdLineaTrayecto'])),
                        reuse_seconds, offset == 0 or due or static_mode == 'exact')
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
                    if old is not None and same_journey(old[0]['trip'], trip) and not any(e['kind']=='arrival' and e.get('tripId')==tid and old[1]<=e['at'] for e in events_for(date,trip['iIdLineaTrayecto'])):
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
        if work_date:
            collect_date(work_offset)
            snap=json.loads((stage/(work_date+'.json')).read_text(encoding='utf8'))
            context={'sourceNamespace':work_namespace,'fingerprint':fingerprint,'line':line,'operator':operator,'routes':route_list,'geometry':geometry}
            doc={'sourceNamespace':work_namespace,'fingerprint':fingerprint,'date':work_date,'snapshot':snap,'listReceivedAt':list_fetched_at[work_date],'arrivalReceivedAt':arrival_fetched_at[work_date],'pendingRouteIds':sorted((promotion_ledger.remaining() if promotion_ledger else {r for r in promoted if promoted_used[r]<extra_limit}) if list_mode=='rolling' else [])}
            date_work.save_date(destination,context,doc,first,args.days,time.time(),**policy)
            shutil.rmtree(stage,ignore_errors=True)
            print(json.dumps({'lineId':line_id,'dateWork':True,'date':work_date,'published':False}),flush=True);return
        for offset in range(args.days):
            collect_date(offset)
        repair_cross_dates(args, stage, operator_id, stop_lookup, evidence, cross_by_date, pass_started,
                           arrival_fetched_at, fetched_at, cross_metrics, incremental_metrics, optimization)
        repair_templates(args, stage, operator_id, stop_lookup, quarantine, inferred_by_date, generated_dates, optimization)
        # Assemble the ZIP only after all dates and fallbacks have been checked.
        assemble_static(stage, ((first + dt.timedelta(days=offset)).isoformat() for offset in range(args.days)), geometry, stop_lookup, route_lookup)
        optimization['netRequestsSaved'] = optimization['avoidedRequests'] - optimization['reusedRepairRequests']
        manifest = {'lineId': line_id, 'routeIds': route_ids, 'generationId': generation_id, 'dateFrom': first.isoformat(), 'dateTo': (first + dt.timedelta(days=args.days - 1)).isoformat(), 'counts': counts, 'operatorId': operator_id, 'fetchedAt': fetched_at, 'sourceFingerprint': fingerprint,
                    'arrivalFetchedAt': arrival_fetched_at, 'listFetchedAt': list_fetched_at,
                    'listRefreshMode': list_mode, 'listRefreshPending': sorted(r for r in promoted if promoted_used[r] < extra_limit and list_mode == 'rolling'),
                    'incrementalMetrics': dict(incremental_metrics),
                    'crossDateEvidence': cross_by_date, 'crossDateMetrics': dict(cross_metrics),
                    'crossDatePatterns': evidence.document() if cross_enabled else {},
                    'templateModelHash': model_hash, 'templateQuarantine': sorted(quarantine),
                    'templateInferred': inferred_by_date, 'templateMetrics': dict(optimization)}
        if checkpoint:
            manifest['checkpointMetrics'] = dict(checkpoint.metrics)
        manifest['zipSha256'] = hashlib.sha256((stage / 'gtfs-static.zip').read_bytes()).hexdigest()
        (stage / 'manifest.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding='utf8')
        subprocess.run(['node', str(ROOT / 'validate-line.mjs'), str(stage)], check=True)
        publish_generation(destination, stage, final)
        print(json.dumps({'lineId': line_id, 'generationId': generation_id, 'totalTrips': sum(x['trips'] for x in counts), 'output': str(final)}, ensure_ascii=False), flush=True)
    except BaseException as exc:
        if checkpoint and isinstance(exc, (ValueError, KeyError, TypeError, AttributeError, IndexError, subprocess.CalledProcessError)):
            checkpoint.invalidate_touched()
        shutil.rmtree(stage, ignore_errors=True)
        raise
    finally:
        if checkpoint: checkpoint.close()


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
    work=p.add_mutually_exclusive_group()
    work.add_argument('--collect-date')
    work.add_argument('--assemble-dates',action='store_true')
    args = p.parse_args()
    line_id = str(uuid.UUID(args.line))
    directory = Path(args.output) / line_id
    directory.mkdir(parents=True, exist_ok=True)
    with open(directory / '.generation.lock', 'w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            generate(args)
        except checkpoints.ArrivalTimingMismatch as exc:
            if args.collect_date and os.environ.get('LINE_STATIC_EDF_ENABLED')=='true':
                print(f'Generation deferred by exact timing validation: {exc}',file=sys.stderr)
                sys.exit(exc.exit_code)
            raise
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
    except LocalStaticDeferred as exc:
        print(f'Local static work deferred: {exc}',file=sys.stderr)
        sys.exit(79)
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
