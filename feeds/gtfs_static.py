"""Offline, fail-closed GTFS static feed aggregation for configured line snapshots.

No source calls are made here. Caller supplies one already-materialized ZIP per line.
"""
from __future__ import annotations
import csv, hashlib, io, json, os, tempfile, zipfile
from collections import defaultdict
from pathlib import Path
from urllib.parse import urlsplit

PK = {
    'agency.txt': ('agency_id',), 'routes.txt': ('route_id',),
    'stops.txt': ('stop_id',), 'trips.txt': ('trip_id',),
    'stop_times.txt': ('trip_id', 'stop_sequence'),
    'calendar_dates.txt': ('service_id', 'date'),
    'calendar.txt': ('service_id',),
    'shapes.txt': ('shape_id', 'shape_pt_sequence'),
}
# Only in the aggregate. Line archives keep their tables, so an earlier version
# of this program can still read them after a rollback.
FEED_INFO = 'feed_info.txt'
FEED_INFO_HEADER = ('feed_publisher_name', 'feed_publisher_url', 'feed_lang', 'feed_start_date', 'feed_end_date', 'feed_version', 'feed_contact_url')
PROJECT_URL = 'https://github.com/VallaBus/api-buscyl'
REQUIRED = {'agency.txt', 'routes.txt', 'stops.txt', 'trips.txt', 'stop_times.txt'}

class AggregateError(ValueError):
    pass

def feed_info_row(first, last, tables):
    """Publisher and covered ISO dates, with or without service.

    The version identifies the content: `tables` maps each file name to its
    text. The dates count too, because extending them may add no service.
    """
    setting = lambda name, default: ' '.join(os.environ.get(name, '').split()) or default
    def url(name, default):
        value = setting(name, default)
        try: parts = urlsplit(value); valid = parts.scheme in ('http', 'https') and bool(parts.hostname) and ' ' not in value
        except ValueError: valid = False
        if not valid: raise AggregateError(f'{name} must be a complete http(s) URL')
        return value
    version = hashlib.sha256(json.dumps([first, last, sorted(tables.items())]).encode()).hexdigest()[:12]
    return (setting('GTFS_PUBLISHER_NAME', 'API Buscyl (no oficial)'), url('GTFS_PUBLISHER_URL', PROJECT_URL), 'es',
            first.replace('-', ''), last.replace('-', ''), version, url('GTFS_CONTACT_URL', PROJECT_URL + '/issues'))

def _read_one(line_id: str, archive_path: str):
    tables, headers = {}, {}
    with zipfile.ZipFile(archive_path) as zf:
        names = {n for n in zf.namelist() if not n.endswith('/')}
        missing = REQUIRED - names
        if missing: raise AggregateError(f'{line_id}: missing required tables {sorted(missing)}')
        unknown = names - set(PK)
        if unknown: raise AggregateError(f'{line_id}: unsupported tables {sorted(unknown)}')
        for name in sorted(names):
            with io.TextIOWrapper(zf.open(name), encoding='utf-8-sig', newline='') as stream:
                reader = csv.DictReader(stream)
                header = tuple(reader.fieldnames or ())
                if len(header) != len(set(header)) or not set(PK[name]) <= set(header):
                    raise AggregateError(f'{line_id}: invalid header {name}')
                rows = {}
                for row_no, row in enumerate(reader, 2):
                    if None in row or any(v is None for v in row.values()):
                        raise AggregateError(f'{line_id}: malformed row {name}:{row_no}')
                    key = tuple(row[k] for k in PK[name])
                    value = tuple(row[k] for k in header)
                    if not all(key): raise AggregateError(f'{line_id}: empty primary key {name}:{row_no}')
                    if key in rows and rows[key] != value:
                        raise AggregateError(f'{line_id}: conflicting duplicate key {name}:{key}')
                    rows[key] = value
                tables[name], headers[name] = rows, header
    return tables, headers

def _merge(snapshots: dict[str, str], expected_line_ids: list[str]):
    expected = list(dict.fromkeys(expected_line_ids))
    if not expected or set(snapshots) != set(expected):
        raise AggregateError('coverage_mismatch: expected exactly one available snapshot for every configured line')
    merged, headers, duplicate_counts = defaultdict(dict), {}, defaultdict(int)
    for line_id in expected:
        tables, line_headers = _read_one(line_id, snapshots[line_id])
        for name, header in line_headers.items():
            if name in headers and headers[name] != header:
                raise AggregateError(f'header_mismatch: {name}')
            headers[name] = header
            for key, value in tables[name].items():
                if key in merged[name]:
                    if merged[name][key] != value:
                        raise AggregateError(f'primary_key_conflict: {name} {key}')
                    duplicate_counts[name] += 1
                else:
                    merged[name][key] = value

    def values(table, column):
        if table not in headers: return set()
        idx = headers[table].index(column)
        return {r[idx] for r in merged[table].values()}
    def fk(source, col, allowed, optional=False):
        if source not in headers or col not in headers[source]: return
        found = values(source, col) - allowed - ({''} if optional else set())
        if found: raise AggregateError(f'foreign_key_failure: {source}.{col} ({len(found)} dangling)')
    services = values('calendar_dates.txt', 'service_id') | values('calendar.txt', 'service_id')
    fk('routes.txt', 'agency_id', values('agency.txt', 'agency_id'))
    fk('trips.txt', 'route_id', values('routes.txt', 'route_id'))
    fk('trips.txt', 'service_id', services)
    fk('trips.txt', 'shape_id', values('shapes.txt', 'shape_id'), optional=True)
    fk('stop_times.txt', 'trip_id', values('trips.txt', 'trip_id'))
    fk('stop_times.txt', 'stop_id', values('stops.txt', 'stop_id'))
    fk('stops.txt', 'parent_station', values('stops.txt', 'stop_id'), optional=True)
    if values('trips.txt', 'trip_id') - values('stop_times.txt', 'trip_id'):
        raise AggregateError('foreign_key_failure: trips without stop_times')
    return merged, headers, dict(duplicate_counts)

def build_generation(snapshots: dict[str, str], expected_line_ids: list[str], output_dir: str, inputs=None, before_publish=None, feed_info=True):
    """Validate all lines, write immutable content generation, then atomically swap pointer.

    `snapshots` must be a mapping of configured line ID to local, completed ZIP path.
    Any exception leaves the current pointer and existing generation untouched.
    """
    merged, headers, duplicate_counts = _merge(snapshots, expected_line_ids)
    def text(name):
        stream = io.StringIO(newline='')
        writer = csv.writer(stream, lineterminator='\n'); writer.writerow(headers[name])
        for key in sorted(merged[name]): writer.writerow(merged[name][key])
        return stream.getvalue()
    tables = {name: text(name) for name in headers}
    if feed_info and inputs and inputs.get('dateFrom') and inputs.get('dateTo'):
        headers[FEED_INFO] = FEED_INFO_HEADER
        merged[FEED_INFO][()] = feed_info_row(inputs['dateFrom'], inputs['dateTo'], tables)
        tables[FEED_INFO] = text(FEED_INFO)
    memory = io.BytesIO()
    with zipfile.ZipFile(memory, 'w', zipfile.ZIP_DEFLATED) as zf:
        for name, content in sorted(tables.items()):
            zf.writestr(zipfile.ZipInfo(name), content.encode('utf-8'), compress_type=zipfile.ZIP_DEFLATED)
    payload = memory.getvalue()
    generation_id = hashlib.sha256(payload + json.dumps(inputs, sort_keys=True).encode()).hexdigest()[:20]
    root = Path(output_dir); generations = root / 'generations'; generations.mkdir(parents=True, exist_ok=True)
    target = generations / generation_id
    ready = False
    try:
        prior_manifest = json.loads((target / 'manifest.json').read_text())
        prior_zip = (target / 'gtfs-static.zip').read_bytes()
        ready = (prior_manifest.get('complete') is True and
                 prior_manifest.get('generationId') == generation_id and
                 hashlib.sha256(prior_zip).hexdigest() == hashlib.sha256(payload).hexdigest())
    except (OSError, ValueError):
        pass
    if not ready:
        stage = Path(tempfile.mkdtemp(prefix='.staging-', dir=generations))
        try:
            _atomic_bytes(stage / 'gtfs-static.zip', payload)
            manifest = {'generationId': generation_id, 'lineIds': list(expected_line_ids),
                        'complete': True, 'inputs': inputs, 'bytes': len(payload), 'sha256': hashlib.sha256(payload).hexdigest(),
                        'tables': {n: len(merged[n]) for n in sorted(headers)},
                        'exactDuplicatesRemoved': duplicate_counts}
            _atomic_bytes(stage / 'manifest.json', (json.dumps(manifest, indent=2) + '\n').encode())
            if target.exists():
                # Only a malformed generation with this content hash can reach here.
                # Remove it after all replacement bytes are staged, never before.
                import shutil; shutil.rmtree(target)
            os.replace(stage, target)
        finally:
            if stage.exists():
                import shutil; shutil.rmtree(stage)
    if before_publish is not None:before_publish(generation_id,target)
    _atomic_bytes(root / 'current.json', (json.dumps({'generationId': generation_id}) + '\n').encode())
    return {'generationId': generation_id, 'path': str(target / 'gtfs-static.zip'),
            'lineCount': len(expected_line_ids), 'tables': {n: len(merged[n]) for n in sorted(headers)},
            'exactDuplicatesRemoved': duplicate_counts}

def _atomic_bytes(path: Path, payload: bytes):
    fd, temp = tempfile.mkstemp(prefix='.tmp-', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as f: f.write(payload); f.flush(); os.fsync(f.fileno())
        os.replace(temp, path)
    finally:
        if os.path.exists(temp): os.unlink(temp)
