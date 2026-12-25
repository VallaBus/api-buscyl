"""Empirical, opt-in timetable pattern validation. No network access."""
import argparse
from collections import Counter
import datetime as dt
import hashlib
import json
from pathlib import Path
from zoneinfo import ZoneInfo

ZONE = ZoneInfo('Europe/Madrid')
VERSION = 1


def instant(value):
    parsed = dt.datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.utcoffset() is None:
        raise ValueError('timestamp_without_offset')
    return parsed.astimezone(dt.timezone.utc)


def micros(delta):
    return delta // dt.timedelta(microseconds=1)


def digest(value):
    raw = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'))
    return hashlib.sha256(raw.encode()).hexdigest()


def group_key(line, trip):
    start, end = instant(trip['dtHora']), instant(trip['dtHoraLlegada'])
    route, template = trip['iIdLineaTrayecto'], trip['iIdPlantilla']
    if not route or not template or end < start:
        raise ValueError('invalid_group')
    return digest([line, route, template, micros(end - start)])


def safe_times(trip, date):
    start, end = instant(trip['dtHora']), instant(trip['dtHoraLlegada'])
    local = [t.astimezone(ZONE) for t in (start, end)]
    if (any(t.date().isoformat() != date for t in local) or end < start or
            local[0].utcoffset() != local[1].utcoffset()):
        raise ValueError('service_day_boundary')
    return start, end


def pattern(trip, arrivals, date, stops, shape):
    start, end = safe_times(trip, date)
    ordered = sorted(arrivals, key=lambda a: a['iOrden'])
    if not ordered or not shape:
        raise ValueError('missing_topology')
    orders = [a['iOrden'] for a in ordered]
    times = [instant(a['dtHora']) for a in ordered]
    if (any(type(n) is not int for n in orders) or len(set(orders)) != len(orders)
            or times[0] != start or times[-1] != end
            or any(a > b for a, b in zip(times, times[1:]))
            or any(t.astimezone(ZONE).date().isoformat() != date or
                   t.astimezone(ZONE).utcoffset() != start.astimezone(ZONE).utcoffset() for t in times)):
        raise ValueError('invalid_pattern_times')
    signature = [[a['iIdParada'], a['iOrden'], micros(t-start)] for a, t in zip(ordered, times)]
    topology = digest([shape, [stops[a['iIdParada']] for a in ordered]])
    return {'signature': signature, 'topology': topology}


def train(files, cutoff):
    """Train strictly before cutoff; require concordant later dates for each group."""
    groups = {}
    stats = Counter()
    for file in sorted(files):
        snapshot = json.loads(file.read_text(encoding='utf8'))
        date, line = snapshot['date'], snapshot['line']['iIdLinea']
        stops = {s['iIdParada']: s for s in snapshot['stops']}
        # Never train on previously reconstructed arrivals.
        manifest = file.parent / 'manifest.json'
        if manifest.exists():
            provenance = json.loads(manifest.read_text(encoding='utf8'))
            if any(provenance.get('templateInferred', {}).get(date, {}).values()):
                raise ValueError('Training requires exact snapshots')
        shapes, conflicting = {}, set()
        for entry in snapshot['trips']:
            route = entry['trip']['iIdLineaTrayecto']
            if entry.get('shape'):
                if route in shapes and digest(shapes[route]) != digest(entry['shape']):
                    conflicting.add(route)
                shapes[route] = entry['shape']
        for entry in snapshot['trips']:
            stats['trips'] += 1
            trip = entry['trip']
            try:
                key = group_key(line, trip)
                group = groups.setdefault(key, {'pattern': None, 'train': set(), 'holdout': set(), 'invalid': False})
                if trip['iIdLineaTrayecto'] in conflicting:
                    raise ValueError('conflicting_shapes')
                observed = pattern(trip, entry['arrivals'], date, stops, shapes.get(trip['iIdLineaTrayecto']))
                if group['pattern'] is not None and observed != group['pattern']:
                    group['invalid'] = True
                    stats['discrepancies'] += 1
                else:
                    group['pattern'] = observed
                group['train' if date < cutoff else 'holdout'].add(date)
            except (KeyError, TypeError, ValueError, OverflowError):
                stats['invalidTrips'] += 1
                try:
                    groups[group_key(line, trip)]['invalid'] = True
                except (KeyError, TypeError, ValueError, OverflowError):
                    pass
    accepted = {k: g['pattern'] for k, g in groups.items()
                if not g['invalid'] and len(g['train']) >= 2 and len(g['holdout']) >= 1}
    return {'version': VERSION, 'cutoff': cutoff, 'groups': accepted,
            'statistics': dict(stats, groups=len(groups), accepted=len(accepted),
                               rejected=len(groups)-len(accepted))}


def reconstruct(trip, model):
    start = instant(trip['dtHora'])
    return [{'iIdParada': stop, 'iOrden': order,
             'dtHora': (start + dt.timedelta(microseconds=offset)).isoformat()}
            for stop, order, offset in model['signature']]


def collect(line, scheduled, date, stops, geometry, model, quarantine, fetch_many):
    """Return exact or validated reconstructed details, provenance and request counters."""
    groups, exact = {}, []
    for trip in scheduled:
        try:
            key = group_key(line, trip)
            safe_times(trip, date)
        except (KeyError, TypeError, ValueError, OverflowError):
            exact.append(trip)
            continue
        if key not in model or key in quarantine:
            exact.append(trip)
        else:
            groups.setdefault(key, []).append(trip)
    details, inferred, stats = {}, {}, Counter()
    def fetch(trips):
        if not trips:
            return []
        stats['arrivalRequests'] += len(trips)
        return fetch_many(trips)
    for entry in fetch(exact):
        details[entry['trip']['iIdExpedicion']] = entry
    selections = {}
    for key, trips in groups.items():
        # Rotate the deterministic audit selection by service date.
        selections[key] = sorted(trips, key=lambda t: digest([date, t['iIdExpedicion']]))
    samples = [trip for ordered in selections.values() for trip in ordered[:2]]
    checked = {e['trip']['iIdExpedicion']: e for e in fetch(samples)}
    stats['sampleRequests'] += len(samples)
    fallback = []
    for key, ordered in selections.items():
        valid = True
        for trip in ordered[:2]:
            tid = trip['iIdExpedicion']
            entry = checked.get(tid)
            if entry is None:
                valid = False
                continue
            details[tid] = entry
            try:
                observed = pattern(entry['trip'], entry['arrivals'], date, stops,
                                   geometry[entry['trip']['iIdLineaTrayecto']])
                valid = valid and observed == model[key]
            except (KeyError, TypeError, ValueError, OverflowError):
                valid = False
        if not valid:
            quarantine.add(key)
            stats['quarantinedGroups'] += 1
            fallback.extend(ordered[2:])
            continue
        for trip in ordered[2:]:
            tid = trip['iIdExpedicion']
            details[tid] = {'trip': trip, 'arrivals': reconstruct(trip, model[key]),
                            'shape': geometry[trip['iIdLineaTrayecto']]}
            inferred.setdefault(key, []).append(tid)
            stats['avoidedRequests'] += 1
    for entry in fetch(fallback):
        details[entry['trip']['iIdExpedicion']] = entry
    return [details[t['iIdExpedicion']] for t in scheduled], inferred, stats


def evaluate(files, model, first_date):
    """Replay local exact snapshots. Compare complete exported GTFS tables."""
    import copy
    import exportar
    totals, quarantines = Counter(), {}
    for file in sorted(files, key=lambda f: (f.stem, str(f))):
        if file.stem < first_date:
            continue
        data = json.loads(file.read_text(encoding='utf8'))
        line, date = data['line']['iIdLinea'], data['date']
        stops = {s['iIdParada']: s for s in data['stops']}
        geometry = {}
        for entry in data['trips']:
            if entry.get('shape'):
                geometry[entry['trip']['iIdLineaTrayecto']] = entry['shape']
        lookup = {e['trip']['iIdExpedicion']: e for e in data['trips']}
        def fetch(trips):
            return [copy.deepcopy(lookup[t['iIdExpedicion']]) for t in trips]
        quarantine = quarantines.setdefault(line, set())
        result, _, counters = collect(line, [e['trip'] for e in data['trips']], date,
                                     stops, geometry, model['groups'], quarantine, fetch)
        totals.update(counters)
        totals['snapshots'] += 1
        totals['exactArrivalRequests'] += len(result)
        manifest = file.parent / 'manifest.json'
        if manifest.exists():
            totals['routeDateQueries'] += len(json.loads(manifest.read_text())['routeIds'])
        else:
            totals['routeDateQueries'] += len(geometry)
        if result:
            reference = copy.deepcopy(data)
            for entry in reference['trips']:
                entry['shape'] = geometry[entry['trip']['iIdLineaTrayecto']]
            optimized = dict(data, trips=result)
            for entry in optimized['trips']:
                entry['shape'] = geometry[entry['trip']['iIdLineaTrayecto']]
            if exportar.tables(reference)[0] != exportar.tables(optimized)[0]:
                totals['differentGtfsSnapshots'] += 1
    totals['quarantinedGroups'] = sum(len(q) for q in quarantines.values())
    totals['optimizedArrivalRequests'] = totals['arrivalRequests']
    totals['exactRequestsIncludingTripLists'] = totals['exactArrivalRequests'] + totals['routeDateQueries']
    totals['optimizedRequestsIncludingTripLists'] = totals['arrivalRequests'] + totals['routeDateQueries']
    return dict(totals)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--train-until', required=True, help='First holdout date, YYYY-MM-DD')
    parser.add_argument('--model-out', required=True, type=Path)
    parser.add_argument('--test-from', help='First independent test date; excluded from model selection')
    args = parser.parse_args()
    dt.date.fromisoformat(args.train_until)
    files = sorted(args.directory.glob('*/current/????-??-??.json'))
    if not files:
        parser.error('No snapshots')
    if args.test_from:
        dt.date.fromisoformat(args.test_from)
        if args.test_from <= args.train_until:
            parser.error('test-from must follow train-until')
    selection = [f for f in files if not args.test_from or f.stem < args.test_from]
    model = train(selection, args.train_until)
    args.model_out.write_text(json.dumps(model, separators=(',', ':')), encoding='utf8')
    report = {'training': model['statistics'],
              'evaluation': evaluate(files, model, args.test_from or args.train_until),
              'independentTest': bool(args.test_from)}
    print(json.dumps(report))


if __name__ == '__main__':
    main()
