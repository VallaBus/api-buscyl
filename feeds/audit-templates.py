#!/usr/bin/env python3
"""Audit observed timetable templates in local snapshots. Never queries an origin."""
import argparse
from collections import Counter
import datetime as dt
import hashlib
import json
from pathlib import Path
from zoneinfo import ZoneInfo

from template_patterns import ZONE, instant, micros, digest


def audit(files):
    groups = {}
    totals = Counter()
    route_days, group_days, stops_days = set(), set(), set()
    offsets = Counter()
    for file in files:
        snapshot = json.loads(file.read_text(encoding='utf8'))
        date = dt.date.fromisoformat(snapshot['date'])
        line = snapshot['line']['iIdLinea']
        stops = {s['iIdParada']: s for s in snapshot['stops']}
        totals['snapshots'] += 1
        shapes, conflicting_shapes = {}, set()
        for entry in snapshot['trips']:
            route = entry['trip'].get('iIdLineaTrayecto')
            if entry.get('shape'):
                if route in shapes and digest(shapes[route]) != digest(entry['shape']):
                    conflicting_shapes.add(route)
                shapes[route] = entry['shape']
        for entry in snapshot['trips']:
            trip, arrivals = entry['trip'], entry['arrivals']
            totals['trips'] += 1
            route, template = trip.get('iIdLineaTrayecto'), trip.get('iIdPlantilla')
            totals['templateEqualsRoute'] += bool(template and template == route)
            route_days.add((line, date, route))
            group = None
            try:
                start, end = instant(trip['dtHora']), instant(trip['dtHoraLlegada'])
                offsets[str(int(start.astimezone(ZONE).utcoffset().total_seconds()))] += 1
                duration = micros(end - start)
                key = (line, route, template, duration)
                group = groups.setdefault(key, dict(count=0, reasons=set(), signature=None, topology=None))
                group['count'] += 1
                group_days.add((key, date))
                if not route or not template or duration < 0:
                    group['reasons'].add('invalid_identity_or_duration')
                if not arrivals:
                    group['reasons'].add('empty_stops')
                    continue
                orders = [a['iOrden'] for a in arrivals]
                if len(set(orders)) != len(orders):
                    group['reasons'].add('duplicate_order')
                if orders != sorted(orders):
                    totals['unorderedResponses'] += 1
                ordered = sorted(arrivals, key=lambda a: a['iOrden'])
                times = [instant(a['dtHora']) for a in ordered]
                signature = tuple((a['iOrden'], a['iIdParada'], micros(t - start))
                                  for a, t in zip(ordered, times))
                if any(a > b for a, b in zip(times, times[1:])):
                    group['reasons'].add('nonmonotonic_times')
                if times[0] != start or times[-1] != end:
                    group['reasons'].add('endpoints_differ')
                if start.astimezone(ZONE).date() != date:
                    totals['startOutsideServiceDate'] += 1
                    group['reasons'].add('service_date_mismatch')
                if any(t.astimezone(ZONE).date() != start.astimezone(ZONE).date() for t in times) or end.astimezone(ZONE).date() != start.astimezone(ZONE).date():
                    totals['crossesLocalMidnight'] += 1
                    group['reasons'].add('crosses_midnight')
                if any(t.astimezone(ZONE).utcoffset() != start.astimezone(ZONE).utcoffset() for t in [*times, end]):
                    totals['offsetTransitions'] += 1
                    group['reasons'].add('offset_transition')
                topology = digest([shapes.get(route), [stops.get(a['iIdParada']) for a in ordered]])
                if route in conflicting_shapes:
                    group['reasons'].add('conflicting_shapes')
                if route not in shapes or any(a['iIdParada'] not in stops for a in ordered):
                    group['reasons'].add('missing_topology')
                for a in ordered:
                    stops_days.add((line, date, a['iIdParada']))
                if group['signature'] is not None and group['signature'] != signature:
                    totals['discordantTrips'] += 1
                    group['reasons'].add('different_stop_sequence_or_offsets')
                else:
                    group['signature'] = signature
                if group['topology'] is not None and group['topology'] != topology:
                    group['reasons'].add('topology_changed')
                else:
                    group['topology'] = topology
            except (KeyError, TypeError, ValueError, OverflowError):
                totals['invalidTrips'] += 1
                # A malformed record cannot be assigned safely to a reusable group.
                if group is not None:
                    group['reasons'].add('invalid_record')
    disabled = [g for g in groups.values() if g['reasons']]
    enabled = [g for g in groups.values() if not g['reasons']]
    disabled_trips = sum(g['count'] for g in disabled)
    enabled_trips = sum(g['count'] for g in enabled)
    enabled_keys = {k for k, g in groups.items() if not g['reasons']}
    enabled_group_days = sum(key in enabled_keys for key, _ in group_days)
    reasons = Counter(reason for g in disabled for reason in g['reasons'])
    return {
        'observations': dict(totals), 'localUtcOffsetsSeconds': dict(offsets),
        'groups': len(groups), 'observedConsistentGroups': len(enabled),
        'disabledGroups': len(disabled), 'disabledReasons': dict(reasons),
        'routeDateQueries': len(route_days), 'stopDatePairs': len(stops_days),
        'groupDatePairs': len(group_days),
        'hypotheticalArrivalQueries': {
            'exactPerTrip': totals['trips'],
            'onePerGroupEver': len(groups),
            'onePerGroupPerDate': len(group_days),
            'conservativeGroupPerDateWithExactFallback': enabled_group_days + totals['trips'] - enabled_trips,
            'conservativeGroupEverWithExactFallback': len(enabled) + totals['trips'] - enabled_trips,
        },
        'groupDetails': [
            dict(group=digest([line, route, template, duration])[:16], trips=g['count'],
                 status='disabled' if g['reasons'] else 'observed_consistent',
                 reasons=sorted(g['reasons']))
            for (line, route, template, duration), g in groups.items()
        ],
        'productionReuseEnabled': False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path, help='Directory containing line/current snapshots')
    args = parser.parse_args()
    files = sorted(args.directory.glob('*/current/????-??-??.json'))
    if not files:
        parser.error('No current snapshots found')
    print(json.dumps(audit(files), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
