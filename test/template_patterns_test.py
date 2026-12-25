import copy
import datetime as dt
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'feeds'))
import template_patterns as p


def fixture(date):
    stops = {x: {'iIdParada': x, 'dLat': 40, 'dLong': -3} for x in 'abc'}
    shape = [{'dLat': 40, 'dLong': -3}, {'dLat': 41, 'dLong': -3}]
    entries = []
    for i in range(5):
        start = p.instant(date + 'T10:00:00+01:00') + dt.timedelta(minutes=i * 20)
        trip = dict(iIdExpedicion=str(i), iIdLineaTrayecto='route', iIdPlantilla='template',
                    dtHora=start.isoformat(), dtHoraLlegada=(start+dt.timedelta(minutes=10)).isoformat())
        arrivals = [dict(iIdParada=s, iOrden=j, dtHora=(start+dt.timedelta(minutes=j*5)).isoformat())
                    for j, s in enumerate('abc')]
        entries.append(dict(trip=trip, arrivals=arrivals, shape=shape))
    return dict(date=date, line=dict(iIdLinea='line'), stops=list(stops.values()), trips=entries), stops, {'route':shape}


class PatternTests(unittest.TestCase):
    def test_holdout_and_fallback(self):
        with tempfile.TemporaryDirectory() as folder:
            files = []
            for date in ['2030-01-01', '2030-01-02', '2030-01-03']:
                data, _, _ = fixture(date)
                f = Path(folder) / (date + '.json')
                f.write_text(json.dumps(data))
                files.append(f)
            model = p.train(files, '2030-01-03')['groups']
            self.assertEqual(len(model), 1)
            data, stops, geometry = fixture('2030-01-04')
            entries = data['trips']
            lookup = {e['trip']['iIdExpedicion']:e for e in entries}
            calls = []
            def fetch(trips):
                calls.extend(t['iIdExpedicion'] for t in trips)
                return [lookup[t['iIdExpedicion']] for t in trips]
            quarantine = set()
            result, inferred, stats = p.collect('line', [e['trip'] for e in entries], data['date'],
                                                 stops, geometry, model, quarantine, fetch)
            self.assertEqual(len(calls), 2)
            self.assertEqual(stats['avoidedRequests'], 3)
            for actual, expected in zip(result, entries):
                self.assertEqual(p.pattern(actual['trip'], actual['arrivals'], data['date'], stops, geometry['route']),
                                 p.pattern(expected['trip'], expected['arrivals'], data['date'], stops, geometry['route']))
            # A change in one sampled trip quarantines the entire group.
            sampled = calls[0]
            lookup[sampled]['arrivals'][1]['dtHora'] = (
                p.instant(lookup[sampled]['arrivals'][1]['dtHora']) + dt.timedelta(seconds=1)).isoformat()
            calls.clear()
            result, inferred, stats = p.collect('line', [e['trip'] for e in entries], data['date'],
                                                 stops, geometry, model, quarantine, fetch)
            self.assertEqual(len(calls), 5)
            self.assertEqual(len(quarantine), 1)
            self.assertFalse(inferred)
            self.assertEqual(stats['quarantinedGroups'], 1)
            calls.clear()
            p.collect('line', [e['trip'] for e in entries], data['date'], stops, geometry, model, quarantine, fetch)
            self.assertEqual(len(calls), 5)

    def test_topology_duration_unknown_and_midnight(self):
        data, stops, geometry = fixture('2030-01-01')
        trip = data['trips'][0]['trip']
        key = p.group_key('line', trip)
        model = {key:p.pattern(trip, data['trips'][0]['arrivals'], data['date'], stops, geometry['route'])}
        changed = copy.deepcopy(geometry)
        changed['route'][0]['dLat'] += 1
        calls = []
        def fetch(trips):
            calls.extend(trips)
            return [next(e for e in data['trips'] if e['trip'] == t) for t in trips]
        quarantine = set()
        _, inferred, _ = p.collect('line', [e['trip'] for e in data['trips']], data['date'],
                                     stops, changed, model, quarantine, fetch)
        self.assertFalse(inferred)
        self.assertIn(key, quarantine)
        crossing = dict(trip, dtHora='2030-01-01T23:55:00+01:00',
                        dtHoraLlegada='2030-01-02T00:05:00+01:00')
        with self.assertRaises(ValueError):
            p.safe_times(crossing, '2030-01-01')
        self.assertNotEqual(key, p.group_key('line', dict(trip, dtHoraLlegada='2030-01-01T11:00:00+01:00')))
        with self.assertRaises(ValueError):
            p.instant('2030-01-01T10:00:00')
        # A holdout discrepancy prevents acceptance.
        with tempfile.TemporaryDirectory() as folder:
            files = []
            for date in ['2030-01-01', '2030-01-02', '2030-01-03']:
                d, _, _ = fixture(date)
                if date.endswith('03'):
                    d['trips'][0]['arrivals'][1]['dtHora'] = date + 'T10:05:01+01:00'
                f = Path(folder) / (date + '.json')
                f.write_text(json.dumps(d)); files.append(f)
            self.assertFalse(p.train(files, '2030-01-03')['groups'])
