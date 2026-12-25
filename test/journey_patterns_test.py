import datetime as dt
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'feeds'))
import journey_patterns as j


class JourneyTest(unittest.TestCase):
    def setUp(self):
        self.trip = dict(iIdExpedicion='trip', iIdLineaTrayecto='route', iIdPlantilla='template',
                         dtHora='2026-12-24T10:00:00Z', dtHoraLlegada='2026-12-24T10:10:00Z')
        self.stops = {s: dict(iIdParada=s, dLat=40, dLong=-3) for s in 'abc'}
        self.shape = [{'dLat': 40, 'dLong': -3}]
        self.arr = [dict(iIdParada=s, iOrden=i, dtHora=f'2026-12-24T10:{m:02}:00Z')
                    for i, (s, m) in enumerate(zip('abc', [0, 5, 10]))]
        self.key = lambda t: j.key_for('op', 'line', t, t['dtHora'][:10],
            {'route': {'id': 'route'}}, self.stops, {'route': self.shape}, route_stops={'route': list(self.stops)})

    def test_official_route_stop_schema_and_invalid_variants(self):
        rows = [dict(iIdLinea='line', iIdTrayecto='route', iIdParada=s,
                     iOrdenEnTrayecto=n) for n, s in enumerate('abc')]
        index = j.route_stop_index(rows, 'line', ['route'], self.stops)
        self.assertTrue(j.route_membership(self.arr, index['route']))
        self.assertFalse(j.route_membership([dict(self.arr[1], iOrden=2)], index['route']))
        for bad in [dict(rows[0], iIdLineaTrayecto='other'),
                    dict(rows[0], iIdLinea='other'),
                    dict(rows[0], iOrdenEnTrayecto=True),
                    dict(rows[0], iIdParada='unknown')]:
            self.assertNotIn('route', j.route_stop_index([bad] + rows[1:], 'line', ['route'], self.stops))
        self.assertNotIn('route', j.route_stop_index(rows + [rows[0]], 'line', ['route'], self.stops))

    def test_identity_topology_and_duration(self):
        key = self.key(self.trip)
        next_day = {k: v.replace('2026-12-24', '2026-12-25') for k, v in self.trip.items()}
        self.assertEqual(key, self.key(next_day))
        for field in ('iIdExpedicion', 'iIdPlantilla', 'dtHoraLlegada'):
            value = '2026-12-24T10:11:00Z' if field == 'dtHoraLlegada' else 'different'
            self.assertNotEqual(key, self.key(dict(self.trip, **{field: value})))
        self.stops['b']['dLat'] = 41
        self.assertNotEqual(key, self.key(self.trip))
        self.stops['b']['dLat'] = 40
        self.shape[0]['dLat'] = 41
        self.assertNotEqual(key, self.key(self.trip))

    def test_independence_expiry_conflict_and_restart(self):
        sig = j.observe(self.trip, self.arr, '2026-12-24', self.stops, self.shape)
        e = j.Evidence({}, {}, 1000, 100)
        e.add('a'*64, '2026-12-24', sig, 950)
        e.add('a'*64, '2026-12-24', sig, 950)
        self.assertFalse(e.usable('a'*64))
        e.add('a'*64, '2026-12-25', sig, 960)
        self.assertTrue(e.usable('a'*64))
        replay = j.Evidence(e.document(), {}, 1100, 100)
        self.assertFalse(replay.usable('a'*64))
        changed = [list(row) for row in sig]
        changed[1][2] += 1
        e.add('a'*64, '2026-12-26', changed, 970)
        self.assertFalse(e.usable('a'*64))
        restart = j.Evidence(e.document(), e.quarantine, 1000, 100)
        self.assertFalse(restart.usable('a'*64))
        malformed = json.loads(json.dumps(e.document()))
        malformed['records']['a'*64]['2026-12-24']['proof'] = 'bad'
        self.assertFalse(j.Evidence(malformed, {}, 1000, 100).usable('a'*64))
        identity = j.identity_for('op', 'line', self.trip, '2026-12-24',
            {'route': {'id': 'route'}}, self.stops, {'route': self.shape},
            route_stops={'route': list(self.stops)})
        key = j.digest(identity)
        original = j.Evidence({}, {}, 1000, 100)
        original.add(key, '2026-12-24', sig, 950, identity)
        original.add(key, '2026-12-25', sig, 960, identity)
        restored = j.Evidence(original.document(), {}, 1000, 100)
        self.assertTrue(restored.usable(key))
        self.assertEqual(restored.records[key]['2026-12-24']['receivedAt'], 950)

    def test_invalid_times_orders_and_dst(self):
        for bad in [dict(self.trip, dtHora='2026-12-24T10:00:00'),
                    dict(self.trip, dtHoraLlegada='2026-12-25T00:10:00Z')]:
            with self.assertRaises(ValueError):
                self.key(bad)
        for date, start, end in [('2026-03-29','00:30','01:30'), ('2026-10-25','00:30','01:30')]:
            trip = dict(self.trip, dtHora=date+'T'+start+':00Z', dtHoraLlegada=date+'T'+end+':00Z')
            with self.assertRaises(ValueError):
                j.safe_times(trip, date)
        for arrivals in [self.arr[:1], [self.arr[0], dict(self.arr[1], iOrden=-1), self.arr[2]],
                         [self.arr[0], dict(self.arr[1], iOrden=0), self.arr[2]],
                         [self.arr[0], dict(self.arr[1], iIdParada='unknown'), self.arr[2]],
                         [self.arr[0], dict(self.arr[1], dtHora='2026-12-24T10:11:00Z'), self.arr[2]]]:
            with self.assertRaises(ValueError):
                j.observe(self.trip, arrivals, '2026-12-24', self.stops, self.shape)

    def test_audit_rotation_and_physical_age(self):
        e = j.Evidence({}, {}, 1798100000, 7*86400)
        sig = j.observe(self.trip, self.arr, '2026-12-24', self.stops, self.shape)
        for n in range(30):
            key = j.digest(n)
            e.add(key, '2026-12-24', sig, e.now-60)
        e.now += 3*86400
        due = sum(e.audit_due(j.digest(n)) for n in range(30))
        self.assertGreater(due, 0)
        self.assertLess(due, 30)
        e.now += 5*86400
        self.assertTrue(all(e.audit_due(j.digest(n)) for n in range(30)))


if __name__ == '__main__':
    unittest.main()
