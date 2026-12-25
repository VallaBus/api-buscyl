"""Conservative cross-service-date exact journey evidence. No network access."""
import datetime as dt
import hashlib
import json
from zoneinfo import ZoneInfo
from template_patterns import instant, micros, safe_times, reconstruct

ZONE = ZoneInfo('Europe/Madrid')
VERSION = 1


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     separators=(',', ':')).encode()).hexdigest()


def route_stop_index(rows, line_id, route_ids, stops):
    """Validate official route-stop rows. An invalid variant cannot be reused."""
    if not isinstance(rows, list):
        return {}
    routes = set(route_ids)
    grouped, invalid = {}, set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        canonical, alias = row.get('iIdTrayecto'), row.get('iIdLineaTrayecto')
        if canonical and alias and canonical != alias:
            invalid.update(r for r in (canonical, alias) if r in routes)
            continue
        route = canonical or alias
        if route not in routes:
            continue
        order, stop = row.get('iOrdenEnTrayecto'), row.get('iIdParada')
        if (row.get('iIdLinea') != line_id or type(order) is not int or order < 0
                or stop not in stops):
            invalid.add(route)
            continue
        by_order = grouped.setdefault(route, {})
        if order in by_order:
            invalid.add(route)
            continue
        by_order[order] = row
    return {route: [by_order[n] for n in sorted(by_order)]
            for route, by_order in grouped.items() if route not in invalid}


def route_membership(arrivals, rows):
    by_order = {r['iOrdenEnTrayecto']: r['iIdParada'] for r in rows}
    return all(type(a.get('iOrden')) is int and
               by_order.get(a['iOrden']) == a.get('iIdParada') for a in arrivals)


def identity_for(operator, line, trip, date, routes, stops, geometry, stops_digest=None, route_stops=None):
    start, end = safe_times(trip, date)
    route = trip['iIdLineaTrayecto']
    identity, template = trip['iIdExpedicion'], trip['iIdPlantilla']
    shape = geometry[route]
    if not identity or not template or not isinstance(shape, list) or not shape:
        raise ValueError('missing_identity_or_shape')
    for point in shape:
        if not isinstance(point.get('dLat'), (float, int)) or not isinstance(point.get('dLong'), (float, int)):
            raise ValueError('invalid_shape')
        if not -90 <= point['dLat'] <= 90 or not -180 <= point['dLong'] <= 180:
            raise ValueError('invalid_shape')
    # Full line stop catalogue is conservative and includes metadata and coordinates
    # of every affected stop even before its sequence is known.
    if not route_stops or route not in route_stops:
        raise ValueError('missing_route_stop_metadata')
    topology = digest([ZONE.key, routes[route], route_stops[route], shape, stops_digest or digest(stops)])
    local = [t.astimezone(ZONE) for t in (start, end)]
    if any(t.replace(fold=0).utcoffset() != t.replace(fold=1).utcoffset() for t in local):
        raise ValueError('ambiguous_local_time')
    clocks = [[t.hour, t.minute, t.second, t.microsecond, t.fold,
               int(t.utcoffset().total_seconds())] for t in local]
    return [operator, line, route, identity, template, micros(end-start),
            clocks, topology, ZONE.key]


def key_for(*args, **kwargs):
    return digest(identity_for(*args, **kwargs))


def observe(trip, arrivals, date, stops, shape):
    start, end = safe_times(trip, date)
    if not arrivals or not shape:
        raise ValueError('missing_detail')
    ordered = sorted(arrivals, key=lambda a: a['iOrden'])
    orders = [a['iOrden'] for a in ordered]
    times = [instant(a['dtHora']) for a in ordered]
    if (any(type(n) is not int or n < 0 for n in orders) or len(set(orders)) != len(orders)
            or times[0] != start or times[-1] != end
            or any(a > b for a, b in zip(times, times[1:]))
            or any(t.astimezone(ZONE).date().isoformat() != date or
                   t.astimezone(ZONE).utcoffset() != start.astimezone(ZONE).utcoffset() for t in times)):
        raise ValueError('invalid_sequence')
    signature = []
    for a, t in zip(ordered, times):
        stop = a['iIdParada']
        if stop not in stops:
            raise ValueError('unknown_stop')
        signature.append([stop, a['iOrden'], micros(t-start)])
    return signature


def valid_signature(signature):
    if not isinstance(signature, list) or not signature:
        return False
    last_order, last_offset = -1, -1
    for row in signature:
        if (not isinstance(row, list) or len(row) != 3 or not isinstance(row[0], str) or not row[0]
                or type(row[1]) is not int or row[1] <= last_order
                or type(row[2]) is not int or row[2] < last_offset or row[2] < 0):
            return False
        last_order, last_offset = row[1:]
    return signature[0][2] == 0


def next_audit(key, at, ttl):
    days = max(1, int(ttl // 86400))
    last_day = dt.datetime.fromtimestamp(at, ZONE).date().toordinal()
    phase = int(key[:12], 16) % days
    return dt.date.fromordinal(last_day + ((phase - last_day) % days or days)).isoformat()


def valid_receipt(at, now, ttl):
    return type(at) in (float, int) and 0 <= now-at < ttl


class Evidence:
    def __init__(self, previous, quarantine, now, ttl):
        self.now, self.ttl = now, ttl
        self.quarantine = dict(quarantine)
        self.records = {}
        if previous.get('version') != VERSION:
            return
        for key, records in previous.get('records', {}).items():
            if not isinstance(records, dict):
                continue
            for date, record in records.items():
                try:
                    dt.date.fromisoformat(date)
                    if (record['date'] != date or not valid_receipt(record['receivedAt'], now, ttl)
                            or not isinstance(record['signature'], list) or not record['signature']
                            or not isinstance(record['identity'], list) or len(record['identity']) != 9
                            or record['identity'][-1] != ZONE.key
                            or record['signature'][-1][2] != record['identity'][5]
                            or digest(record['identity']) != key
                            or record['proof'] != digest([key, date, record['receivedAt'], record['signature'], record['identity']])
                            or not valid_signature(record['signature'])):
                        continue
                    self.records.setdefault(key, {})[date] = record
                except (ValueError, KeyError, TypeError, IndexError):
                    continue

    def add(self, key, date, signature, at, identity=None):
        if not valid_receipt(at, self.now, self.ttl):
            return
        group = self.records.setdefault(key, {})
        for old in group.values():
            if old['signature'] != signature:
                self.quarantine[key] = {'reason': 'exact_pattern_mismatch',
                    'identity': identity, 'receipts': [[r['date'], r['receivedAt']] for r in group.values()] + [[date, at]]}
                return
        old = group.get(date)
        if old and old['receivedAt'] >= at:
            return
        group[date] = {'date': date, 'receivedAt': at, 'signature': signature,
                       'identity': identity, 'nextAuditDay': next_audit(key, at, self.ttl),
                       'proof': digest([key, date, at, signature, identity])}

    def usable(self, key):
        group = {d:r for d,r in self.records.get(key, {}).items() if valid_receipt(r['receivedAt'], self.now, self.ttl)}
        return key not in self.quarantine and len(group) >= 2 and len({
            r['receivedAt'] for r in group.values()}) >= 2

    def audit_due(self, key):
        group = self.records.get(key, {})
        if not group:
            return True
        last = max(r['receivedAt'] for r in group.values())
        # Stable spread over the TTL, with an absolute expiry independent of scheduling.
        latest = max(group.values(), key=lambda r: r['receivedAt'])
        due = next_audit(key, last, self.ttl)
        stored = latest.get('nextAuditDay', due)
        try:
            dt.date.fromisoformat(stored)
        except (ValueError, TypeError):
            return True
        today = dt.datetime.fromtimestamp(self.now, ZONE).date().isoformat()
        return today >= min(due, stored) or self.now-last >= self.ttl

    def infer(self, key, trip):
        group = self.records[key]
        signature = next(r['signature'] for r in group.values() if valid_receipt(r['receivedAt'], self.now, self.ttl))
        return reconstruct(trip, {'signature': signature})

    def document(self):
        return {'version': VERSION, 'records': self.records}
