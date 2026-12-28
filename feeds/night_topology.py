"""Optional same-night topology proof and durable exact contradiction guard.

No transport. The namespace-specific cache stores true physical receipts and
checksummed data. Contradictions survive until a verified selected cohort resolves them,
and never turn a stale schedule into a fresh one.
"""
import datetime as dt
import math
import fcntl
import contextlib
import os
from pathlib import Path
import static_checkpoint as cp
import static_date_work as work

TTL=6*3600
MAX_EVENTS=1024
FLAG='LINE_STATIC_EDF_TOPOLOGY_NIGHT_CACHE_ENABLED'


def enabled():return os.environ.get(FLAG,'false')=='true'
def root(directory,namespace):return Path(os.environ.get('LINE_SOURCE_CACHE_DIR',str(Path(directory)/'.source-cache')))/('dated-'+namespace)/'edf-topology-night-v1'
def key(endpoint,params=None):return cp.digest([endpoint,params or {}])
def sequence(data):return tuple((a['iOrden'],a['iIdParada']) for a in sorted(data,key=lambda a:a['iOrden']))
def sequence_hash(data):return cp.digest(sequence(data))
def usable(at,now,floor=0):return cp.fresh(at,now,TTL,True) and (floor==0 or at>floor)


def event_key(event):return cp.digest([event['date'],event['route'],event['kind'],event.get('tripId')])
def state(directory,now):
    cp.day_key(now)  # Raises on an invalid time, also without a state file.
    p=Path(directory)/'.night-invalidation.json';empty={'version':2,'events':{}}
    if not p.exists():return empty
    s=work.read_envelope(p);events=s.get('events')
    if s.get('version')!=2 or not isinstance(events,dict) or len(events)>MAX_EVENTS:raise ValueError('invalid night topology event state')
    retained={}
    for k,e in events.items():
        dt.date.fromisoformat(e['date']);at=e['at']  # Raises on an invalid date.
        if (k!=event_key(e) or e['kind'] not in ('arrival','list') or not isinstance(e.get('lineId'),str) or not e['lineId'] or not isinstance(e['route'],str) or not e['route'] or not isinstance(e['signature'],str) or len(e['signature'])!=64 or type(at) not in (int,float) or not math.isfinite(at) or not 0<=at<=now or e['kind']=='arrival' and (not isinstance(e.get('tripId'),str) or not e['tripId'])):raise ValueError('invalid night topology event')
        # Even an expired service date may signal a topology change affecting
        # future dates. Retire only after a fully verified selected cohort.
        retained[k]=e
    return {'version':2,'events':retained}


def floors(s):
    result={}
    for e in s['events'].values():
        for k in (key('routes'),key('stops'),key('geometry',{'routeAppId':e['route']})):
            result[k]=max(result.get(k,0),e['at'])
    return result


def receipt(directory,k,now,minimum=0):
    try:
        record=work.read_envelope(Path(directory)/(k+'.json'))
        if record['key']!=k or not usable(record['receivedAt'],now,minimum) or not isinstance(record['data'],list) or not record['data']:return None
        return record
    except (OSError,ValueError,TypeError,KeyError):return None


def invalidate(directory,s,event,at,now):
    """Record latest exact observation by identity, not repeated signature.

    Return true only if fresh topology evidence is still needed. Event remains
    even if newer topology exists: its affected schedule date must be verified.
    Caller holds cache lock. No transport or cache bypass.
    """
    if not cp.fresh(at,now,7*86400,True):raise ValueError('contradiction requires same-day physical receipt')
    k=event_key(event);old=s['events'].get(k)
    if old and (old['signature']==event['signature'] or at<=old['at']):return False
    if not old and len(s['events'])>=MAX_EVENTS:raise ValueError('night topology event cap reached')
    e=dict(event,at=at);s['events'][k]=e
    directory=Path(directory);p=directory/'.night-invalidation.json';tmp=p.with_name('.date-work-'+p.name+'.tmp')
    if tmp.exists() and not tmp.is_symlink():tmp.unlink()
    work._atomic(p,s)
    return any(receipt(directory,x,now,at) is None for x in (key('routes'),key('stops'),key('geometry',{'routeAppId':e['route']})))


def arrival_contradiction(date,route,tid,data,stops,old,at,prior=None):
    """Exact identity, not an inferred trip or geometry. Stable new sequence hash."""
    try:
        seq=sequence(data);sig=cp.digest(seq);unknown=any(sid not in stops for _,sid in seq)
        changed=bool(old and old[0]==route and old[2]<at and old[1]!=seq)
        newer=bool(prior and prior['at']<at and prior['signature']!=sig)
        if unknown or changed or newer:return {'date':date,'route':route,'kind':'arrival','tripId':tid,'signature':sig}
    except (KeyError,TypeError,AttributeError):pass
    return None


def list_contradiction(date,route,data):
    if not isinstance(data,list):return None
    wrong=sorted({t.get('iIdLineaTrayecto') for t in data if isinstance(t,dict) and isinstance(t.get('iIdLineaTrayecto'),str) and t['iIdLineaTrayecto']!=route})
    return {'date':date,'route':route,'kind':'list','signature':cp.digest(wrong)} if wrong else None


def schedule_floor(s,date,route,kind,tid=None):
    e=s['events'].get(event_key({'date':date,'route':route,'kind':kind,'tripId':tid}))
    return e['at'] if e else 0


class CohortGuard:
    """Pure staged-document gate. Cached exact topology proof is read once.

    An unresolved event blocks its exact date and affected geometry/stop evidence;
    unchanged other docs may retain their original schedule receipts after new
    actual topology proves their used stops/route/shape still exact.
    """
    def __init__(self,directory,namespace,now):
        self.directory=root(directory,namespace);self.now=now;self.s=state(self.directory,now);self.floors=floors(self.s);self.cache={}
        self.events=list(self.s['events'].values());self.affected={e['route'] for e in self.events}
    def cached(self,k):
        if k not in self.cache:self.cache[k]=receipt(self.directory,k,self.now,self.floors.get(k,0))
        return self.cache[k]
    def exact_events(self,date,line_id):return [e for e in self.events if e['date']==date and e['lineId']==line_id]
    def resolvable(self,selected,date_to):
        # Caller must have verified the entire selected common window. Event
        # service dates outside the future window remain outstanding.
        return {k:e for k,e in self.s['events'].items() if e['lineId'] in selected and e['date']<=date_to}
    def check(self,doc,context):
        if not self.events:return None
        date=doc['date'];line_id=context['line']['iIdLinea'];routes={r['iIdLineaTrayecto']:r for r in context['routes']};affected=set(routes)&self.affected
        line_events=[e for e in self.events if e['lineId']==line_id]
        stops=self.cached(key('stops'))
        # If the global stop catalogue has a newer genuine receipt, compare used
        # stops on *all* lines, requeue only mismatched dependent date docs.
        if stops is None:return 'topology_contradiction_pending'
        if stops is not None:
            lookup={r['iIdParada']:r for r in stops['data']}
            if len(lookup)!=len(stops['data']):raise ValueError('duplicate current topology stop IDs')
            if any(lookup.get(s['iIdParada'])!=s for s in doc['snapshot']['stops']):return 'topology_stop_metadata_changed'
        if not affected and not line_events:return None
        fresh_routes=self.cached(key('routes'))
        if fresh_routes is None or stops is None:return 'topology_contradiction_pending'
        by_route={r['iIdLineaTrayecto']:r for r in fresh_routes['data']}
        if len(by_route)!=len(fresh_routes['data']):raise ValueError('duplicate current topology route IDs')
        for event in line_events:
            if event['route'] not in routes and by_route.get(event['route'],{}).get('iIdLinea')==line_id:return 'topology_context_changed'
        for route in affected:
            geo=self.cached(key('geometry',{'routeAppId':route}))
            if geo is None:return 'topology_contradiction_pending'
            if by_route.get(route)!=routes[route] or geo['data']!=context['geometry'][route]:return 'topology_context_changed'
        for e in self.exact_events(date,line_id):
            route=e['route'];floor=e['at']
            if route not in routes:continue # actual newer route catalogue proved removal/reassignment
            list_at=doc['listReceivedAt'].get(route)
            if e['kind']=='list':
                if type(list_at) not in (int,float) or list_at<=floor:return 'topology_contradiction_schedule'
                continue
            trip=next((x for x in doc['snapshot']['trips'] if x['trip']['iIdExpedicion']==e['tripId'] and x['trip']['iIdLineaTrayecto']==route),None)
            if trip is None:
                # Actual newer official list can prove cancellation; no invention.
                if type(list_at) not in (int,float) or list_at<=floor:return 'topology_contradiction_schedule'
            else:
                at=doc['arrivalReceivedAt'].get(e['tripId'])
                if type(at) not in (int,float) or at<=floor or sequence_hash(trip['arrivals'])!=e['signature']:return 'topology_contradiction_schedule'
        return None


def active_guard(directory,namespace,now):
    if not enabled() and not (root(directory,namespace)/'.night-invalidation.json').exists():return None
    g=CohortGuard(directory,namespace,now)
    return g if g.events else None


@contextlib.contextmanager
def lock_guard(directory,namespace):
    p=root(directory,namespace)
    # Same lock even before the first event exists: an opt-in worker cannot
    # create a marker between an OFF/empty check and a dated pointer swap.
    p.mkdir(parents=True,exist_ok=True)
    if p.is_symlink():raise ValueError('invalid night guard directory')
    with open(p/'.cache.lock','a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX);yield


def resolve_completed(directory,namespace,matched,now):
    """Caller holds night lock and just verified/published the exact cohort.
    Remove only *unchanged* event records from that verified plan. No receipt
    changes; failures leave persistent guards for a subsequent local retry.
    """
    if not matched:return
    p=root(directory,namespace);s=state(p,now);changed=False
    for k,e in matched.items():
        if s['events'].get(k)==e:del s['events'][k];changed=True
    if changed:
        target=p/'.night-invalidation.json';tmp=target.with_name('.date-work-'+target.name+'.tmp')
        if tmp.exists() and not tmp.is_symlink():tmp.unlink()
        work._atomic(target,s)
