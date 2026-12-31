"""Offline experimental common-cohort EDF planning from verified dated work.

No network, subprocesses, or publishing here. Completion is always re-derived
from exact receipts, never from the durable scheduling journal. A later shared
origin-ledger adapter may execute the plan; this module cannot admit transport.
"""
import datetime as dt
import fcntl
import json
import math
from pathlib import Path
import uuid
from dataclasses import dataclass
import static_checkpoint as cp
import static_date_work as work
import night_topology as night
from template_patterns import instant

UTC=dt.timezone.utc
ZONE=cp.ZONE
MAX_JOBS=20000


def midnight(day):
    return dt.datetime.combine(day,dt.time.min,ZONE).timestamp()


def selection(items):
    rows=[];seen=set()
    for item in items:
        lid=item['lineId']
        if lid!=str(uuid.UUID(lid)) or lid in seen:raise ValueError('invalid EDF line selection')
        seen.add(lid); rows.append({k:item[k] for k in ('lineId','operatorId','shortName') if k in item})
    if not rows:raise ValueError('empty EDF selection')
    return sorted(rows,key=lambda x:x['lineId'])


def cohort_key(lines,namespace,anchor,days,policy):
    if not 1<=days<=31 or len(lines)*(days+1)>MAX_JOBS:raise ValueError('EDF cohort too large')
    return cp.digest(dict(lines=selection(lines),namespace=namespace,anchor=str(anchor),days=days,policy=policy))


def _previous(directory,line_id,anchor,days):
    """Previous published window is a continuity obligation, not new evidence."""
    current=Path(directory)/line_id/'current'
    if not current.exists():return False
    if current.resolve(strict=True).parent!=(Path(directory)/line_id/'generations').resolve(strict=True):raise ValueError('invalid prior generation path')
    m=json.loads((current/'manifest.json').read_text())
    if m['lineId']!=line_id:raise ValueError('previous line identity mismatch')
    if m['dateTo']>str(anchor+dt.timedelta(days=days-1)):raise ValueError('refuses shortened prior coverage')
    prior=str(anchor-dt.timedelta(days=1))
    if not any(c['date']==prior for c in m['counts']):return False
    snap=json.loads((current/(prior+'.json')).read_text())
    return any(instant(a['dtHora']).astimezone(ZONE).date()>=anchor for t in snap['trips'] for a in t['arrivals'])


def _deadline(doc,policy):
    """Receipt-only deadline; invalid/missing values cannot claim future age."""
    if not isinstance(doc,dict):return 0
    v=[]
    for name,ttl in [('listReceivedAt',policy.get('list_ttl',604800)),('arrivalReceivedAt',policy.get('arrival_ttl',604800))]:
        receipts=doc.get(name,{})
        if not isinstance(receipts,dict):return 0
        for at in receipts.values():
            if type(at) not in (int,float) or not math.isfinite(at):return 0
            v.append(at+ttl)
    return min(v,default=0)


@dataclass(frozen=True)
class Job:
    line_id:str
    date:str
    deadline:float
    reason:str
    collectable:bool=True
    @property
    def key(self):return self.line_id+'/'+self.date


def plan(directory,lines,namespace,anchor,days,now,policy,attempts=None):
    """All required missing/stale jobs; strict common cohort, no shortened window.

    Ranking: current/prior urgent service, confirmed changed route evidence,
    actual receipt deadline, then missing dates by service deadline. Ties rotate
    by persisted attempt serial. Valid existing material is never queued merely
    because there is spare capacity.
    """
    if cp.day_key(now)!=anchor:raise ValueError('EDF anchor must equal current Madrid service day')
    rows=selection(lines); signature=cohort_key(rows,namespace,anchor,days,policy)
    attempts=attempts or {}; jobs=[]; valid=[]; blockers=[]; changed={}; fingerprints={}; edge_trips=0
    guard=night.active_guard(directory,namespace,now)
    for row in rows:
        lid=row['lineId']; path=Path(directory)/lid; root=work.work_root(path)
        try:retain=_previous(directory,lid,anchor,days)
        except (OSError,ValueError,TypeError,KeyError):
            blockers.append((lid,'invalid_previous_generation'));continue
        context=None
        try:
            context=work.read_envelope(root/'context.json');work.check_context(context,lid,namespace)
            if row.get('operatorId') and row['operatorId']!=context['operator']['iIdOperator']:raise ValueError('operator changed')
            if row.get('shortName') and row['shortName']!=context['line']['sCodigoPublico']:raise ValueError('short name changed')
        except (OSError,ValueError,TypeError,KeyError):context=None
        docs=[]; pending=set()
        for i in range(-1 if retain or (root/((anchor-dt.timedelta(days=1)).isoformat()+'.json')).exists() else 0,days):
            day=anchor+dt.timedelta(days=i);date=str(day);doc=None;guard_reason=None
            try:
                if context is None:raise ValueError('missing context')
                doc=work.read_envelope(root/(date+'.json'))
                if i==-1 and not retain:
                    if not any(instant(a['dtHora']).astimezone(ZONE).date()>=anchor for t in doc['snapshot']['trips'] for a in t['arrivals']):continue
                work.check_date(doc,context,lid,namespace,date,anchor,days,now,prior_day=i==-1,**policy)
                guard_reason=guard.check(doc,context) if guard else None
                if guard_reason:raise ValueError(guard_reason)
                deadline=_deadline(doc,policy)
                # This is exact evidence, not an automatically refreshed receipt: expiry
                # will be checked again before assembly and pointer switch.
                valid.append({'lineId':lid,'date':date,'expiresAt':deadline});docs.append(doc)
                if i==days-1:edge_trips+=len(doc['snapshot']['trips'])
                pending.update(doc.get('pendingRouteIds',[]));continue
            except (OSError,ValueError,TypeError,KeyError,AttributeError):pass
            if i==-1:
                # Existing Stage2 worker cannot safely recollect historical dates as
                # today. Do not invent a prior receipt or repeatedly query history.
                jobs.append(Job(lid,date,midnight(anchor),'overnight_evidence_missing',False));continue
            service=midnight(day)
            expiry=_deadline(doc,policy) if isinstance(doc,dict) and context and doc.get('sourceNamespace')==namespace else 0
            deadline=min(service,expiry) if expiry>0 else service
            reason=guard_reason or ('near_service' if i<=2 else 'receipt_due' if doc else 'append_or_missing')
            if i<=2:deadline=min(deadline,midnight(anchor+dt.timedelta(days=1)))
            jobs.append(Job(lid,date,deadline,reason))
        if pending:changed[lid]=sorted(pending)
        if len([d for d in docs if d['date']>=str(anchor)])==days and not any(j.line_id==lid for j in jobs):
            try:
                checked,window,_=work.load_window(path,lid,namespace,anchor,days,now,retain_prior=retain,**policy)
                if not any(d['snapshot']['trips'] for d in window):
                    blockers.append((lid,'no_trips_in_complete_window'));continue
                fingerprints[lid]=cp.digest([checked,window])
            except (OSError,ValueError,TypeError,KeyError,AttributeError):blockers.append((lid,'incompatible_complete_window'))
    # Confirmed pending route-change work is a priority signal only; it is not
    # permission to refresh every date and not proof a published trip changed.
    rank={'overnight_evidence_missing':0,'near_service':1,'topology_contradiction_schedule':2,'topology_contradiction_pending':2,'topology_context_changed':2,'topology_stop_metadata_changed':2,'receipt_due':3,'append_or_missing':4}
    def sort_key(j):
        return (0 if not j.collectable else 1 if j.reason=='near_service' else 2 if j.reason.startswith('topology_') else 2 if j.line_id in changed and j.reason=='receipt_due' else 3,
                j.deadline,rank[j.reason],attempts.get(j.key,{}).get('serial',0),j.date,j.line_id)
    jobs.sort(key=sort_key)
    if not jobs and not blockers and len(rows)>1 and days>=7 and edge_trips==0:
        blockers.append(('cohort','all_empty_edge_horizon_unverified'))
    ready=not jobs and not blockers and len(fingerprints)==len(rows);date_to=str(anchor+dt.timedelta(days=days-1));expected=[r['lineId'] for r in rows]
    return dict(expectedLineIds=expected,signature=signature,anchor=str(anchor),dateTo=date_to,jobs=jobs,valid=valid,
                changed=changed,blockers=blockers,fingerprints=fingerprints,ready=ready,
                resolvedEvents=guard.resolvable(set(expected),date_to) if guard and ready else {})


class Journal:
    """Single coordinator lease, crash-safe attempt/backoff telemetry. No token ledger.

    State never marks a date as complete. A crash may leave an attempted date;
    it resumes from actual Stage1/2 receipts after the recorded defer deadline.
    """
    def __init__(self,directory,signature):
        self.root=Path(directory);self.root.mkdir(parents=True,exist_ok=True);self.path=self.root/'.static-edf-state.json';self.signature=signature
    def __enter__(self):
        self.lock=open(self.root/'.static-edf.lock','a')
        try:
            fcntl.flock(self.lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            temp=self.path.with_name('.date-work-'+self.path.name+'.tmp')
            if temp.exists() and not temp.is_symlink():temp.unlink()
            state=work.read_envelope(self.path) if self.path.exists() else {}
            if state.get('signature')!=self.signature:state={'signature':self.signature,'serial':0,'attempts':{}}
            if type(state.get('serial')) is not int or state['serial']<0 or not isinstance(state.get('attempts'),dict) or len(state['attempts'])>MAX_JOBS:raise ValueError('invalid EDF journal')
            for k,v in state['attempts'].items():
                if not isinstance(k,str) or not isinstance(v,dict) or type(v.get('serial')) is not int or not 1<=v['serial']<=state['serial'] or type(v.get('notBefore')) not in (int,float) or not math.isfinite(v['notBefore']):raise ValueError('invalid EDF attempt')
                if v.get('status')=='semantic_timing' and (type(v.get('timingMask')) is not int or not 1<=v['timingMask']<=7 or not 0<=v['notBefore']<=4102444800):raise ValueError('invalid EDF timing deferral')
            self.state=state;return self
        except BaseException:self.__exit__(None,None,None);raise
    def __exit__(self,*args):
        self.lock.close()
    def next(self,jobs,now):
        return next((j for j in jobs if j.collectable and self.state['attempts'].get(j.key,{}).get('notBefore',0)<=now),None)
    def record(self,job,now,status,not_before,*,timing_mask=None):
        if status not in ('attempted','local_wait','provider_cooldown','blocked','failed','returned','semantic_timing') or not math.isfinite(not_before) or not math.isfinite(now) or not_before<now:raise ValueError('invalid EDF journal outcome')
        if (status=='semantic_timing' and (type(timing_mask) is not int or not 1<=timing_mask<=7)) or (status!='semantic_timing' and timing_mask is not None):raise ValueError('invalid timing mask')
        self.state['serial']+=1
        self.state['attempts'][job.key]={'serial':self.state['serial'],'status':status,'notBefore':not_before}
        if timing_mask is not None:self.state['attempts'][job.key]['timingMask']=timing_mask
        if len(self.state['attempts'])>MAX_JOBS:raise ValueError('EDF journal too large')
        work._atomic(self.path,self.state)


def assemble_aggregate(directory,lines,namespace,anchor,days,now,policy,expected_signature,metadata_builder=None,adaptive_identity=None):
    """Strict aggregate promotion using already locally assembled line ZIPs only.

    Call under coordinator lease after all line assemblers complete. A failed
    preflight, missing/changed archive, or incompatible ZIP preserves old pointer.
    No origin calls; all line generation locks plus existing aggregate lock held.
    """
    import contextlib
    import hashlib
    from gtfs_static import build_generation
    rows=selection(lines);directory=Path(directory);root=directory/'aggregate'
    with contextlib.ExitStack() as stack:
        for row in rows:
            lid=row['lineId'];p=directory/lid/'.generation.lock'
            handle=stack.enter_context(open(p,'a'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        stack.enter_context(night.lock_guard(directory,namespace))
        fresh=plan(directory,rows,namespace,anchor,days,now(),policy)
        if not fresh['ready'] or fresh['signature']!=expected_signature:raise ValueError('EDF complete common cohort required')
        expected=[x['lineId'] for x in rows];archives={};generations={};hashes={}
        allowed={str(anchor+dt.timedelta(days=i)) for i in range(days)};prior=str(anchor-dt.timedelta(days=1))
        for lid in expected:
            current=(directory/lid/'current').resolve(strict=True)
            if current.parent!=(directory/lid/'generations').resolve(strict=True):raise ValueError('invalid line generation path')
            m=json.loads((current/'manifest.json').read_text());dated=m['dateWork'];dates={v['date'] for v in m['counts']}
            if (m['generationId']!=current.name or m['lineId']!=lid or dated['sourceNamespace']!=namespace or dated['digest']!=fresh['fingerprints'][lid] or dates not in (allowed,allowed|{prior}) or m['dateTo']!=fresh['dateTo']):raise ValueError('assembled line differs from verified EDF cohort')
            archive=current/'gtfs-static.zip';sha=hashlib.sha256(archive.read_bytes()).hexdigest()
            if sha!=dated['zipSha256']:raise ValueError('invalid assembled archive digest')
            archives[lid]=str(archive);generations[lid]=current.name;hashes[lid]=sha
        root.mkdir(parents=True,exist_ok=True);h=stack.enter_context(open(root/'.aggregate.lock','a'));fcntl.flock(h,fcntl.LOCK_EX|fcntl.LOCK_NB)
        checked=plan(directory,rows,namespace,anchor,days,now(),policy)
        if not checked['ready'] or checked['fingerprints']!=fresh['fingerprints']:raise ValueError('EDF evidence changed before aggregate')
        inputs={'lineGenerations':generations,'dateFrom':str(anchor),'dateTo':fresh['dateTo'],'lineZipSha256':hashes,'edfCohort':expected_signature,'datedFingerprints':fresh['fingerprints']}
        if adaptive_identity is not None:inputs['adaptivePolicyIdentity']=adaptive_identity
        # Never shorten previously published common end, including when a previous
        # aggregate contains a route that is no longer explicitly selected.
        pointer=root/'current.json'
        if pointer.exists():
            prev=json.loads(pointer.read_text());old=json.loads((root/'generations'/prev['generationId']/'manifest.json').read_text())
            if old['inputs']['dateTo']>fresh['dateTo']:raise ValueError('refuses shorter aggregate horizon')
        final_events={}
        def before_publish(generation_id,target):
            nonlocal final_events
            if metadata_builder is not None:metadata_builder(generation_id)
            final=plan(directory,rows,namespace,anchor,days,now(),policy)
            if not final['ready'] or final['fingerprints']!=fresh['fingerprints']:raise ValueError('EDF receipt expired before pointer promotion')
            final_events=final['resolvedEvents']
        result=build_generation(archives,expected,str(root),inputs=inputs,before_publish=before_publish)
        try:night.resolve_completed(directory,namespace,final_events,now())
        except (OSError,ValueError,TypeError,KeyError):pass # verified pointer already committed, guard retained
        return result


class Promotions:
    """Durable per-route cap of distinct optional extra dates, across worker runs.

    Caller holds the line generation lock. Actual transport attempts are still
    reserved by the single shared origin authority (not this local journal).
    """
    def __init__(self,directory,namespace,fingerprint,anchor,days,route_ids,limit,seed=()):
        if not 0<=limit<=7 or not 1<=days<=31 or len(route_ids)>512:raise ValueError('invalid EDF promotions size')
        self.path=Path(directory)/'.static-edf-promotions.json';self.anchor=anchor;self.days=days;self.routes=set(route_ids);self.limit=limit
        self.identity=cp.digest([namespace,fingerprint,str(anchor),days,sorted(self.routes),limit]);self.state={'identity':self.identity,'pending':{},'priorPending':sorted(set(seed)&self.routes)}
        if self.path.exists():
            previous=work.read_envelope(self.path)
            if previous.get('identity')==self.identity:
                self.state=previous
        if not isinstance(self.state.get('pending'),dict) or not set(self.state['pending'])<=self.routes or not isinstance(self.state.get('priorPending'),list) or not set(self.state['priorPending'])<=self.routes:raise ValueError('invalid EDF promotions')
        for dates in self.state['pending'].values():
            if not isinstance(dates,list) or len(set(dates))!=len(dates) or len(dates)>limit or any(not self._date(d) for d in dates):raise ValueError('invalid EDF promotion dates')
        tmp=self.path.with_name('.date-work-'+self.path.name+'.tmp')
        if tmp.exists() and not tmp.is_symlink():tmp.unlink()
    def _date(self,date):
        d=dt.date.fromisoformat(date);return self.anchor<=d<self.anchor+dt.timedelta(days=self.days)
    def _save(self):work._atomic(self.path,self.state)
    def mark(self,route):
        if route not in self.routes:raise ValueError('invalid EDF promoted route')
        if route not in self.state['pending']:
            self.state['pending'][route]=[];self._save()
    def active(self):return set(self.state['pending'])|set(self.state['priorPending'])
    def claim(self,route,date):
        if route not in self.active() or not self._date(date):return False
        prior=self.state['pending'].setdefault(route,[])
        if date in prior:return True # resume the same exact checkpoint key
        if len(prior)>=self.limit:return False
        prior.append(date);prior.sort();self._save();return True
    def remaining(self):return {r for r in self.active() if len(self.state['pending'].get(r,[]))<self.limit}


def resolve_verified_cohort(directory,lines,namespace,anchor,days,now,policy,signature):
    import contextlib
    import hashlib
    rows=selection(lines);directory=Path(directory)
    with contextlib.ExitStack() as stack:
        for row in rows:
            p=directory/row['lineId']/'.generation.lock';h=stack.enter_context(open(p,'a'));fcntl.flock(h,fcntl.LOCK_EX|fcntl.LOCK_NB)
        stack.enter_context(night.lock_guard(directory,namespace));p=plan(directory,rows,namespace,anchor,days,now(),policy)
        if not p['ready'] or p['signature']!=signature:raise ValueError('cohort not verified')
        for row in rows:
            lid=row['lineId'];current=directory/lid/'current';m=json.loads((current/'manifest.json').read_text());dated=m['dateWork']
            if m['lineId']!=lid or dated['sourceNamespace']!=namespace or dated['digest']!=p['fingerprints'][lid] or hashlib.sha256((current/'gtfs-static.zip').read_bytes()).hexdigest()!=dated['zipSha256']:raise ValueError('line pointer not verified')
        night.resolve_completed(directory,namespace,p['resolvedEvents'],now())
