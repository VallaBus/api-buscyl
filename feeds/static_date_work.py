"""Experimental durable exact dated work, never a published generation.

The date worker owns actual source queries; this module accepts only complete
validated evidence and local assembly never performs transport.
"""
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import time
import static_checkpoint as cp
from template_patterns import instant

VERSION=1
MAX_DOC=16*1024*1024
MAX_TOTAL=512*1024*1024
MAX_FILES=20000


def topology_fingerprint(line,operator,routes,geometry):
    return hashlib.sha256(json.dumps([line,operator,sorted(routes,key=lambda r:r['iIdLineaTrayecto']),geometry],sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()


def envelope(payload):return {'version':VERSION,'payload':payload,'sha256':cp.digest(payload)}


def read_envelope(path):
    if path.is_symlink() or path.parent.is_symlink() or path.stat().st_size>MAX_DOC:raise ValueError('invalid date work file')
    record=json.loads(path.read_bytes());payload=record['payload']
    if record.get('version')!=VERSION or record.get('sha256')!=cp.digest(payload):raise ValueError('invalid date work checksum')
    return payload


def check_context(context,line_id,namespace):
    line,operator,routes,geometry=(context[k] for k in ('line','operator','routes','geometry'))
    if context['sourceNamespace']!=namespace or line['iIdLinea']!=line_id or not isinstance(routes,list) or not routes:
        raise ValueError('date work context identity mismatch')
    ids=[r['iIdLineaTrayecto'] for r in routes]
    if len(set(ids))!=len(ids) or set(ids)!=set(geometry) or any(r['iIdLinea']!=line_id for r in routes):raise ValueError('date work route membership mismatch')
    if context['fingerprint']!=topology_fingerprint(line,operator,routes,geometry):raise ValueError('date work topology mismatch')
    if any(not isinstance(geometry[r],list) or not geometry[r] for r in ids):raise ValueError('missing geometry')
    return ids


def due_policy(anchor,date,days,refresh_days=7,list_days=7):
    offset=(dt.date.fromisoformat(date)-anchor).days
    due=anchor.toordinal()%refresh_days==dt.date.fromisoformat(date).toordinal()%refresh_days
    return (offset<=2 or offset==days-1 or offset%list_days==0 or due,offset==0 or due)


def check_date(doc,context,line_id,namespace,date,anchor,days,now,refresh_days=7,list_days=7,list_ttl=7*86400,arrival_ttl=7*86400,list_all=False,prior_day=False):
    ids=check_context(context,line_id,namespace)
    if doc['date']!=date or doc['fingerprint']!=context['fingerprint'] or doc['sourceNamespace']!=namespace:raise ValueError('date work cohort mismatch')
    snap=doc['snapshot'];lists=doc['listReceivedAt'];arrivals=doc['arrivalReceivedAt']
    pending=doc.get('pendingRouteIds',[])
    if not isinstance(pending,list) or any(r not in ids for r in pending):raise ValueError('invalid pending route identity')
    if snap['date']!=date or snap['line']!=context['line'] or snap['operator']!=context['operator'] or set(lists)!=set(ids):raise ValueError('incomplete date work identity')
    need_list,need_detail=(False,False) if prior_day else due_policy(anchor,date,days,refresh_days,list_days)
    if any(not cp.fresh(at,now,list_ttl,need_list or list_all and not prior_day) for at in lists.values()):raise ValueError('date work stale or unproved list')
    stop_lookup={s['iIdParada']:s for s in snap['stops']};grouped={r:[] for r in ids};seen=set()
    if len(stop_lookup)!=len(snap['stops']):raise ValueError('date work duplicate stops')
    used=set()
    for entry in snap['trips']:
        trip=entry['trip'];tid=trip['iIdExpedicion'];r=trip['iIdLineaTrayecto']
        if r not in grouped or tid in seen:raise ValueError('date work duplicate or wrong trip')
        seen.add(tid);grouped[r].append(trip)
        if not cp.fresh(arrivals.get(tid),now,arrival_ttl,need_detail):raise ValueError('date work stale or unproved arrival')
        cp.validate_arrivals(date,trip,entry['arrivals'],stop_lookup,instant)
        used.update(a['iIdParada'] for a in entry['arrivals'])
        if 'shape' in entry and entry['shape']!=context['geometry'][r]:raise ValueError('date work shape mismatch')
    if set(arrivals)!=seen or used!=set(stop_lookup):raise ValueError('date work receipt or used-stop mismatch')
    for route,trips in grouped.items():cp.validate_list(date,route,trips,instant)
    return snap


def work_root(directory):return Path(directory)/'.dated-work-v1'


def _atomic(path,payload):
    encoded=cp.encoded(envelope(payload))
    if len(encoded)>MAX_DOC:raise ValueError('date work record too large')
    path.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    if path.parent.is_symlink() or path.is_symlink():raise ValueError('invalid date work path')
    tmp=path.with_name('.date-work-'+path.name+'.tmp');fd=os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    try:
        with os.fdopen(fd,'wb') as f:f.write(encoded);f.flush();os.fsync(f.fileno())
        os.replace(tmp,path)
        fd=os.open(path.parent,os.O_RDONLY)
        try:os.fsync(fd)
        finally:os.close(fd)
    finally:
        if tmp.exists():tmp.unlink()


def save_date(directory,context,doc,anchor,days,now,**policy):
    directory=Path(directory);root=work_root(directory);root.mkdir(mode=0o700,parents=True,exist_ok=True)
    if root.is_symlink():raise ValueError('invalid date work root')
    check_date(doc,context,directory.name,context['sourceNamespace'],doc['date'],anchor,days,now,**policy)
    # Separate global spool lease, no published artifact is ever pruned.
    with open(directory.parent/'.dated-work-spool.lock','a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        last=anchor+dt.timedelta(days=days-1)
        for path in root.glob('????-??-??.json'):
            if path.is_symlink():continue
            date=dt.date.fromisoformat(path.stem)
            if date<anchor-dt.timedelta(days=1) or date>last:path.unlink()
        for path in root.glob('.date-work-*.tmp'):
            if path.is_file() and not path.is_symlink():path.unlink()
        prior=root/'context.json'
        if prior.exists():
            try:old=read_envelope(prior)
            except (OSError,ValueError,TypeError,KeyError):old={}
            if old!=context:
                for path in root.glob('????-??-??.json'):
                    if path.is_file() and not path.is_symlink():path.unlink()
        targets={prior:context,root/(doc['date']+'.json'):doc}
        sizes={p:p.stat().st_size for r in directory.parent.glob('*/.dated-work-v1') if not r.is_symlink() and not r.parent.is_symlink() for p in r.glob('*.json') if p.is_file() and not p.is_symlink()}
        new={p:len(cp.encoded(envelope(value))) for p,value in targets.items()}
        if len(set(sizes)|set(new))>MAX_FILES or sum(sizes.values())-sum(sizes.get(p,0) for p in new)+sum(new.values())>MAX_TOTAL:raise ValueError('date work spool full')
        if not prior.exists() or old!=context:_atomic(prior,context)
        # Context switch before date is safe: absent/old documents cannot assemble.
        _atomic(root/(doc['date']+'.json'),doc)
        for path in (root,directory):
            fd=os.open(path,os.O_RDONLY)
            try:os.fsync(fd)
            finally:os.close(fd)


def load_window(directory,line_id,namespace,anchor,days,now,retain_prior=False,**policy):
    directory=Path(directory);root=work_root(directory)
    with open(directory.parent/'.dated-work-spool.lock','a') as lock:
        fcntl.flock(lock,fcntl.LOCK_SH|fcntl.LOCK_NB)
        context=read_envelope(root/'context.json');check_context(context,line_id,namespace)
        docs=[];stops={}
        prior_date=(anchor-dt.timedelta(days=1)).isoformat();prior_path=root/(prior_date+'.json')
        if retain_prior or prior_path.exists():
            previous=read_envelope(prior_path);snap=previous['snapshot']
            overlaps=any(instant(a['dtHora']).astimezone(cp.ZONE).date()>=anchor for entry in snap['trips'] for a in entry['arrivals'])
            if overlaps:
                snap=check_date(previous,context,line_id,namespace,prior_date,anchor,days,now,prior_day=True,**policy)
                docs.append(previous)
                for stop in snap['stops']:stops[stop['iIdParada']]=stop
            elif retain_prior:raise ValueError('Previous overnight evidence would be lost')
        for offset in range(days):
            date=(anchor+dt.timedelta(days=offset)).isoformat();doc=read_envelope(root/(date+'.json'))
            snap=check_date(doc,context,line_id,namespace,date,anchor,days,now,**policy)
            for stop in snap['stops']:
                sid=stop['iIdParada']
                if sid in stops and stops[sid]!=stop:raise ValueError('date work stop metadata changed across dates')
                stops[sid]=stop
            docs.append(doc)
        return context,docs,stops
