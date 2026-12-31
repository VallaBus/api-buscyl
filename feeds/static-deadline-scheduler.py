#!/usr/bin/env python3
"""Experimental EDF coordinator. Explicit opt-in; shared local origin authority only."""
import argparse
import datetime as dt
import fcntl
import hashlib
import contextlib
import re
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import signal
import sys
import time
import urllib.parse
import urllib.request
import static_edf as edf
import static_checkpoint as cp
import night_topology as night
import static_adaptive as adapt
from gtfs_static import _atomic_bytes

ROOT=Path(__file__).resolve().parent

def load_module(name,file):
    spec=importlib.util.spec_from_file_location(name,ROOT/file);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module


def local_status(base):
    p=urllib.parse.urlparse(base)
    permitted={'127.0.0.1','::1','localhost',os.environ.get('HOST','127.0.0.1')}
    if p.scheme!='http' or p.hostname not in permitted or p.username or p.password or p.query or p.fragment or p.path not in ('','/'):raise ValueError('EDF requires exact local authority URL')
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self,*args,**kw):return None
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
    with opener.open(base.rstrip('/')+'/gtfs/status',timeout=5) as response:
        body=response.read(2*1024*1024+1)
    if len(body)>2*1024*1024:raise ValueError('oversized local status')
    budget=json.loads(body)['originBudget'];return budget


def authority_window(budget,now,adaptive=False):
    r=budget.get('staticRate') or {}
    if budget.get('mode')!='rate' or r.get('enabled') is not True:raise ValueError('shared static rate not explicitly enabled')
    if adaptive and r.get('adaptive') is not True:raise ValueError('adaptive origin authority not configured')
    if not adaptive and r.get('adaptive') is True:raise ValueError('adaptive permit scheduler required')
    if budget.get('available') is not True or budget.get('blocked') or (budget.get('access') or {}).get('staticBlocked') is True or (budget.get('cooldownUntil') or 0)>now*1000 or r.get('configuredWindowOpen' if adaptive else 'windowOpen') is not True:return None
    end=r.get('endHour');start=r.get('startHour')
    if type(end) is not int or type(start) is not int or not 0<=start<end<=24:raise ValueError('invalid static rate window')
    current=dt.datetime.fromtimestamp(now,edf.ZONE);anchor=current.date()
    if not start<=current.hour<end:return None
    return edf.midnight(anchor+dt.timedelta(days=1)) if end==24 else dt.datetime.combine(anchor,dt.time(end),edf.ZONE).timestamp()


def command(row,anchor,days,directory,date=None):
    args=[sys.executable,str(ROOT/'generate-line.py'),'--line',row['lineId'],'--start-date',str(anchor),'--days',str(days),'--output',str(directory),'--workers','1']
    if row.get('operatorId'):args.extend(('--operator',row['operatorId']))
    if row.get('shortName'):args.extend(('--short-name',row['shortName']))
    args.extend(('--collect-date',date) if date else ('--assemble-dates',));return args


def _json(path,value):_atomic_bytes(path,(json.dumps(value,separators=(',',':'))+'\n').encode())


def status(directory,p,state,detail=None,aggregate_enabled=False):
    all_jobs=p.get('jobs',[]);expected=p.get('expectedLineIds',[]);stamp=dt.datetime.now(dt.timezone.utc).isoformat();anchor=p['anchor'];end=p['dateTo']
    values={'anchor':anchor,'dateTo':end,'signature':p.get('signature'),'state':state,'checkedAt':stamp,
        'readyDates':len(p.get('valid',[])),'pendingDates':len(all_jobs),'noncollectable':sum(not j.collectable for j in all_jobs),'blockers':p.get('blockers',[]),'changedLines':len(p.get('changed',{})), 'expectedLines':len(expected),'verifiedLines':len(p.get('fingerprints',{}))}
    values['semanticTimingDeferred']=p.get('semanticTimingDeferred',0)
    values['semanticTimingRetryAt']=p.get('semanticTimingRetryAt')
    if detail:values['detail']=detail
    _json(Path(directory)/'.static-edf-status.json',values)
    line_status={};coverage=[];dates={str(dt.date.fromisoformat(anchor)+dt.timedelta(days=i)) for i in range((dt.date.fromisoformat(end)-dt.date.fromisoformat(anchor)).days+1)}
    for lid in expected:
        m={}
        try:m=json.loads((Path(directory)/lid/'current/manifest.json').read_text())
        except (OSError,ValueError,TypeError):pass
        counts={c['date']:c['trips'] for c in m.get('counts',[]) if isinstance(c,dict) and 'date'in c and 'trips'in c};complete=dates<=set(counts)
        verified=bool(complete and m.get('dateWork',{}).get('digest')==p.get('fingerprints',{}).get(lid) and lid in p.get('fingerprints',{}))
        line_status[lid]={'date':anchor,'updatedAt':stamp,'status':'published' if verified else 'deferred','verifiedDates':sum(x['lineId']==lid for x in p.get('valid',[]))}
        coverage.append({'lineId':lid,'dateFrom':m.get('dateFrom'),'dateTo':m.get('dateTo'),'missingDates':sorted(dates-set(counts)),'emptyDates':sorted(d for d,c in counts.items() if not c)})
    _json(Path(directory)/'.scheduler-status.json',line_status);_json(Path(directory)/'.coverage.json',coverage)
    if aggregate_enabled:
        root=Path(directory)/'aggregate';root.mkdir(parents=True,exist_ok=True)
        out={'status':'published' if state=='published' else 'unchanged' if state=='unchanged' else 'failed' if state=='retained' else 'deferred','attemptedAt':stamp,'dateFrom':anchor,'dateTo':end,'expectedLineIds':expected,'availableLineIds':sorted(x for x,v in line_status.items() if v['status']=='published'),'errors':[]}
        if state in ('published','unchanged') and detail:out['generationId']=detail
        elif detail:out['errors']=[{'error':detail}]
        _json(root/'status.json',out)


def existing_cohort(directory,plan,metadata_enabled=False,adaptive_identity=None):
    try:
        root=Path(directory)/'aggregate';pointer=json.loads((root/'current.json').read_text());gid=pointer['generationId']
        if not re.fullmatch(r'[0-9a-f]{20}',gid):return None
        target=root/'generations'/gid;m=json.loads((target/'manifest.json').read_text());inputs=m['inputs']
        if adaptive_identity is not None and inputs.get('adaptivePolicyIdentity')!=adaptive_identity:return None
        if m['complete'] is not True or m['generationId']!=gid or inputs['edfCohort']!=plan['signature'] or inputs['datedFingerprints']!=plan['fingerprints'] or inputs['dateFrom']!=plan['anchor'] or inputs['dateTo']!=plan['dateTo']:return None
        digest=m['sha256']
        if hashlib.sha256((target/'gtfs-static.zip').read_bytes()).hexdigest()!=digest or sorted(m['lineIds'])!=sorted(plan['fingerprints']):return None
        if metadata_enabled:
            meta=load_module('stopmeta','stop-metadata.py');envelope=meta.json_file(root/'metadata'/(digest+'.json'),meta.MAX_METADATA_BYTES);proof=envelope['provenance'];doc=envelope['document']
            zip_ids=meta.current(directory,gid)[3];records=doc['stops'];ids=[r['stopId'] for r in records]
            if proof['generationId']!=gid or proof['feedSha256']!=digest or doc['feedSha256']!=digest or doc.get('schemaVersion')!=1 or proof['metadataSha256']!=meta.sha(meta.canonical(doc)) or proof['stopCount']!=m['tables']['stops.txt'] or len(records)!=proof['stopCount'] or len(ids)!=len(set(ids)) or set(ids)!=set(zip_ids) or any(set(r)!={'stopId','municipality'} or meta.clean_text(r['municipality'],128)!=r['municipality'] or not r['municipality'] for r in records):return None
        return gid
    except (OSError,ValueError,TypeError,KeyError):return None


def prepare_metadata(directory,base,namespace,deadline):
    """Use only genuine bulk receipts from same namespaced local authority.

    No publication yet. If window closed, cache-only or retain prior aggregate;
    if enabled and missing within window, at most the two existing bulk keys.
    """
    generator=load_module('edf_metadata_generator','generate-line.py');meta=load_module('edf_stop_metadata','stop-metadata.py')
    cache=str(Path(os.environ.get('LINE_SOURCE_CACHE_DIR',str(Path(directory)/'.source-cache')))/('dated-'+namespace))
    previous=os.environ.get('LINE_STATIC_EDF_DEADLINE_UNIX')
    if deadline is not None:os.environ['LINE_STATIC_EDF_DEADLINE_UNIX']=str(deadline)
    try:
        stops,s_at=generator.dated_topology(base,'stops',cache,return_receipt=True,cache_only=deadline is None)
        municipalities,m_at=generator.dated_topology(base,'municipalities',cache,return_receipt=True,cache_only=deadline is None)
    finally:
        if previous is None:os.environ.pop('LINE_STATIC_EDF_DEADLINE_UNIX',None)
        else:os.environ['LINE_STATIC_EDF_DEADLINE_UNIX']=previous
    # Separate actual source evidence, never refreshed by rebuilding a sidecar.
    if not all(cp.fresh(at,time.time(),3600,False) for at in (s_at,m_at)):raise ValueError('metadata physical receipts expired')
    receipts={'sourceNamespace':namespace,'stopsReceivedAt':s_at,'municipalitiesReceivedAt':m_at}
    def build(gid):
        if not all(cp.fresh(at,time.time(),3600,False) for at in (s_at,m_at)):raise ValueError('metadata physical receipts expired before publication')
        guard=night.active_guard(directory,namespace,time.time())
        if guard and s_at<=guard.floors.get(night.key('stops'),0):raise ValueError('metadata receipt precedes unresolved topology evidence')
        return meta.build(directory,stops,municipalities,generation_id=gid,source_receipts=receipts)
    return build


def run_pass(directory,rows,namespace,policy,days,base,clock=time.time,read_budget=local_status,execute=subprocess.run):
    """One permitted night pass. Shared physical authority, no private bucket.

    Adaptive mode grants a short permit only around exact eligible work; a
    durable selected aggregate witness ends bootstrap without a date reset.
    """
    now=clock();anchor=cp.day_key(now);signature=edf.cohort_key(rows,namespace,anchor,days,policy)
    rows=edf.selection(rows);by_id={row['lineId']:row for row in rows};directory=Path(directory)
    aggregate_enabled=os.environ.get('LINE_AGGREGATE_ENABLED')=='true';metadata_enabled=aggregate_enabled and os.environ.get('LINE_STOP_METADATA_ENABLED')=='true'
    with edf.Journal(directory,signature) as journal:
        adaptive=adapt.Adaptive(directory,rows,namespace,policy=policy,days=days,metadata=metadata_enabled,clock=clock) if adapt.enabled() else None
        def allowed(budget,now,needs):
            hard=authority_window(budget,now,adaptive is not None)
            if hard is None:return None,None
            if adaptive:
                window=adaptive.phase(now,needs)
                if window is None:return None,None
                phase,end=window
                return min(hard,end),(phase,min(hard,end))
            return hard,None
        def permit(window):return adaptive.authorize(window) if adaptive else contextlib.nullcontext()
        try:
            while cp.day_key(clock())==anchor:
                now=clock();plan=edf.plan(directory,rows,namespace,anchor,days,now,policy,journal.state['attempts'])
                deferrals=[journal.state['attempts'].get(j.key,{}) for j in plan['jobs']]
                deferrals=[v['notBefore'] for v in deferrals if v.get('status')=='semantic_timing' and v['notBefore']>now]
                plan['semanticTimingDeferred']=len(deferrals)
                plan['semanticTimingRetryAt']=dt.datetime.fromtimestamp(min(deferrals),dt.timezone.utc).isoformat() if deferrals else None
                if not night.enabled() and night.active_guard(directory,namespace,now):
                    status(directory,plan,'retained','night_guard_requires_resolution',aggregate_enabled);return False
                budget=read_budget(base)
                if plan['ready']:
                    current=existing_cohort(directory,plan,metadata_enabled,adaptive.identity if adaptive else None) if aggregate_enabled else None
                    if current:
                        if plan.get('resolvedEvents'):edf.resolve_verified_cohort(directory,rows,namespace,anchor,days,clock,policy,signature)
                        if adaptive:adaptive.mark_complete(current)
                        status(directory,plan,'unchanged',current,aggregate_enabled);return True
                    metadata_builder=None
                    if metadata_enabled:
                        # First try pure cached exact receipts; grant a permit only
                        # if missing metadata is needed for an otherwise-ready cohort.
                        if adaptive:
                            try:metadata_builder=prepare_metadata(directory,base,namespace,None)
                            except Exception:
                                deadline,window=allowed(budget,now,True)
                                if deadline is None:
                                    status(directory,plan,'retained','metadata_source_unavailable',aggregate_enabled);return False
                                try:
                                    with permit(window):metadata_builder=prepare_metadata(directory,base,namespace,deadline)
                                except Exception:
                                    status(directory,plan,'retained','metadata_source_unavailable',aggregate_enabled);return False
                        else:
                            deadline,_=allowed(budget,now,True)
                            try:metadata_builder=prepare_metadata(directory,base,namespace,deadline)
                            except Exception:
                                status(directory,plan,'retained','metadata_source_unavailable',aggregate_enabled);return False
                    # Local assembly only, exact cohort checked again under all locks at final publication.
                    for row in rows:
                        if cp.day_key(clock())!=anchor:return False
                        if execute(command(row,anchor,days,directory),check=False).returncode!=0:
                            status(directory,plan,'retained','line_assembly_failed',aggregate_enabled);return False
                    if not aggregate_enabled:
                        if plan.get('resolvedEvents'):edf.resolve_verified_cohort(directory,rows,namespace,anchor,days,clock,policy,signature)
                        status(directory,plan,'line_only_ready',aggregate_enabled=False);return True
                    try:
                        result=edf.assemble_aggregate(directory,rows,namespace,anchor,days,clock,policy,signature,metadata_builder,adaptive.identity if adaptive else None)
                        if adaptive:adaptive.mark_complete(result['generationId'])
                    except (ValueError,OSError,KeyError,TypeError):
                        status(directory,plan,'retained','aggregate_validation_failed',aggregate_enabled);return False
                    status(directory,plan,'published',result['generationId'],aggregate_enabled);return True
                job=journal.next(plan['jobs'],now)
                deadline,window=allowed(budget,now,job is not None)
                if job is None:
                    status(directory,plan,'retained','missing_or_deferred_evidence',aggregate_enabled);return False
                if deadline is None:
                    status(directory,plan,'paused_authority',aggregate_enabled=aggregate_enabled);return False
                status(directory,plan,'collecting',aggregate_enabled=aggregate_enabled)
                journal.record(job,now,'attempted',now+30)
                env=dict(os.environ,LINE_STATIC_EDF_DEADLINE_UNIX=str(deadline))
                with permit(window):result=execute(command(by_id[job.line_id],anchor,days,directory,job.date),check=False,env=env)
                after=clock();code=result.returncode
                if code==0:
                    journal.record(job,after,'returned',after+60);continue
                if code in (75,76,78,79):
                    journal.record(job,after,{75:'provider_cooldown',76:'blocked',78:'blocked',79:'local_wait'}[code],after+60);status(directory,plan,'paused_authority','worker_deferred',aggregate_enabled);return False
                if 81<=code<=87:
                    journal.record(job,after,'semantic_timing',max(after,edf.midnight(anchor+dt.timedelta(days=1))),timing_mask=code-80);continue
                journal.record(job,after,'failed',after+1800)
            return False
        finally:
            if adaptive:adaptive.close()


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--once',action='store_true');p.add_argument('--policy-identity',action='store_true',help='print fixed adaptive policy digest without source or state changes');args=p.parse_args()
    if os.environ.get('LINE_STATIC_EDF_ENABLED')!='true' or os.environ.get('ORIGIN_STATIC_RATE_ENABLED')!='true':raise ValueError('EDF coordinator explicitly disabled')
    scheduler=load_module('line_scheduler','line-scheduler.py');generator=load_module('generator','generate-line.py')
    if scheduler.line_selection.selection() is not None:raise ValueError('EDF experimental mode requires an explicit fixed local catalogue; dynamic selection remains on legacy scheduler')
    opts=type('Options',(),{'base_url':os.environ.get('LINE_SOURCE_URL','http://127.0.0.1:3102')})();namespace=generator.require_date_work(opts);policy=generator.date_work_policy()
    directory=Path(os.environ.get('LINE_DATA_DIR',str(ROOT.parent/'data/lines')));directory.mkdir(parents=True,exist_ok=True)
    days=int(os.environ.get('LINE_UPDATE_DAYS','31'))
    if args.policy_identity:
        if days!=31 or os.environ.get('LINE_AGGREGATE_ENABLED')!='true':raise ValueError('adaptive requires complete aggregate31')
        rows=edf.selection(scheduler.load_lines());print(adapt.identity(rows,namespace,days,policy,os.environ.get('LINE_STOP_METADATA_ENABLED')=='true'));return 0
    def terminate(signum,frame):raise SystemExit(128+signum)
    signal.signal(signal.SIGTERM,terminate);signal.signal(signal.SIGHUP,terminate)
    with open(directory/'.scheduler.lock','a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        while True:
            try:
                rows=scheduler.load_lines()
                if not rows:raise ValueError('EDF requires valid selected local catalogue')
                ok=run_pass(directory,rows,namespace,policy,days,opts.base_url)
            except (OSError,ValueError,TypeError,KeyError) as exc:
                print(f'EDF retained: {type(exc).__name__}',file=sys.stderr,flush=True);ok=False
            if args.once:return 0 if ok else 1
            time.sleep(60)

if __name__=='__main__':
    try:sys.exit(main())
    except (OSError,ValueError,TypeError,KeyError) as exc:
        print(f'EDF unavailable: {type(exc).__name__}',file=sys.stderr);sys.exit(1)
