import datetime as dt
import json
from pathlib import Path
import tempfile
import unittest
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'feeds'))
import static_edf as edf
import static_date_work as work
from static_date_work_test import doc,CONTEXT,NS,DAY,NOW

L1='00000000-0000-4000-8000-000000000001';L2='00000000-0000-4000-8000-000000000002'
LINES=[{'lineId':L1,'operatorId':'OP','shortName':'T'},{'lineId':L2,'operatorId':'OP','shortName':'T'}]

def material(lid,day,at=NOW,overnight=False,empty=False):
    import copy
    c=copy.deepcopy(CONTEXT);c['line']['iIdLinea']=lid;c['routes'][0]['iIdLinea']=lid
    c['fingerprint']=work.topology_fingerprint(c['line'],c['operator'],c['routes'],c['geometry'])
    d=doc(day,at,overnight,empty);d['snapshot']['line']=c['line'];d['fingerprint']=c['fingerprint']
    return c,d

def save(root,lid,date,at=NOW,empty=False,overnight=False,anchor=DAY,days=3):
    c,d=material(lid,date,at,overnight,empty);work.save_date(Path(root)/lid,c,d,anchor,days,at)

class EDFTest(unittest.TestCase):
    def test_local_wait_does_not_become_provider_cooldown(self):
        import importlib.util,io,os,urllib.error
        from unittest.mock import patch
        spec=importlib.util.spec_from_file_location('gen',Path(__file__).resolve().parents[1]/'feeds/generate-line.py');gen=importlib.util.module_from_spec(spec);spec.loader.exec_module(gen)
        class Response(io.BytesIO):
            pass
        err=urllib.error.HTTPError('http://127.0.0.1:3102/trips',429,'wait',{'X-Origin-Admission':'static_wait','Retry-After':'1'},io.BytesIO(b'{"error":"origin_static_priority"}'))
        class Open:
            def __init__(self):self.calls=0
            def open(self,*a,**kw):
                self.calls+=1
                if self.calls==1:raise err
                return Response(b'{"data":[]}')
        opener=Open()
        with patch.dict(os.environ,{'LINE_STATIC_EDF_ENABLED':'true','LINE_STATIC_EDF_DEADLINE_UNIX':str(NOW+100),'LINE_REQUEST_INTERVAL_MS':'0'}),patch.object(gen.time,'time',return_value=NOW),patch.object(gen.time,'sleep') as sleep,patch.object(gen.urllib.request,'build_opener',return_value=opener):
            self.assertEqual(gen.get('http://127.0.0.1:3102','trips'),[]);self.assertEqual(opener.calls,2);self.assertTrue(any(c.args==(1.0,) for c in sleep.call_args_list))
            provider=urllib.error.HTTPError('http://127.0.0.1:3102/trips',429,'provider',{'Retry-After':'90'},io.BytesIO(b'{}'))
            opener.open=lambda *a,**kw:(_ for _ in ()).throw(provider)
            with self.assertRaises(gen.RateLimited):gen.get('http://127.0.0.1:3102','trips')
            with self.assertRaises(ValueError):gen.get('https://outside.test','trips')
    def test_coordinator_requires_authority_window_and_local_defer_is_not_provider_cooldown(self):
        import importlib.util,types
        spec=importlib.util.spec_from_file_location('coordinator',Path(__file__).resolve().parents[1]/'feeds/static-deadline-scheduler.py');co=importlib.util.module_from_spec(spec);spec.loader.exec_module(co)
        with tempfile.TemporaryDirectory() as root:
            calls=[]
            def run(args,**kw):calls.append((args,kw));return types.SimpleNamespace(returncode=79)
            b={'mode':'rate','available':True,'blocked':False,'cooldownUntil':0,'staticRate':{'enabled':True,'windowOpen':False,'startHour':12,'endHour':14}}
            self.assertFalse(co.run_pass(root,[LINES[0]],NS,{},3,'local',clock=lambda:NOW,read_budget=lambda _:b,execute=run));self.assertEqual(calls,[])
            b['staticRate']['windowOpen']=True
            b['access']={'staticBlocked':True,'realtimeAllowed':True}
            self.assertFalse(co.run_pass(root,[LINES[0]],NS,{},3,'local',clock=lambda:NOW,read_budget=lambda _:b,execute=run));self.assertEqual(calls,[])
            b.pop('access')
            self.assertFalse(co.run_pass(root,[LINES[0]],NS,{},3,'local',clock=lambda:NOW,read_budget=lambda _:b,execute=run));self.assertEqual(len(calls),1)
            self.assertEqual(calls[0][0][-2:],['--collect-date',str(DAY)]);self.assertGreater(float(calls[0][1]['env']['LINE_STATIC_EDF_DEADLINE_UNIX']),NOW)
            st=work.read_envelope(Path(root)/'.static-edf-state.json');self.assertEqual(next(iter(st['attempts'].values()))['status'],'local_wait');self.assertFalse((Path(root)/'.origin-cooldown.json').exists())
    def test_topology_exact_receipt_cache_mtime_not_freshness(self):
        import importlib.util,os
        from unittest.mock import patch
        spec=importlib.util.spec_from_file_location('gen',Path(__file__).resolve().parents[1]/'feeds/generate-line.py');gen=importlib.util.module_from_spec(spec);spec.loader.exec_module(gen)
        with tempfile.TemporaryDirectory() as root:
            with patch.object(gen.time,'time',return_value=NOW),patch.object(gen,'get',return_value=([{'key':1}],NOW,'refreshed')) as physical:
                self.assertEqual(gen.dated_topology('local','geometry',root,{'routeAppId':'a'}),[{'key':1}]);self.assertEqual(gen.dated_topology('local','geometry',root,{'routeAppId':'a'}),[{'key':1}]);self.assertEqual(physical.call_count,1)
            for path in (Path(root)/'edf-topology-v1').glob('*.json'):os.utime(path,None)
            with patch.object(gen.time,'time',return_value=NOW+3601),patch.object(gen,'get',return_value=([{'key':2}],NOW+3601,'refreshed')) as physical:
                self.assertEqual(gen.dated_topology('local','geometry',root,{'routeAppId':'a'}),[{'key':2}]);self.assertEqual(physical.call_count,1)
            with patch.object(gen.time,'time',return_value=NOW+7202),patch.object(gen,'get',return_value=([{'key':3}],NOW+7202,'unknown')):
                with self.assertRaises(ValueError):gen.dated_topology('local','geometry',root,{'routeAppId':'a'})
    def test_exact_ready_no_early_renew_and_missing_edge(self):
        with tempfile.TemporaryDirectory() as root:
            for lid in (L1,L2):
                for i in range(3):save(root,lid,DAY+dt.timedelta(days=i),empty=i==1)
            p=edf.plan(root,LINES,NS,DAY,3,NOW+10,{})
            self.assertTrue(p['ready']);self.assertEqual(len(p['valid']),6);self.assertEqual(len(p['fingerprints']),2)
            self.assertEqual(p['jobs'],[])
            (Path(root)/L2/'.dated-work-v1'/str(DAY+dt.timedelta(days=2))).with_suffix('.json').unlink()
            p=edf.plan(root,LINES,NS,DAY,3,NOW+10,{})
            self.assertFalse(p['ready']);self.assertEqual([(j.line_id,j.reason) for j in p['jobs']],[(L2,'near_service')])
    def test_day_rollover_and_missing_prior_overnight(self):
        with tempfile.TemporaryDirectory() as root:
            for lid in (L1,L2):
                save(root,lid,DAY,overnight=True)
                save(root,lid,DAY+dt.timedelta(days=1));save(root,lid,DAY+dt.timedelta(days=2))
            p=edf.plan(root,LINES,NS,DAY+dt.timedelta(days=1),3,NOW+86400,{})
            self.assertFalse(p['ready']);self.assertEqual(len(p['jobs']),6)
            # preserve explicit prior overnight material when it is still actual
            self.assertTrue(any(x['date']==str(DAY) for x in p['valid']))
            self.assertTrue(all(j.date!=str(DAY) for j in p['jobs']))
    def test_journal_defers_not_completion_and_restart(self):
        with tempfile.TemporaryDirectory() as root:
            p=edf.plan(root,LINES,NS,DAY,3,NOW,{})
            self.assertEqual(len(p['jobs']),6)
            with edf.Journal(root,p['signature']) as j:
                x=j.next(p['jobs'],NOW);j.record(x,NOW,'attempted',NOW+20)
                with self.assertRaises(BlockingIOError):
                    with edf.Journal(root,p['signature']):pass
            with edf.Journal(root,p['signature']) as j:
                q=edf.plan(root,LINES,NS,DAY,3,NOW+1,{},j.state['attempts']);self.assertEqual(len(q['jobs']),6)
                y=j.next(q['jobs'],NOW+1);self.assertNotEqual(y.key,x.key);j.record(y,NOW+1,'local_wait',NOW+7)
            with edf.Journal(root,p['signature']) as j:
                self.assertEqual(j.state['attempts'][y.key]['status'],'local_wait')
            # Fresh cohort changes reset schedule metadata, not receipt proof.
            q=edf.plan(root,LINES,'new',DAY,3,NOW,{})
            with edf.Journal(root,q['signature']) as j:self.assertEqual(j.state['attempts'],{})
    def test_shared_optional_promotion_cap_restart(self):
        with tempfile.TemporaryDirectory() as t:
            p=edf.Promotions(t,NS,'topology',DAY,5,['r'],2,[])
            p.mark('r');assert p.claim('r',str(DAY));assert p.claim('r',str(DAY+dt.timedelta(days=1)))
            q=edf.Promotions(t,NS,'topology',DAY,5,['r'],2,[])
            self.assertTrue(q.claim('r',str(DAY)));self.assertFalse(q.claim('r',str(DAY+dt.timedelta(days=2))));self.assertEqual(q.remaining(),set())
            z=edf.Promotions(t,'different','topology',DAY,5,['r'],2,[])
            self.assertFalse(z.claim('r',str(DAY)));self.assertEqual(z.active(),set())
    def test_common_all_empty_far_edge_does_not_claim_horizon(self):
        with tempfile.TemporaryDirectory() as root:
            for lid in (L1,L2):
                for i in range(7):save(root,lid,DAY+dt.timedelta(days=i),empty=i==6,days=7)
            p=edf.plan(root,LINES,NS,DAY,7,NOW,{})
            self.assertFalse(p['ready']);self.assertEqual(p['jobs'],[]);self.assertEqual(p['blockers'],[('cohort','all_empty_edge_horizon_unverified')])
    def test_exact_empty_whole_line_is_not_exportable(self):
        with tempfile.TemporaryDirectory() as root:
            for i in range(3):save(root,L1,DAY+dt.timedelta(days=i),empty=True)
            p=edf.plan(root,[LINES[0]],NS,DAY,3,NOW,{})
            self.assertFalse(p['ready']);self.assertEqual(p['jobs'],[]);self.assertEqual(p['blockers'],[(L1,'no_trips_in_complete_window')])
    def test_dst_deadlines_and_no_aggregate_without_cohort(self):
        a=dt.date(2027,3,28);b=dt.date(2027,10,31)
        self.assertEqual(edf.midnight(a+dt.timedelta(days=1))-edf.midnight(a),23*3600)
        self.assertEqual(edf.midnight(b+dt.timedelta(days=1))-edf.midnight(b),25*3600)
        with tempfile.TemporaryDirectory() as root:
            for lid in (L1,L2):(Path(root)/lid).mkdir()
            agg=Path(root)/'aggregate';agg.mkdir();pointer=agg/'current.json';pointer.write_text('{"generationId":"last-good"}')
            p=edf.plan(root,LINES,NS,DAY,3,NOW,{})
            with self.assertRaisesRegex(ValueError,'complete common cohort'):edf.assemble_aggregate(root,LINES,NS,DAY,3,lambda:NOW,{},p['signature'])
            self.assertEqual(json.loads(pointer.read_text())['generationId'],'last-good')
if __name__=='__main__':unittest.main()
