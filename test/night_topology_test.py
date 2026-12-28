import datetime as dt
import importlib.util
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'feeds'))
import static_checkpoint as cp
import static_date_work as work
import night_topology as night

ROOT=Path(__file__).resolve().parents[1]/'feeds';spec=importlib.util.spec_from_file_location('gen',ROOT/'generate-line.py');gen=importlib.util.module_from_spec(spec);spec.loader.exec_module(gen)
NOW=dt.datetime(2026,12,26,1,tzinfo=dt.timezone.utc).timestamp();ROUTE='synthetic-route'

class NightTopologyTest(unittest.TestCase):
    def test_invalid_time_is_rejected_also_without_a_state_file(self):
        with tempfile.TemporaryDirectory() as root:
            self.assertEqual(night.state(root,NOW)['events'],{})
            for bad in (float('nan'),float('inf'),None):
                with self.assertRaises((ValueError,OverflowError,TypeError)):night.state(root,bad)
    def test_same_night_true_receipt_and_next_day_miss(self):
        with tempfile.TemporaryDirectory() as root,patch.dict(os.environ,{'LINE_STATIC_EDF_TOPOLOGY_NIGHT_CACHE_ENABLED':'true'}):
            with patch.object(gen.time,'time',return_value=NOW),patch.object(gen,'get',return_value=([{'key':1}],NOW,'refreshed')) as physical:
                self.assertEqual(gen.dated_topology('local','geometry',root,{'routeAppId':ROUTE}),[{'key':1}]);self.assertEqual(physical.call_count,1)
            with patch.object(gen.time,'time',return_value=NOW+5*3600),patch.object(gen,'get',side_effect=AssertionError('unneeded physical call')):
                self.assertEqual(gen.dated_topology('local','geometry',root,{'routeAppId':ROUTE}),[{'key':1}])
            with patch.object(gen.time,'time',return_value=NOW+6*3600),patch.object(gen,'get',return_value=([{'key':2}],NOW,'fresh')):
                with self.assertRaises(gen.LocalStaticDeferred):gen.dated_topology('local','geometry',root,{'routeAppId':ROUTE})
            with patch.object(gen.time,'time',return_value=NOW+86400),patch.object(gen,'get',return_value=([{'key':3}],NOW+86400,'refreshed')):
                self.assertEqual(gen.dated_topology('local','geometry',root,{'routeAppId':ROUTE}),[{'key':3}])
    def test_contradiction_invalidates_exact_keys_and_rejects_old_local_cache(self):
        with tempfile.TemporaryDirectory() as root,patch.dict(os.environ,{'LINE_STATIC_EDF_TOPOLOGY_NIGHT_CACHE_ENABLED':'true'}):
            params={'routeAppId':ROUTE};other={'routeAppId':'other'}
            with patch.object(gen.time,'time',return_value=NOW),patch.object(gen,'get',return_value=([{'old':1}],NOW,'refreshed')):
                for name,p in [('routes',None),('stops',None),('geometry',params),('geometry',other)]:gen.dated_topology('local',name,root,p)
            event={'lineId':'line','date':'2026-12-26','route':ROUTE,'kind':'arrival','tripId':'trip','signature':cp.digest(['same trip date, changed stop sequence'])};changed=NOW+100
            with patch.object(gen.time,'time',return_value=changed):
                with self.assertRaises(gen.LocalStaticDeferred):gen.invalidate_night(root,event,changed)
            directory=Path(root)/'edf-topology-night-v1';s=night.state(directory,changed)
            self.assertEqual(night.floors(s),{night.key('routes'):changed,night.key('stops'):changed,night.key('geometry',params):changed})
            with patch.object(gen.time,'time',return_value=changed+1),patch.object(gen,'get',return_value=([{'old':1}],NOW,'fresh')):
                with self.assertRaises(gen.LocalStaticDeferred):gen.dated_topology('local','geometry',root,params)
                self.assertEqual(gen.dated_topology('local','geometry',root,other),[{'old':1}])
            with patch.object(gen.time,'time',return_value=changed+2),patch.object(gen,'get',return_value=([{'new':2}],changed+2,'refreshed')):
                self.assertEqual(gen.dated_topology('local','geometry',root,params),[{'new':2}])
                # Same contradiction cannot restart an endless invalidation loop.
                gen.invalidate_night(root,event,changed)
            self.assertEqual(list(night.state(directory,changed+2)['events']),[night.event_key(event)])
    def test_exact_same_trip_stop_sequence_change_and_geometry_epoch(self):
        import copy
        from static_date_work_test import CONTEXT,LINE,DAY,doc
        prior=(ROUTE,((0,'a'),(1,'b')),NOW);known={'a':{},'b':{},'c':{}}
        same=[{'iOrden':0,'iIdParada':'a'},{'iOrden':1,'iIdParada':'b'}]
        moved=[{'iOrden':0,'iIdParada':'a'},{'iOrden':1,'iIdParada':'c'}]
        self.assertIsNone(night.arrival_contradiction(str(DAY),ROUTE,'t',same,known,prior,NOW+1))
        self.assertIsNotNone(night.arrival_contradiction(str(DAY),ROUTE,'t',moved,known,prior,NOW+1))
        self.assertIsNone(night.arrival_contradiction(str(DAY),'other','t',moved,known,prior,NOW+1))
        self.assertIsNotNone(night.arrival_contradiction(str(DAY),ROUTE,'t',moved,{'a':{}},None,NOW+1))
        with tempfile.TemporaryDirectory() as t:
            directory=Path(t)/LINE;day2=DAY+dt.timedelta(days=1);work.save_date(directory,CONTEXT,doc(DAY),DAY,2,doc(DAY)['listReceivedAt']['route'])
            new=copy.deepcopy(CONTEXT);new['geometry']['route'][0]['dLat']+=.01;new['fingerprint']=work.topology_fingerprint(new['line'],new['operator'],new['routes'],new['geometry']);d=doc(day2);d['fingerprint']=new['fingerprint'];d['snapshot']['trips'][0]['shape']=new['geometry']['route']
            work.save_date(directory,new,d,DAY,2,d['listReceivedAt']['route']);self.assertFalse((work.work_root(directory)/(str(DAY)+'.json')).exists());self.assertTrue((work.work_root(directory)/(str(day2)+'.json')).exists())
    def test_actual_date_worker_changed_source_stop_refreshes_once_and_quarantines_old_geometry_context(self):
        import types,collections,shutil,contextlib,io
        lid='00000000-0000-4000-8000-000000000001';rid='00000000-0000-4000-8000-000000000011';a='00000000-0000-4000-8000-000000000021';b='00000000-0000-4000-8000-000000000022';c='00000000-0000-4000-8000-000000000023';tid='00000000-0000-4000-8000-000000000031'
        day=dt.date(2026,12,26);d1=str(day);d2=str(day+dt.timedelta(days=1));clock=[NOW];physical=collections.Counter();changed=[False]
        line={'iIdLinea':lid,'sCodigoPublico':'T','sDenominacion':'Fixture','iIdFlota':'OP','ltIdOperador':['OP'],'iColor':0x112233};route={'iIdLinea':lid,'iIdLineaTrayecto':rid,'sDenominacion':'Fixture route','sTextoPI':'Fixture terminus'};op={'iIdOperator':'OP','sName':'Fixture operator'}
        def stop(i,lat):return {'iIdParada':i,'sDenominacion':i,'dLat':lat,'dLong':-3}
        def fetch(base,name,params=None,receipt=False,proof=False):
            clock[0]+=1;physical[name]+=1;params=params or {};date=params.get('date');last=c if changed[0] else b;stops=[stop(a,40),stop(last,40.02 if changed[0] else 40.01)]
            values={'lines':[line],'routes':[route],'operators':[op],'stops':stops,'geometry':[{'dLat':x['dLat'],'dLong':x['dLong']} for x in stops]}
            if name=='trips':data=[{'iIdExpedicion':tid,'iIdLineaTrayecto':rid,'dtHora':date+'T10:00:00Z','dtHoraLlegada':date+'T10:10:00Z'}]
            elif name=='arrivals':data=[{'iIdParada':a,'iOrden':0,'dtHora':date+'T10:00:00Z'},{'iIdParada':last,'iOrden':1,'dtHora':date+'T10:10:00Z'}]
            else:data=values[name]
            if proof:return data,clock[0],'refreshed'
            return (data,clock[0]) if receipt else data
        env={'LINE_STATIC_MODE':'incremental','LINE_STATIC_CHECKPOINT_ENABLED':'true','LINE_STATIC_DATE_WORK_ENABLED':'true','LINE_STATIC_EDF_ENABLED':'true','LINE_STATIC_EDF_TOPOLOGY_NIGHT_CACHE_ENABLED':'true','LINE_STATIC_SOURCE_NAMESPACE':'fixture','LINE_CROSS_DATE_REUSE_ENABLED':'false'}
        with tempfile.TemporaryDirectory() as root,patch.dict(os.environ,env),patch.object(gen,'get',side_effect=fetch),patch.object(gen,'time',types.SimpleNamespace(time=lambda:clock[0],monotonic=lambda:clock[0],sleep=lambda _:None)):
            opts=types.SimpleNamespace(line=lid,start_date=d1,days=2,base_url='offline',output=root,operator='OP',short_name=None,workers=1,collect_date=d1,assemble_dates=False)
            with contextlib.redirect_stdout(io.StringIO()):gen.generate(opts);opts.collect_date=d2;gen.generate(opts)
            directory=Path(root)/lid;old=work.read_envelope(work.work_root(directory)/(d1+'.json'));assert old['snapshot']['trips'][0]['arrivals'][-1]['iIdParada']==b
            # Simulate eviction of exact raw receipts; the previous fully validated dated
            # document remains unchanged, so the next exact fetch can observe change.
            shutil.rmtree(directory/'.exact-checkpoints-v1'/d1);changed[0]=True;opts.collect_date=d1;before=physical.copy()
            with contextlib.redirect_stdout(io.StringIO()),self.assertRaises(gen.LocalStaticDeferred):gen.generate(opts)
            self.assertEqual(work.read_envelope(work.work_root(directory)/(d1+'.json')),old);self.assertEqual(physical['geometry'],before['geometry'])
            import static_edf as edf
            ns=cp.source_namespace('offline','fixture');plan=edf.plan(root,[{'lineId':lid}],ns,day,2,clock[0],gen.date_work_policy())
            self.assertFalse(plan['ready']);self.assertTrue(any(j.date==d1 and j.reason.startswith('topology_') for j in plan['jobs']))
            with contextlib.redirect_stdout(io.StringIO()):gen.generate(opts)
            new=work.read_envelope(work.work_root(directory)/(d1+'.json'));self.assertEqual(new['snapshot']['trips'][0]['arrivals'][-1]['iIdParada'],c);self.assertNotEqual(new['fingerprint'],old['fingerprint']);self.assertFalse((work.work_root(directory)/(d2+'.json')).exists());self.assertFalse((directory/'current').exists())
            self.assertEqual(physical['geometry']-before['geometry'],1);self.assertEqual(physical['routes']-before['routes'],1);self.assertEqual(physical['stops']-before['stops'],1);self.assertEqual(physical['lines']-before['lines'],0);self.assertEqual(physical['operators']-before['operators'],0)
    def test_guard_persists_midnight_and_requeues_exact_date_and_shared_stop(self):
        import copy
        from static_date_work_test import CONTEXT,LINE,NS,DAY,doc
        day2=DAY+dt.timedelta(days=1);event={'lineId':LINE,'date':str(day2),'route':'route','kind':'arrival','tripId':'trip','signature':night.sequence_hash(doc(day2)['snapshot']['trips'][0]['arrivals'])}
        with tempfile.TemporaryDirectory() as t:
            directory=night.root(t,NS);directory.mkdir(parents=True);floor=NOW+1
            self.assertTrue(night.invalidate(directory,night.state(directory,floor),event,floor,floor))
            # Midnight does not discard an unresolved service-date event.
            self.assertIn(night.event_key(event),night.state(directory,NOW+86400)['events'])
            with patch.dict(os.environ,{night.FLAG:'false'}):self.assertIsNotNone(night.active_guard(t,NS,floor))
            g=night.CohortGuard(t,NS,floor);self.assertEqual(g.check(doc(day2),CONTEXT),'topology_contradiction_pending')
            actual=doc(day2,at=NOW);new_at=floor+1
            stops=actual['snapshot']['stops'];route=CONTEXT['routes'];geo=CONTEXT['geometry']['route']
            for k,data in [(night.key('stops'),stops),(night.key('routes'),route),(night.key('geometry',{'routeAppId':'route'}),geo)]:work._atomic(directory/(k+'.json'),{'key':k,'receivedAt':new_at,'data':data})
            g=night.CohortGuard(t,NS,new_at);self.assertEqual(g.check(actual,CONTEXT),'topology_contradiction_schedule')
            actual['arrivalReceivedAt']['trip']=new_at;self.assertIsNone(g.check(actual,CONTEXT))
            changed=copy.deepcopy(stops);changed[0]['sDenominacion']='Changed official metadata';k=night.key('stops');work._atomic(directory/(k+'.json'),{'key':k,'receivedAt':new_at+1,'data':changed})
            other=copy.deepcopy(CONTEXT);other['line']['iIdLinea']='other-line';other['routes'][0]['iIdLinea']='other-line';other['routes'][0]['iIdLineaTrayecto']='other-route'
            g=night.CohortGuard(t,NS,new_at+1);self.assertEqual(g.check(actual,other),'topology_stop_metadata_changed')
    def test_unresolved_past_event_not_dropped_and_compare_clear_only_verified(self):
        event={'lineId':'line','date':'2026-12-26','route':'r','kind':'arrival','tripId':'t','signature':cp.digest(['a','b'])}
        with tempfile.TemporaryDirectory() as t:
            directory=night.root(t,'namespace');directory.mkdir(parents=True);key=night.event_key(event)
            night.invalidate(directory,night.state(directory,NOW),event,NOW,NOW);old=night.state(directory,NOW)['events']
            later=NOW+3*86400;self.assertIn(key,night.state(directory,later)['events'])
            newer=dict(event,signature=cp.digest(['a','c']));night.invalidate(directory,night.state(directory,later),newer,later,later);current=night.state(directory,later)['events']
            night.resolve_completed(t,'namespace',old,later);self.assertEqual(night.state(directory,later)['events'],current)
            night.resolve_completed(t,'namespace',current,later);self.assertEqual(night.state(directory,later)['events'],{})
    def test_global_stop_floor_still_blocks_other_selected_line_and_shared_lock(self):
        import fcntl
        from static_date_work_test import CONTEXT,LINE,NS,DAY,doc
        event={'lineId':'unselected-line','date':str(DAY),'route':'unselected-route','kind':'arrival','tripId':'trip','signature':cp.digest(['a','b'])}
        with tempfile.TemporaryDirectory() as t:
            directory=night.root(t,NS);directory.mkdir(parents=True);night.invalidate(directory,night.state(directory,NOW),event,NOW,NOW)
            g=night.CohortGuard(t,NS,NOW);self.assertEqual(g.check(doc(DAY,at=NOW),CONTEXT),'topology_contradiction_pending')
            k=night.key('stops');work._atomic(directory/(k+'.json'),{'key':k,'receivedAt':NOW+1,'data':doc(DAY,at=NOW)['snapshot']['stops']})
            g=night.CohortGuard(t,NS,NOW+1);self.assertIsNone(g.check(doc(DAY,at=NOW),CONTEXT));self.assertEqual(g.resolvable({LINE},str(DAY)),{})
            with night.lock_guard(t,NS):
                with open(directory/'.cache.lock','a') as other:
                    with self.assertRaises(BlockingIOError):fcntl.flock(other,fcntl.LOCK_EX|fcntl.LOCK_NB)
    def test_line_pointer_cannot_swap_after_contradiction_arrives_at_final_lock(self):
        import contextlib,types,json
        from static_date_work_test import CONTEXT,LINE,NS,DAY,doc
        with tempfile.TemporaryDirectory() as t:
            directory=Path(t)/LINE;old=directory/'generations'/'g0';old.mkdir(parents=True);(old/'manifest.json').write_text(json.dumps({'lineId':LINE,'generationId':'g0','dateTo':str(DAY),'counts':[]}));(directory/'current').symlink_to(old)
            args=types.SimpleNamespace(output=t,days=1,operator=None,short_name=None,base_url='offline');d=doc(DAY);stops={s['iIdParada']:s for s in d['snapshot']['stops']};acquired=[False]
            @contextlib.contextmanager
            def lock(*a):
                acquired[0]=True;yield
            def stage(path,*a):(path/'gtfs-static.zip').write_bytes(b'fixture')
            fake=types.SimpleNamespace(check=lambda *a:'topology_contradiction_pending')
            with patch.object(gen,'require_date_work',return_value=NS),patch.object(gen,'date_work_policy',return_value={'list_all':False}),patch.object(gen.date_work,'load_window',return_value=(CONTEXT,[d],stops)),patch.object(gen,'assemble_static',side_effect=stage),patch.object(gen.subprocess,'run'),patch.object(gen.night,'lock_guard',side_effect=lock),patch.object(gen.night,'active_guard',side_effect=lambda *a:fake if acquired[0] else None):
                with self.assertRaisesRegex(ValueError,'contradiction unresolved'):gen.assemble_date_window(args,LINE,DAY)
            self.assertEqual((directory/'current').resolve(),old.resolve());self.assertEqual(list((directory/'generations').iterdir()),[old])
    def test_metadata_cache_remains_one_hour_and_cache_only_never_fetches(self):
        with tempfile.TemporaryDirectory() as root,patch.dict(os.environ,{night.FLAG:'true'}):
            with patch.object(gen.time,'time',return_value=NOW),patch.object(gen,'get',return_value=([{'key':1}],NOW,'refreshed')):
                self.assertEqual(gen.dated_topology('local','stops',root,return_receipt=True),([{'key':1}],NOW));gen.dated_topology('local','stops',root)
            with patch.object(gen.time,'time',return_value=NOW+3601),patch.object(gen,'get',side_effect=AssertionError('cache-only source')):
                self.assertEqual(gen.dated_topology('local','stops',root),[{'key':1}])
                with self.assertRaises(gen.LocalStaticDeferred):gen.dated_topology('local','stops',root,return_receipt=True,cache_only=True)
    def test_source_receipt_floor_expiry_not_mtime(self):
        self.assertFalse(night.usable(NOW,NOW+3600,NOW+1));self.assertFalse(night.usable(NOW,NOW+3600,NOW));self.assertTrue(night.usable(NOW+1,NOW+3600,NOW));self.assertFalse(night.usable(NOW,NOW+86400,NOW))
if __name__=='__main__':unittest.main()
