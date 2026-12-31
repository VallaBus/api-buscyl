import datetime as dt,importlib.util,json,os,tempfile,types,unittest,uuid
from pathlib import Path
from unittest.mock import patch
from static_edf_test import save,material,NS,DAY,NOW
import static_edf as edf
import static_date_work as work
import static_checkpoint as cp
spec=importlib.util.spec_from_file_location('coordinator',Path(__file__).resolve().parents[1]/'feeds/static-deadline-scheduler.py');co=importlib.util.module_from_spec(spec);spec.loader.exec_module(co)
LINES=[{'lineId':str(uuid.UUID(int=i)),'operatorId':'OP','shortName':'T'} for i in range(1,18)];DEAD=LINES[0]['lineId']
def budget(open=True):return {'mode':'rate','available':True,'blocked':False,'cooldownUntil':0,'staticRate':{'enabled':True,'windowOpen':open,'startHour':12,'endHour':14}}
class Tests(unittest.TestCase):
 def test_no_retry_until_next_night_other_lines_continue(self):
  with tempfile.TemporaryDirectory() as t,patch.dict(os.environ,{'LINE_AGGREGATE_ENABLED':'true','LINE_STATIC_EDF_TOPOLOGY_NIGHT_CACHE_ENABLED':'false','LINE_STATIC_ADAPTIVE_ENABLED':'false'}):
   root=Path(t);(root/'aggregate').mkdir();ptr=root/'aggregate/current.json';ptr.write_bytes(b'{"generationId":"last-good"}');clock=[NOW];calls=[]
   def run(args,**kw):
    if args[-1]=='--assemble-dates':return types.SimpleNamespace(returncode=0)
    lid=args[args.index('--line')+1];date=dt.date.fromisoformat(args[-1]);calls.append((lid,date))
    if lid==DEAD and clock[0]<NOW+86400:return types.SimpleNamespace(returncode=81)
    save(root,lid,date,at=clock[0],anchor=cp.day_key(clock[0]),days=9);return types.SimpleNamespace(returncode=0)
   def pass_(open=True):return co.run_pass(root,LINES,NS,{},9,'local',clock=lambda:clock[0],read_budget=lambda _:budget(open),execute=run)
   self.assertFalse(pass_(False));self.assertEqual(calls,[]);self.assertFalse(pass_());self.assertEqual(sum(l==DEAD for l,d in calls),9);self.assertEqual(len(calls),17*9);self.assertEqual(len(set(calls)),17*9)
   p=json.loads((root/'.static-edf-status.json').read_text());self.assertEqual(p['semanticTimingDeferred'],9);self.assertEqual(p['verifiedLines'],16);self.assertEqual(p['pendingDates'],9);self.assertEqual(p['readyDates'],144);self.assertIsNotNone(p['semanticTimingRetryAt']);self.assertEqual(ptr.read_bytes(),b'{"generationId":"last-good"}')
   n=len(calls);clock[0]+=1801;self.assertFalse(pass_());self.assertEqual(len(calls),n)
   # midnight resets schedule telemetry, not receipt proof; next valid window permits work again.
   clock[0]=NOW+86400;self.assertFalse(pass_(False));self.assertEqual(len(calls),n)
   with patch.dict(os.environ,{'LINE_AGGREGATE_ENABLED':'false'}):self.assertTrue(pass_())
   self.assertEqual(sum(l==DEAD for l,d in calls),18);self.assertEqual(ptr.read_bytes(),b'{"generationId":"last-good"}')
 def test_real_date_work_strict_timing_and_precedence(self):
  with tempfile.TemporaryDirectory() as t:
   root=Path(t)/DEAD;c,d=material(DEAD,DAY);e=d['snapshot']['trips'][0];e['arrivals'][0]['dtHora']=str(DAY)+'T10:01:00Z'
   with self.assertRaises(cp.ArrivalTimingMismatch) as err:work.save_date(root,c,d,DAY,3,NOW)
   self.assertEqual(err.exception.exit_code,81);self.assertFalse((work.work_root(root)/(str(DAY)+'.json')).exists());self.assertNotIn('trip"',str(err.exception))
   d['arrivalReceivedAt']['trip']=None
   with self.assertRaises(ValueError) as err:work.save_date(root,c,d,DAY,3,NOW)
   self.assertNotIsInstance(err.exception,cp.ArrivalTimingMismatch)
   d['arrivalReceivedAt']['trip']=NOW;e['arrivals'][0]['iIdParada']='unknown'
   with self.assertRaises(ValueError) as err:work.save_date(root,c,d,DAY,3,NOW)
   self.assertNotIsInstance(err.exception,cp.ArrivalTimingMismatch)
 def test_diagnostic_all_masks_and_dst_midnight(self):
  from template_patterns import instant
  date=str(DAY);trip={'iIdExpedicion':'private-id','iIdLineaTrayecto':'private-route','dtHora':date+'T10:00:00Z','dtHoraLlegada':date+'T10:30:00Z'};stops={x:{'iIdParada':x} for x in 'abcd'}
  for mask,times in [(0,['10:00','10:10','10:20','10:30']),(1,['10:01','10:10','10:20','10:30']),(2,['10:00','10:10','10:20','10:31']),(4,['10:00','10:20','10:10','10:30']),(7,['10:01','10:20','10:10','10:31'])]:
   rows=[dict(iIdParada=k,iOrden=i,dtHora=date+'T'+t+':00Z') for i,(k,t) in enumerate(zip(stops,times))]
   if not mask:self.assertTrue(cp.validate_arrivals(date,trip,rows,stops,instant));continue
   with self.assertRaises(cp.ArrivalTimingMismatch) as err:cp.validate_arrivals(date,trip,rows,stops,instant)
   self.assertEqual(err.exception.exit_code,80+mask);self.assertNotIn('private-',str(err.exception))
  for d,h in [(dt.date(2027,3,28),23),(dt.date(2027,10,31),25)]:self.assertEqual(edf.midnight(d+dt.timedelta(days=1))-edf.midnight(d),h*3600)
 def test_checksum_valid_malformed_timing_record_fails_closed(self):
  with tempfile.TemporaryDirectory() as t:
   p=Path(t)/'.static-edf-state.json';record={'signature':'sig','serial':1,'attempts':{'key':{'status':'semantic_timing','serial':1,'notBefore':NOW+1,'timingMask':True}}};work._atomic(p,record)
   with self.assertRaises(ValueError):
    with edf.Journal(t,'sig'):pass
   record['attempts']['key']['timingMask']=1;record['attempts']['key']['notBefore']=1e31;work._atomic(p,record)
   with self.assertRaises(ValueError):
    with edf.Journal(t,'sig'):pass
 def test_generic_and_authority_codes_unchanged(self):
  for code,expected in [(1,'failed'),(80,'failed'),(88,'failed'),(75,'provider_cooldown'),(76,'blocked'),(78,'blocked'),(79,'local_wait')]:
   with tempfile.TemporaryDirectory() as t,patch.dict(os.environ,{'LINE_AGGREGATE_ENABLED':'false'}):
    root=Path(t);self.assertFalse(co.run_pass(root,LINES[:1],NS,{},1,'local',clock=lambda:NOW,read_budget=lambda _:budget(),execute=lambda *a,**kw:types.SimpleNamespace(returncode=code)));st=work.read_envelope(root/'.static-edf-state.json');self.assertEqual(next(iter(st['attempts'].values()))['status'],expected)
if __name__=='__main__':unittest.main()
