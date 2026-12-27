import datetime as dt
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'feeds'))
import static_checkpoint as c
from template_patterns import instant

class StaticCheckpointTests(unittest.TestCase):
    def test_partial_exact_receipt_survives_restart_and_not_renewed(self):
        with tempfile.TemporaryDirectory() as t:
            day=dt.date(2026,12,25); now=dt.datetime(2026,12,25,11,tzinfo=dt.timezone.utc).timestamp()
            clock=[now];mk=lambda fp='f':c.StaticCheckpoint(Path(t)/'line','source',fp,day,31,now=lambda:clock[0])
            v=lambda x:c.digest(x)
            a=mk();a.save(day.isoformat(),'list','variant',[1],now,'refreshed',v);a.close()
            b=mk(); self.assertEqual(b.load(day.isoformat(),'list','variant',v,7*86400,True),([1],now,'checkpoint'))
            self.assertIsNone(b.load(day.isoformat(),'arrival','trip',v,7*86400));b.close()
            clock[0]+=86400
            b=mk();self.assertIsNone(b.load(day.isoformat(),'list','variant',v,7*86400,True))
            self.assertEqual(b.load(day.isoformat(),'list','variant',v,7*86400),([1],now,'checkpoint'));b.close()
            clock[0]+=6*86400;b=mk();self.assertIsNone(b.load(day.isoformat(),'list','variant',v,7*86400));b.close()
    def test_corruption_and_receipt_status_fail_closed_to_miss(self):
        with tempfile.TemporaryDirectory() as t:
            day=dt.date(2026,12,25); now=dt.datetime(2026,12,25,11,tzinfo=dt.timezone.utc).timestamp()
            a=c.StaticCheckpoint(Path(t)/'line','source','f',day,31,now=lambda:now);v=lambda x:'valid'
            for k,at,status in [('stale',now,'stale'),('unknown',None,'fresh'),('future',now+1,'fresh')]:
                a.save(day.isoformat(),'list',k,[1],at,status,v)
                self.assertIsNone(a.load(day.isoformat(),'list',k,v,7*86400))
            a.save(day.isoformat(),'list','good',[1],now,'refreshed',v)
            f=next(a.root.glob('*/*.json'));raw=json.loads(f.read_text());raw['payload']['data']=[2];f.write_text(json.dumps(raw));self.assertIsNone(a.load(day.isoformat(),'list','good',v,7*86400))
            a.save(day.isoformat(),'list','good',[1],now,'fresh',v)
            self.assertIsNone(a.load(day.isoformat(),'list','good',lambda x:'changed metadata',7*86400))
            a.close();b=c.StaticCheckpoint(Path(t)/'line','source','f',day+dt.timedelta(days=3),31,now=lambda:now);b.close();self.assertEqual(list(a.root.glob('*/*.json')),[])
    def test_bounded_global_spool_optional_and_context_churn(self):
        with tempfile.TemporaryDirectory() as t,patch.object(c,'MAX_SPOOL_RECORDS',1):
            day=dt.date(2026,12,25);now=dt.datetime(2026,12,25,11,tzinfo=dt.timezone.utc).timestamp();v=lambda x:'proof'
            mk=lambda line,fp='f':c.StaticCheckpoint(Path(t)/line,'source',fp,day,31,now=lambda:now)
            a=mk('A');a.save(str(day),'list','x',[1],now,'fresh',v)
            competing=mk('B');self.assertFalse(competing.enabled);competing.close();a.close()
            b=mk('B');b.save(str(day),'list','x',[1],now,'fresh',v);self.assertEqual(b.metrics['skipped'],1);self.assertIsNone(b.load(str(day),'list','x',v,86400));b.close()
            a=mk('A','new-fingerprint');self.assertEqual(a.metrics['pruned'],1);a.save(str(day),'list','x',[2],now,'fresh',v);self.assertEqual(a.metrics['writes'],1);a.invalidate_touched();self.assertIsNone(a.load(str(day),'list','x',v,86400));a.close()
            b=mk('B');b.save(str(day),'list','x',[3],now,'fresh',v);self.assertEqual(b.metrics['writes'],1);b.close()
    def test_exact_semantics_and_overnight(self):
        day='2026-12-25';trip={'iIdExpedicion':'trip','iIdLineaTrayecto':'route','dtHora':'2026-12-25T22:55:00Z','dtHoraLlegada':'2026-12-26T00:10:00Z'}
        rows=[{'iIdParada':'a','iOrden':0,'dtHora':trip['dtHora']},{'iIdParada':'b','iOrden':1,'dtHora':trip['dtHoraLlegada']}];stops={'a':{'iIdParada':'a'},'b':{'iIdParada':'b'}};official=[{'iOrdenEnTrayecto':0,'iIdParada':'a'},{'iOrdenEnTrayecto':1,'iIdParada':'b'}]
        self.assertTrue(c.validate_list(day,'route',[trip],instant));self.assertTrue(c.validate_arrivals(day,trip,rows,stops,instant,official))
        for malformed in ([dict(rows[0],dtHora='2026-12-25T22:56:00Z'),rows[1]], [rows[0],dict(rows[1],iIdParada='a')], [rows[0],dict(rows[1],iOrden=0)]):
            with self.assertRaises((ValueError,TypeError)):c.validate_arrivals(day,trip,malformed,stops,instant,official)
        with self.assertRaises(ValueError):c.validate_list(day,'other',[trip],instant)
        with self.assertRaises(ValueError):c.validate_list('2026-12-27','route',[trip],instant)
        # Valid trip starting after midnight belongs to preceding service day.
        t2=dict(trip,dtHora='2026-12-26T00:01:00Z');r2=[dict(rows[0],dtHora=t2['dtHora']),rows[1]];self.assertTrue(c.validate_arrivals(day,t2,r2,stops,instant))
        # Local clocks go back in October while the trip does not.
        td=dict(trip,dtHora='2026-10-25T00:50:00Z',dtHoraLlegada='2026-10-25T01:10:00Z');rd=[dict(rows[0],dtHora=td['dtHora']),dict(rows[1],dtHora=td['dtHoraLlegada'])]
        for service in ('2026-10-24','2026-10-25'):self.assertTrue(c.validate_arrivals(service,td,rd,stops,instant))
        back=dict(td,dtHora=td['dtHoraLlegada'],dtHoraLlegada=td['dtHora'])
        with self.assertRaises(ValueError):c.validate_arrivals('2026-10-25',back,[dict(rows[0],dtHora=back['dtHora']),dict(rows[1],dtHora=back['dtHoraLlegada'])],stops,instant)

if __name__=='__main__':unittest.main()
