import datetime as dt
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'feeds'))
import static_date_work as work

LINE='line';ROUTE='route';NS='hashed-source';DAY=dt.date(2026,12,26);NOW=dt.datetime(2026,12,26,12,tzinfo=dt.timezone.utc).timestamp()
STOP=[{'iIdParada':'a','sDenominacion':'A','dLat':40,'dLong':-3},{'iIdParada':'b','sDenominacion':'B','dLat':40.01,'dLong':-3}];SHAPE=[{'dLat':x['dLat'],'dLong':x['dLong']} for x in STOP]
CONTEXT={'sourceNamespace':NS,'line':{'iIdLinea':LINE,'sCodigoPublico':'T','sDenominacion':'Synthetic'},'operator':{'iIdOperator':'OP','sName':'Synthetic operator'},'routes':[{'iIdLinea':LINE,'iIdLineaTrayecto':ROUTE}],'geometry':{ROUTE:SHAPE}}
CONTEXT['fingerprint']=work.topology_fingerprint(CONTEXT['line'],CONTEXT['operator'],CONTEXT['routes'],CONTEXT['geometry'])
def doc(day,at=NOW,overnight=False,empty=False):
    date=str(day);a=date+('T22:55:00Z' if overnight else 'T10:00:00Z');b=date+('T23:10:00Z' if overnight else 'T10:10:00Z');trip={'iIdExpedicion':'trip','iIdLineaTrayecto':ROUTE,'dtHora':a,'dtHoraLlegada':b};arr=[{'iIdParada':'a','iOrden':0,'dtHora':a},{'iIdParada':'b','iOrden':1,'dtHora':b}]
    return {'sourceNamespace':NS,'fingerprint':CONTEXT['fingerprint'],'date':date,'snapshot':{'date':date,'line':CONTEXT['line'],'operator':CONTEXT['operator'],'stops':[] if empty else STOP,'trips':[] if empty else [{'trip':trip,'arrivals':arr,'shape':SHAPE}]},'listReceivedAt':{ROUTE:at},'arrivalReceivedAt':{} if empty else {'trip':at}}

class DateWorkTest(unittest.TestCase):
    def test_exact_empty_and_receipt_freshness(self):
        d=doc(DAY,empty=True);self.assertEqual(work.check_date(d,CONTEXT,LINE,NS,str(DAY),DAY,2,NOW)['trips'],[])
        for at in (None,NOW+1,NOW-86400):
            with self.assertRaises((ValueError,TypeError)):work.check_date(doc(DAY,at=at),CONTEXT,LINE,NS,str(DAY),DAY,2,NOW)
        # A true distant date receipt can be reused within seven days only.
        distant=DAY+dt.timedelta(days=3);self.assertTrue(work.check_date(doc(distant,NOW-86400),CONTEXT,LINE,NS,str(distant),DAY,7,NOW))
        with self.assertRaises(ValueError):work.check_date(doc(distant,NOW-7*86400),CONTEXT,LINE,NS,str(distant),DAY,7,NOW)
    def test_previous_overnight_and_context_guard(self):
        with tempfile.TemporaryDirectory() as t:
            directory=Path(t)/LINE;previous=DAY-dt.timedelta(days=1)
            work.save_date(directory,CONTEXT,doc(previous,NOW-86400,overnight=True),previous,3,NOW-86400)
            for d in (DAY,DAY+dt.timedelta(days=1)):work.save_date(directory,CONTEXT,doc(d),DAY,2,NOW)
            _,docs,_=work.load_window(directory,LINE,NS,DAY,2,NOW,retain_prior=True);self.assertEqual([x['date'] for x in docs],[str(previous),str(DAY),str(DAY+dt.timedelta(days=1))]);self.assertEqual(docs[0]['arrivalReceivedAt']['trip'],NOW-86400)
            with self.assertRaises(ValueError):work.load_window(directory,LINE,'different-source',DAY,2,NOW)
            (work.work_root(directory)/(str(previous)+'.json')).unlink()
            with self.assertRaises(FileNotFoundError):work.load_window(directory,LINE,NS,DAY,2,NOW,retain_prior=True)
    def test_checksum_missing_date_and_spool_cap(self):
        with tempfile.TemporaryDirectory() as t:
            directory=Path(t)/LINE;work.save_date(directory,CONTEXT,doc(DAY),DAY,2,NOW)
            with self.assertRaises(FileNotFoundError):work.load_window(directory,LINE,NS,DAY,2,NOW)
            with patch.object(work,'MAX_FILES',2):
                with self.assertRaisesRegex(ValueError,'spool full'):work.save_date(directory,CONTEXT,doc(DAY+dt.timedelta(days=1)),DAY,2,NOW)
            work.save_date(directory,CONTEXT,doc(DAY+dt.timedelta(days=1)),DAY,2,NOW);p=work.work_root(directory)/(str(DAY)+'.json');raw=json.loads(p.read_bytes());raw['payload']['arrivalReceivedAt']['trip']=NOW+1;p.write_text(json.dumps(raw))
            with self.assertRaisesRegex(ValueError,'checksum'):work.load_window(directory,LINE,NS,DAY,2,NOW)

if __name__=='__main__':unittest.main()
