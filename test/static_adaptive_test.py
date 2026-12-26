import datetime as dt
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import os
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'feeds'))
import static_adaptive as adapt
import static_edf as edf
import static_checkpoint as cp
from aggregate_test import fixture,A
from gtfs_static import build_generation

DAY=dt.date(2026,12,26);ROWS=[{'lineId':A}];NS='source-proof';POLICY={'list_all':False};IDENTITY=adapt.identity(ROWS,NS,31,POLICY,False)

def at(hour,day=DAY,minute=0):return dt.datetime.combine(day,dt.time(hour,minute),cp.ZONE).timestamp()

def witness(directory,identity=IDENTITY,days=31):
    generation='g1-'+identity[:6]+'-'+str(days);fixture(directory,A,generation);line=Path(directory)/A/'generations'/generation;archive=line/'gtfs-static.zip';sha=hashlib.sha256(archive.read_bytes()).hexdigest();df='a'*64
    end=str(DAY+dt.timedelta(days=days-1));m=json.loads((line/'manifest.json').read_text());m.update(dateFrom=str(DAY),dateTo=end,counts=[{'date':str(DAY+dt.timedelta(days=i)),'trips':1} for i in range(days)],dateWork={'sourceNamespace':NS,'digest':df,'zipSha256':sha});(line/'manifest.json').write_text(json.dumps(m))
    inputs={'adaptivePolicyIdentity':identity,'edfCohort':'b'*64,'dateFrom':str(DAY),'dateTo':end,'datedFingerprints':{A:df},'lineZipSha256':{A:sha},'lineGenerations':{A:generation}}
    return build_generation({A:str(archive)},[A],str(Path(directory)/'aggregate'),inputs=inputs)['generationId']

class AdaptiveTest(unittest.TestCase):
    def env(self,**extra):return patch.dict(os.environ,{'LINE_AGGREGATE_ENABLED':'true','LINE_STATIC_EDF_ADAPTIVE_POLICY_IDENTITY':IDENTITY,'LINE_STATIC_EDF_ADAPTIVE_NOT_BEFORE':'','LINE_STATIC_EDF_RECOVERY_DATE':'',**extra})
    def test_bootstrap_complete_restart_and_exact_window(self):
        with tempfile.TemporaryDirectory() as t,self.env():
            clock=[at(1)];p=adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:clock[0]);self.assertEqual(p.phase(at(9),True)[0],'bootstrap');self.assertIsNone(p.phase(at(10),True));self.assertIsNone(p.phase(at(1),False))
            with p.authorize(p.phase(clock[0],True)):
                permit=adapt.read(p.permit_path);self.assertEqual(permit['phase'],'bootstrap');self.assertEqual(permit['expiresAt']-permit['issuedAt'],90000)
            self.assertEqual(adapt.read(p.permit_path)['phase'],'closed')
            gid=witness(t);p.mark_complete(gid);self.assertTrue(p.state['completed']);self.assertEqual(p.phase(at(5),True)[0],'normal');self.assertEqual(p.phase(at(6),True)[0],'extension');self.assertIsNone(p.phase(at(8),True));self.assertIsNone(p.phase(at(7),False))
            clock[0]=at(1,DAY+dt.timedelta(days=1));q=adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:clock[0]);self.assertTrue(q.state['completed']);self.assertEqual(q.phase(clock[0],True)[0],'normal');self.assertIsNone(q.phase(at(8,DAY+dt.timedelta(days=1)),True))
    def test_crash_after_pointer_before_witness_adopts_only_verified_exact_current(self):
        with tempfile.TemporaryDirectory() as t,self.env():
            p=adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(1));gid=witness(t);self.assertFalse(p.state['completed']);q=adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(2));self.assertTrue(q.state['completed']);self.assertEqual(q.state['witness']['generationId'],gid)
        with tempfile.TemporaryDirectory() as t,self.env():
            witness(t,days=30)
            with self.assertRaisesRegex(ValueError,'witness failed|prior activation'):adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(1))
    def test_corrupt_line_zip_or_wrong_identity_cannot_adopt(self):
        with tempfile.TemporaryDirectory() as t,self.env():
            witness(t);(Path(t)/A/'current/gtfs-static.zip').write_bytes(b'bad')
            with self.assertRaisesRegex(ValueError,'witness failed|prior activation'):adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(1))
        with tempfile.TemporaryDirectory() as t,self.env(LINE_STATIC_EDF_ADAPTIVE_POLICY_IDENTITY='f'*64):
            with self.assertRaisesRegex(ValueError,'identity'):adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(1))
    def test_not_before_and_single_date_recovery(self):
        with tempfile.TemporaryDirectory() as t,self.env(LINE_STATIC_EDF_ADAPTIVE_NOT_BEFORE=str(DAY+dt.timedelta(days=1)),LINE_STATIC_EDF_RECOVERY_DATE=str(DAY+dt.timedelta(days=1))):
            p=adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(1));self.assertIsNone(p.phase(at(1),True));self.assertEqual(p.phase(at(1,DAY+dt.timedelta(days=1)),True)[0],'bootstrap');gid=witness(t);p.mark_complete(gid)
            self.assertEqual(p.phase(at(8,DAY+dt.timedelta(days=1)),True)[0],'recovery');self.assertIsNone(p.phase(at(10,DAY+dt.timedelta(days=1)),True));self.assertIsNone(p.phase(at(8,DAY+dt.timedelta(days=2)),True))
    def test_selection_change_and_missing_historical_witness_fail_closed(self):
        with tempfile.TemporaryDirectory() as t,self.env():
            p=adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(1));gid=witness(t);p.mark_complete(gid)
            with patch.dict(os.environ,{'LINE_STATIC_EDF_ADAPTIVE_POLICY_IDENTITY':adapt.identity(ROWS,'other',31,POLICY,False)}):
                with self.assertRaisesRegex(ValueError,'policy changed|identity changed'):adapt.Adaptive(t,ROWS,'other',31,POLICY,False,lambda:at(2))
            (Path(t)/'aggregate/generations'/gid/'gtfs-static.zip').unlink()
            with self.assertRaisesRegex(ValueError,'witness unavailable|current witness invalid'):adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(2))
    def test_missing_state_legacy_or_reverted_pointer_never_rebootstrap(self):
        with tempfile.TemporaryDirectory() as t,self.env():
            p=adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(1));gid=witness(t);p.mark_complete(gid)
            # Persisted sentinel survives phase-state deletion. A valid legacy
            # pointer after rollback cannot be mistaken for first activation.
            p._permit('bootstrap',at(10));(Path(t)/'.static-adaptive-state.json').unlink();archive=Path(t)/A/'current/gtfs-static.zip'
            build_generation({A:str(archive)},[A],str(Path(t)/'aggregate'),inputs={'dateFrom':str(DAY),'dateTo':str(DAY)})
            with self.assertRaisesRegex(ValueError,'prior activation'):adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(2))
            self.assertFalse((Path(t)/'.static-adaptive-state.json').exists());self.assertEqual(adapt.read(Path(t)/'.static-adaptive-permit.json')['phase'],'closed')
    def test_missing_state_can_adopt_exact_current_but_not_different_or_invalid(self):
        with tempfile.TemporaryDirectory() as t,self.env():
            p=adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(1));gid=witness(t);p.mark_complete(gid);(Path(t)/'.static-adaptive-state.json').unlink()
            q=adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(2));self.assertTrue(q.state['completed']);self.assertIsNone(q.phase(at(8),True))
            (Path(t)/'.static-adaptive-state.json').unlink();witness(t,identity='f'*64)
            with self.assertRaisesRegex(ValueError,'identity changed'):adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(2))
        with tempfile.TemporaryDirectory() as t,self.env():
            root=Path(t)/'aggregate';root.mkdir();(root/'current.json').write_text('{malformed')
            with self.assertRaises(ValueError):adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(1))
            self.assertFalse((Path(t)/'.static-adaptive-state.json').exists());self.assertFalse((Path(t)/'.static-adaptive-initialized.json').exists())
    def test_history_even_if_state_and_init_deleted_prevents_bootstrap(self):
        with tempfile.TemporaryDirectory() as t,self.env():
            p=adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(1));gid=witness(t);p.mark_complete(gid)
            for name in ('.static-adaptive-state.json','.static-adaptive-initialized.json','.static-adaptive-permit.json'):(Path(t)/name).unlink()
            (Path(t)/'aggregate/current.json').unlink()
            with self.assertRaisesRegex(ValueError,'prior activation'):adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(2))
    def test_existing_state_without_init_never_admits(self):
        with tempfile.TemporaryDirectory() as t,self.env():
            p=adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(1));(Path(t)/'.static-adaptive-initialized.json').unlink()
            with self.assertRaisesRegex(ValueError,'initialization witness missing'):adapt.Adaptive(t,ROWS,NS,31,POLICY,False,lambda:at(2))
if __name__=='__main__':unittest.main()
