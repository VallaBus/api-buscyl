import datetime as dt
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'feeds'))
spec=importlib.util.spec_from_file_location('aggregate_cli', ROOT/'feeds/aggregate-static.py')
cli=importlib.util.module_from_spec(spec); spec.loader.exec_module(cli)

DAY='2026-12-24'
A='00000000-0000-4000-8000-000000000001'; B='00000000-0000-4000-8000-000000000002'
def fixture(directory, line, generation, stop_name='Same stop'):
    dest=Path(directory)/line/'generations'/generation; dest.mkdir(parents=True)
    tables={
      'agency.txt':'agency_id,agency_name\na,Agency\n',
      'routes.txt':f'route_id,agency_id\n{line},a\n',
      'stops.txt':f'stop_id,stop_name\ns,{stop_name}\n',
      'trips.txt':f'route_id,service_id,trip_id\n{line},svc,{line}\n',
      'stop_times.txt':f'trip_id,stop_id,stop_sequence\n{line},s,1\n',
      'calendar_dates.txt':'service_id,date,exception_type\nsvc,20261224,1\n'
    }
    with zipfile.ZipFile(dest/'gtfs-static.zip','w') as archive:
        for name,rows in tables.items(): archive.writestr(name,rows)
    (dest/'manifest.json').write_text(json.dumps({'lineId':line,'generationId':generation,'dateFrom':DAY,'dateTo':DAY,'counts':[{'date':DAY,'trips':1}]}))
    p=Path(directory)/line/'current'; p.unlink(missing_ok=True); p.symlink_to(dest)

class AggregateTests(unittest.TestCase):
    def test_prepublication_metadata_failure_preserves_previous_pointer(self):
        from gtfs_static import build_generation
        with tempfile.TemporaryDirectory() as d:
            fixture(d,A,'g1');root=Path(d)/'aggregate';zip1=Path(d)/A/'current/gtfs-static.zip'
            first=build_generation({A:str(zip1)},[A],str(root),inputs={'dateFrom':DAY,'dateTo':DAY});prior=(root/'current.json').read_bytes()
            def fail(gid,target):
                self.assertTrue((target/'gtfs-static.zip').is_file());self.assertNotEqual(gid,first['generationId']);raise ValueError('metadata unavailable')
            with self.assertRaisesRegex(ValueError,'metadata unavailable'):build_generation({A:str(zip1)},[A],str(root),inputs={'dateFrom':DAY,'dateTo':DAY,'new':True},before_publish=fail)
            self.assertEqual((root/'current.json').read_bytes(),prior)
    def test_seed_dedup_generation_cache_and_preserve_pointer_on_failure(self):
        with tempfile.TemporaryDirectory() as d:
            fixture(d,A,'g1'); fixture(d,B,'g2')
            lines=[{'lineId':A},{'lineId':B}]; root=Path(d)/'aggregate'; start=dt.date.fromisoformat(DAY)
            self.assertEqual(cli.rebuild(d,lines,start,1),0)
            pointer=(root/'current.json').read_bytes(); gen=json.loads(pointer)['generationId']
            m=json.loads((root/'generations'/gen/'manifest.json').read_text())
            self.assertEqual(m['tables']['stops.txt'],1)
            self.assertEqual(m['tables']['routes.txt'],2)
            self.assertEqual(cli.rebuild(d,lines,start,1),0)
            self.assertEqual(json.loads((root/'status.json').read_text())['status'],'unchanged')
            fixture(d,B,'g3','Different stop')
            self.assertEqual(cli.rebuild(d,lines,start,1),1)
            self.assertEqual((root/'current.json').read_bytes(),pointer)
            self.assertEqual(json.loads((root/'status.json').read_text())['status'],'failed')
            (Path(d)/B/'current').unlink()
            self.assertEqual(cli.rebuild(d,lines,start,1),1)
            self.assertEqual((root/'current.json').read_bytes(),pointer)
            self.assertEqual(cli.rebuild(d,[{'lineId':A}],start,2),1)
            self.assertEqual((root/'current.json').read_bytes(),pointer)

if __name__=='__main__': unittest.main()
