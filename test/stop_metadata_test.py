import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'feeds'))
spec=importlib.util.spec_from_file_location('metadata',ROOT/'feeds/stop-metadata.py')
metadata=importlib.util.module_from_spec(spec);spec.loader.exec_module(metadata)

def fixture(directory):
    root=Path(directory)/'aggregate';gid='1'*20;gen=root/'generations'/gid;gen.mkdir(parents=True)
    file=gen/'gtfs-static.zip'
    with zipfile.ZipFile(file,'w') as archive:
        archive.writestr('stops.txt','stop_id,stop_name\na,Plaza\nb,Plaza\n')
    digest=hashlib.sha256(file.read_bytes()).hexdigest()
    (gen/'manifest.json').write_text(json.dumps({'generationId':gid,'sha256':digest,'bytes':file.stat().st_size,'complete':True,'tables':{'stops.txt':2}}))
    (root/'current.json').write_text(json.dumps({'generationId':gid}))
    return root,digest,file

STOPS=[{'iIdParada':'a','iIdProvince':'P1','iIdMunicipality':'same'},{'iIdParada':'b','iIdProvince':'P2','iIdMunicipality':'same'}]
TOWNS=[{'iIdProvince':'P1','iIdMunicipality':'same','sName':'Town A'},{'iIdProvince':'P2','iIdMunicipality':'same','sName':'Town B'}]
class MunicipalityTest(unittest.TestCase):
    def test_exact_composite_join_and_stable_atomic_seed(self):
        with tempfile.TemporaryDirectory() as d:
            root,digest,file=fixture(d);original=file.read_bytes()
            result=metadata.build(d,STOPS,TOWNS);target=root/'metadata'/(digest+'.json')
            previous=target.read_bytes();doc=json.loads(previous)['document']
            self.assertEqual(doc['stops'],[{'stopId':'a','municipality':'Town A'},{'stopId':'b','municipality':'Town B'}])
            self.assertEqual(doc['feedSha256'],digest);self.assertEqual(result['stopCount'],2)
            self.assertEqual(file.read_bytes(),original)
            metadata.build(d,STOPS,TOWNS);self.assertEqual(target.read_bytes(),previous)
            with self.assertRaisesRegex(ValueError,'Incomplete'):metadata.build(d,STOPS,TOWNS[:1])
            with self.assertRaisesRegex(ValueError,'Incomplete'):metadata.build(d,STOPS,TOWNS+[dict(TOWNS[0],sName='Conflict')])
            self.assertEqual(target.read_bytes(),previous)
            with self.assertRaisesRegex(ValueError,'Incomplete'):metadata.build(d,STOPS+[dict(STOPS[0],iIdProvince='P2')],TOWNS)
            self.assertEqual(target.read_bytes(),previous)
    def test_optional_metadata_hook_does_not_change_static_result(self):
        aggregate_spec=importlib.util.spec_from_file_location('aggregate_metadata_hook',ROOT/'feeds/aggregate-static.py')
        aggregate=importlib.util.module_from_spec(aggregate_spec);aggregate_spec.loader.exec_module(aggregate)
        for enabled,static_result,expected_calls in [('true',0,1),('false',0,0),('true',1,0)]:
            with patch.dict('os.environ',{'LINE_STOP_METADATA_ENABLED':enabled},clear=True), \
                    patch('sys.argv',['aggregate-static.py','--date','2026-01-01','--days','1']), \
                    patch.object(aggregate.scheduler,'load_lines',return_value=[]), \
                    patch.object(aggregate,'rebuild',return_value=static_result), \
                    patch.object(aggregate.subprocess,'run',return_value=type('Result',(),{'returncode':1})()) as run:
                self.assertEqual(aggregate.main(),static_result)
                self.assertEqual(run.call_count,expected_calls)
                if expected_calls:self.assertIn('--scheduled',run.call_args.args[0])

    def test_corrupt_zip_rejected_before_metadata_write(self):
        with tempfile.TemporaryDirectory() as d:
            root,digest,file=fixture(d);file.write_bytes(file.read_bytes()+b'x')
            with self.assertRaisesRegex(ValueError,'size'):metadata.build(d,STOPS,TOWNS)
            self.assertFalse((root/'metadata'/(digest+'.json')).exists())
if __name__=='__main__':unittest.main()
