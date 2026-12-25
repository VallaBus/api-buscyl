import csv,importlib.util,io,json,sys,tempfile,unittest,zipfile
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'feeds'))
from exportar import agency_name
spec=importlib.util.spec_from_file_location('agency_rebuild',ROOT/'feeds/rebuild-agency-names.py')
rebuild=importlib.util.module_from_spec(spec);spec.loader.exec_module(rebuild)
class AgencyNameTest(unittest.TestCase):
 def test_official_legal_name_and_fallbacks(self):
  self.assertEqual(agency_name({'iIdOperator':'a','sName':'CONCESSION-A','sOperator':'  Company   A  '}),'Company A')
  self.assertEqual(agency_name({'iIdOperator':'a','sName':'Concession','sOperator':'  '}),'Concession')
  self.assertEqual(agency_name({'iIdOperator':'a','sName':None,'sOperator':'bad\x00name'}),'a')
  self.assertEqual(rebuild.operator_names([{'iIdOperator':'a','sOperator':'Company'},{'iIdOperator':'b','sOperator':'Company'}]),{'a':'Company','b':'Company'})
  with self.assertRaisesRegex(ValueError,'Conflicting'):rebuild.operator_names([{'iIdOperator':'a','sOperator':'A'},{'iIdOperator':'a','sOperator':'B'}])
 def test_zip_rewrite_preserves_all_other_tables_and_fallback(self):
  with tempfile.TemporaryDirectory() as d:
   a,b=Path(d)/'before.zip',Path(d)/'after.zip'
   agency='agency_id,agency_name,agency_url,agency_timezone\na,Code A,https://example.test,Europe/Madrid\nb,Code B,https://example.test,Europe/Madrid\n'
   with zipfile.ZipFile(a,'w') as archive:
    archive.writestr('agency.txt',agency);archive.writestr('routes.txt','route_id,agency_id\nr1,a\nr2,b\n');archive.writestr('trips.txt','trip_id,route_id\nt1,r1\n')
   rebuild.rewrite_zip(a,b,{'a':'Company A'});rebuild.prove(a,b,{'a':'Company A'})
   with zipfile.ZipFile(b) as result:
    rows=list(csv.DictReader(io.StringIO(result.read('agency.txt').decode())));self.assertEqual([(r['agency_id'],r['agency_name']) for r in rows],[('a','Company A'),('b','Code B')]);self.assertEqual(result.read('routes.txt'),b'route_id,agency_id\nr1,a\nr2,b\n')
   with self.assertRaisesRegex(ValueError,'Unexpected agency ID'):rebuild.rewrite_zip(a,b,{},'x')
 def test_offline_seed_does_not_write_input_or_output_alias(self):
  with tempfile.TemporaryDirectory() as d:
   with self.assertRaisesRegex(ValueError,'separate new seed'):rebuild.build(d,d,[])
if __name__=='__main__':unittest.main()
