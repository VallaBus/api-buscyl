import csv
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile
FEEDS=Path(__file__).resolve().parents[1]/'feeds'
sys.path.insert(0,str(FEEDS))
from gtfs_static import build_generation
def load(name,file):
    spec=importlib.util.spec_from_file_location(name,FEEDS/file);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module
generator=load('feed_info_generator','generate-line.py');rebuild=load('feed_info_rebuild','rebuild-agency-names.py')

def info(path):
    with zipfile.ZipFile(path) as archive:
        return list(csv.DictReader(io.StringIO(archive.read('feed_info.txt').decode())))
def line_zip(directory,line,feed_dates=None):
    path=Path(directory)/(line+'.zip')
    tables={'agency.txt':'agency_id,agency_name\na,Old name\n','routes.txt':f'route_id,agency_id\n{line},a\n','stops.txt':'stop_id\ns\n',
            'trips.txt':f'route_id,service_id,trip_id\n{line},20300101,{line}\n','stop_times.txt':f'trip_id,stop_id,stop_sequence\n{line},s,1\n',
            'calendar_dates.txt':'service_id,date,exception_type\n20300101,20300101,1\n'}
    if feed_dates:tables['feed_info.txt']='feed_publisher_name,feed_start_date,feed_end_date\nline,'+','.join(feed_dates)+'\n'
    with zipfile.ZipFile(path,'w') as archive:
        for name,rows in tables.items():archive.writestr(name,rows)
    return str(path)

class FeedInfoTest(unittest.TestCase):
    def test_line_feed_declares_every_requested_date_even_without_service(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);dates=['2030-01-01','2030-01-02','2030-01-03'];shape=[{'dLat':40,'dLong':-3},{'dLat':40.01,'dLong':-3}]
            line={'iIdLinea':'line','sCodigoPublico':'T1','sDenominacion':'Line','iColor':1};operator={'iIdOperator':'a','sName':'Operator','sUrl':'https://example.org'}
            stop={'iIdParada':'s','sDenominacion':'S','dLat':40,'dLong':-3}
            for date in dates:
                trips=[{'trip':{'iIdExpedicion':'t','iIdLineaTrayecto':'r'},'arrivals':[{'iIdParada':'s','iOrden':0,'dtHora':date+'T10:00:00Z'}]}] if date==dates[1] else []
                (root/(date+'.json')).write_text(json.dumps({'date':date,'line':line,'operator':operator,'stops':[stop],'trips':trips}))
            # generate() passes the dates as a one-shot iterator.
            generator.assemble_static(root,iter(dates),{'r':shape},{'s':stop},{'r':{'sTextoPI':'End'}})
            rows=info(root/'gtfs-static.zip');self.assertEqual(len(rows),1)
            self.assertEqual((rows[0]['feed_start_date'],rows[0]['feed_end_date']),('20300101','20300103'))
            self.assertTrue(rows[0]['feed_version']);self.assertEqual(rows[0]['feed_lang'],'es');self.assertTrue(rows[0]['feed_publisher_name']);self.assertTrue(rows[0]['feed_publisher_url'].startswith('https://'))
    def test_aggregate_writes_its_own_and_accepts_lines_with_and_without_it(self):
        with tempfile.TemporaryDirectory() as directory:
            archives={'x':line_zip(directory,'x'),'y':line_zip(directory,'y',('20291231','20300109')),'z':line_zip(directory,'z',('20300101','20300102'))}
            result=build_generation(archives,sorted(archives),str(Path(directory)/'aggregate'),inputs={'dateFrom':'2030-01-01','dateTo':'2030-01-05'})
            rows=info(result['path']);self.assertEqual(len(rows),1)
            self.assertEqual((rows[0]['feed_start_date'],rows[0]['feed_end_date']),('20300101','20300105'))
            again=build_generation(archives,sorted(archives),str(Path(directory)/'again'),inputs={'dateFrom':'2030-01-01','dateTo':'2030-01-05','other':1})
            fewer=build_generation({'x':archives['x']},['x'],str(Path(directory)/'fewer'),inputs={'dateFrom':'2030-01-01','dateTo':'2030-01-05'})
            self.assertTrue(rows[0]['feed_version'])
            self.assertEqual(info(again['path']),rows);self.assertNotEqual(info(fewer['path'])[0]['feed_version'],rows[0]['feed_version'])
            self.assertEqual((result['tables']['feed_info.txt'],result['tables']['routes.txt']),(1,3))
    def test_renaming_agencies_keeps_the_tables_of_the_original_feed(self):
        for has_info in (True,False):
            with self.subTest(has_info=has_info),tempfile.TemporaryDirectory() as directory:
                root=Path(directory);line='00000000-0000-4000-8000-000000000001';gid='colors-20300101';prior=root/'old'/line/'generations'/gid;prior.mkdir(parents=True)
                archive=line_zip(directory,line,('20300101','20300101') if has_info else None);Path(archive).rename(prior/'gtfs-static.zip')
                (prior/'2030-01-01.json').write_text(json.dumps({'operator':{'iIdOperator':'a'}}))
                (prior/'manifest.json').write_text(json.dumps({'lineId':line,'generationId':gid,'counts':[{'date':'2030-01-01','trips':1}]}))
                (root/'old'/line/'current').symlink_to(Path('generations')/gid)
                inputs={'dateFrom':'2030-01-01','dateTo':'2030-01-01','lineGenerations':{line:gid}}
                build_generation({line:str(prior/'gtfs-static.zip')},[line],str(root/'old'/'aggregate'),inputs=inputs,feed_info=has_info)
                report=rebuild.build(root/'old',root/'new',[{'iIdOperator':'a','sOperator':'New name'}],validate=False)
                self.assertEqual('feed_info.txt' in report['tables'],has_info)

if __name__=='__main__':unittest.main()
