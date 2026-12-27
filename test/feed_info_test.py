import csv
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile
FEEDS=Path(__file__).resolve().parents[1]/'feeds'
sys.path.insert(0,str(FEEDS))
from gtfs_static import AggregateError,build_generation
def load(name,file):
    spec=importlib.util.spec_from_file_location(name,FEEDS/file);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module
rebuild=load('feed_info_rebuild','rebuild-agency-names.py')

def info(path):
    with zipfile.ZipFile(path) as archive:
        return list(csv.DictReader(io.StringIO(archive.read('feed_info.txt').decode())))
def line_zip(directory,line,agency='Old name'):
    path=Path(directory)/(line+'.zip')
    tables={'agency.txt':f'agency_id,agency_name\na,{agency}\n','routes.txt':f'route_id,agency_id\n{line},a\n','stops.txt':'stop_id\ns\n',
            'trips.txt':f'route_id,service_id,trip_id\n{line},20300101,{line}\n','stop_times.txt':f'trip_id,stop_id,stop_sequence\n{line},s,1\n',
            'calendar_dates.txt':'service_id,date,exception_type\n20300101,20300101,1\n'}
    with zipfile.ZipFile(path,'w') as archive:
        for name,rows in tables.items():archive.writestr(name,rows)
    return str(path)

class FeedInfoTest(unittest.TestCase):
    def aggregate(self,directory,name,archives,first='2030-01-01',last='2030-01-05',**settings):
        with patch.dict(os.environ,settings):
            result=build_generation(archives,sorted(archives),str(Path(directory)/name),inputs={'dateFrom':first,'dateTo':last})
        rows=info(result['path']);self.assertEqual(len(rows),1);return rows[0],result
    def test_aggregate_declares_publisher_and_every_covered_date(self):
        with tempfile.TemporaryDirectory() as directory:
            row,result=self.aggregate(directory,'a',{'x':line_zip(directory,'x'),'y':line_zip(directory,'y')})
            self.assertEqual((row['feed_start_date'],row['feed_end_date'],row['feed_lang']),('20300101','20300105','es'))
            self.assertIn('no oficial',row['feed_publisher_name']);self.assertTrue(row['feed_publisher_url'].startswith('https://'))
            self.assertEqual((result['tables']['feed_info.txt'],result['tables']['routes.txt']),(1,2))
    def test_version_follows_data_dates_and_operator_names(self):
        with tempfile.TemporaryDirectory() as directory:
            x,y=line_zip(directory,'x'),line_zip(directory,'y')
            version=lambda name,archives,**options:self.aggregate(directory,name,archives,**options)[0]['feed_version']
            base=version('base',{'x':x});self.assertTrue(base)
            self.assertEqual(version('same',{'x':x}),base)
            others=[version('line',{'x':x,'y':y}),version('start',{'x':x},first='2029-12-31'),version('end',{'x':x},last='2030-01-06'),
                    version('name',{'x':line_zip(directory,'x',agency='New name')})]
            self.assertEqual(len({base,*others}),5)
    def test_independent_installations_set_their_publisher(self):
        with tempfile.TemporaryDirectory() as directory:
            archives={'x':line_zip(directory,'x')};default=self.aggregate(directory,'default',archives,GTFS_PUBLISHER_NAME='  ')[0]
            own=self.aggregate(directory,'own',archives,GTFS_PUBLISHER_NAME='Mi, "red"',GTFS_PUBLISHER_URL='https://red.example',GTFS_CONTACT_URL='https://red.example/c')[0]
            self.assertIn('no oficial',default['feed_publisher_name'])
            self.assertEqual((own['feed_publisher_name'],own['feed_publisher_url'],own['feed_contact_url']),('Mi, "red"','https://red.example','https://red.example/c'))
            self.assertEqual(own['feed_version'],default['feed_version'])
    def test_an_invalid_url_stops_the_aggregate_and_names_the_setting(self):
        with tempfile.TemporaryDirectory() as directory:
            archives={'x':line_zip(directory,'x')}
            for name in ('GTFS_PUBLISHER_URL','GTFS_CONTACT_URL'):
                for value in ('mi web','red.example','ftp://red.example','https://','https://red.example/a b','https://[x'):
                    with self.subTest(name=name,value=value),self.assertRaisesRegex(AggregateError,name):self.aggregate(directory,'bad',archives,**{name:value})
            self.assertFalse((Path(directory)/'bad'/'current.json').exists())
    def test_renaming_agencies_keeps_the_tables_of_the_original_feed(self):
        for has_info in (True,False):
            with self.subTest(has_info=has_info),tempfile.TemporaryDirectory() as directory:
                root=Path(directory);line='00000000-0000-4000-8000-000000000001';gid='colors-20300101';prior=root/'old'/line/'generations'/gid;prior.mkdir(parents=True)
                archive=line_zip(directory,line);Path(archive).rename(prior/'gtfs-static.zip')
                (prior/'2030-01-01.json').write_text(json.dumps({'operator':{'iIdOperator':'a'}}))
                (prior/'manifest.json').write_text(json.dumps({'lineId':line,'generationId':gid,'counts':[{'date':'2030-01-01','trips':1}]}))
                (root/'old'/line/'current').symlink_to(Path('generations')/gid)
                inputs={'dateFrom':'2030-01-01','dateTo':'2030-01-01','lineGenerations':{line:gid}}
                build_generation({line:str(prior/'gtfs-static.zip')},[line],str(root/'old'/'aggregate'),inputs=inputs,feed_info=has_info)
                report=rebuild.build(root/'old',root/'new',[{'iIdOperator':'a','sOperator':'New name'}],validate=False)
                self.assertEqual('feed_info.txt' in report['tables'],has_info)
                if has_info:
                    before,after=[info(next((root/seed/'aggregate'/'generations').glob('*/gtfs-static.zip')))[0] for seed in ('old','new')]
                    self.assertNotEqual(before.pop('feed_version'),after.pop('feed_version'));self.assertEqual(before,after)

if __name__=='__main__':unittest.main()
