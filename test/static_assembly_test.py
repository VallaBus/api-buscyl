import csv
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'feeds'))
spec=importlib.util.spec_from_file_location('generator',Path(__file__).resolve().parents[1]/'feeds/generate-line.py');generator=importlib.util.module_from_spec(spec);spec.loader.exec_module(generator)

class StaticAssemblyTest(unittest.TestCase):
    def test_exact_local_date_assembly_no_transport_and_over_midnight(self):
        with tempfile.TemporaryDirectory() as t:
            root=Path(t);dates=['2030-01-01','2030-01-02'];route='route';line=dict(iIdLinea='line',sCodigoPublico='T1',sDenominacion='Synthetic line',iColor=0x224466);operator=dict(iIdOperator='operator',sName='Synthetic operator',sUrl='https://example.org');stops=[dict(iIdParada='a',sDenominacion='A',dLat=40,dLong=-3,sIdParada='1'),dict(iIdParada='b',sDenominacion='B',dLat=40.01,dLong=-3,sIdParada='2')];shape=[dict(dLat=s['dLat'],dLong=s['dLong']) for s in stops]
            # Same source trip UUID on different dates, exact service-date suffix.
            for date in dates:
                snapshot=dict(date=date,line=line,operator=operator,stops=stops,trips=[dict(trip=dict(iIdExpedicion='trip',iIdLineaTrayecto=route),arrivals=[dict(iIdParada='a',iOrden=0,dtHora=date+'T22:55:00Z'),dict(iIdParada='b',iOrden=1,dtHora=date+'T23:10:00Z')])]);(root/(date+'.json')).write_text(json.dumps(snapshot))
            with patch.object(generator,'get',side_effect=AssertionError('origin')),patch.object(generator,'topology',side_effect=AssertionError('origin')):
                generator.assemble_static(root,dates,{route:shape},{s['iIdParada']:s for s in stops},{route:{'sTextoPI':'Destination'}})
            with zipfile.ZipFile(root/'gtfs-static.zip') as archive:
                read=lambda name:list(csv.DictReader(io.StringIO(archive.read(name).decode())))
                trips=read('trips.txt');times=read('stop_times.txt');calendar=read('calendar_dates.txt')
                self.assertEqual({x['trip_id'] for x in trips},{'trip@20300101','trip@20300102'});self.assertEqual({x['service_id'] for x in calendar},{'20300101','20300102'});self.assertEqual({x['arrival_time'] for x in times},{'23:55:00','24:10:00'});self.assertEqual({x['trip_headsign'] for x in trips},{'Destination'})
            # A missing requested date cannot quietly build a truncated feed.
            (root/'2030-01-02.json').unlink()
            with self.assertRaises(FileNotFoundError):generator.assemble_static(root,dates,{route:shape},{s['iIdParada']:s for s in stops},{route:{'sTextoPI':'Destination'}})

if __name__=='__main__':unittest.main()
