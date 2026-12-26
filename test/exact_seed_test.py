import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
FEEDS=Path(__file__).resolve().parents[1]/'feeds'
sys.path.insert(0,str(FEEDS))
spec=importlib.util.spec_from_file_location('seed_generator',FEEDS/'generate-line.py');generator=importlib.util.module_from_spec(spec);spec.loader.exec_module(generator)

class ExactSeedTest(unittest.TestCase):
    def test_geometry_change_only_discards_trips_of_that_route(self):
        date='2030-01-02';line={'iIdLinea':'line'};operator={'iIdOperator':'operator'};stop={'iIdParada':'a'}
        shapes={'route-1':[{'dLat':1}],'route-2':[{'dLat':2}]}
        trips=[{'trip':{'iIdExpedicion':'trip-'+route,'iIdLineaTrayecto':route},'shape':shape,
                'arrivals':[{'iIdParada':'a','iOrden':0,'dtHora':date+'T10:00:00Z'}]} for route,shape in shapes.items()]
        manifest={'lineId':'line','operatorId':'operator','routeIds':list(shapes),'arrivalFetchedAt':{date:{'trip-route-1':90,'trip-route-2':90}}}
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory)/(date+'.json')).write_text(json.dumps({'date':date,'line':line,'operator':operator,'stops':[stop],'trips':trips}))
            def reusable(geometry):
                return set(generator.exact_seed(Path(directory),manifest,date,line,operator,'operator',list(shapes),geometry,{'a':stop},100,60))
            self.assertEqual(reusable(shapes),{'trip-route-1','trip-route-2'})
            self.assertEqual(reusable({**shapes,'route-1':[{'dLat':9}]}),{'trip-route-2'})
            self.assertEqual(reusable({**shapes,'route-2':[{'dLat':9}]}),{'trip-route-1'})

if __name__=='__main__':unittest.main()
