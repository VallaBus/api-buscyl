import datetime as dt
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import sys
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'feeds'))
import line_selection as sel

A='00000000-0000-4000-8000-000000000001'
B='00000000-0000-4000-8000-000000000002'
NOW=dt.datetime(2030,1,1,tzinfo=dt.timezone.utc)
def rows(ids):
    return [{'iIdLinea':lid,'iIdFlota':'TEST','sCodigoPublico':str(i),'ltIdOperador':['TEST']} for i,lid in enumerate(ids)]
def mock(data=None, cache='refreshed'):
    calls=[]
    def f(base,name):
        calls.append(name)
        return {'data':(data if data is not None else rows([A,B])) if name=='lines' else [{'iIdOperator':'TEST'}],
          'meta':{'cache':cache,'receivedAt':NOW.isoformat()}}
    return calls,f
class SelectionTest(unittest.TestCase):
    def test_explicit_and_no_selection(self):
        self.assertIsNone(sel.selection({}));self.assertEqual(sel.selection({'LINE_SELECTION':'[]'}),[])
        self.assertEqual(sel.selection({'LINE_SELECTION':'all'}),'all')
        self.assertEqual(sel.selection({'LINE_SELECTION':json.dumps([B,A])}),[A,B])
        for raw in ('bad',json.dumps([A,A]),json.dumps(['not UUID'])):
            with self.assertRaises((ValueError,TypeError)):sel.selection({'LINE_SELECTION':raw})
        with self.assertRaises(ValueError):sel.selection({'LINE_SELECTION':'all','LINE_CATALOG_FILE':'file'})
    def test_all_persists_exact_second_response_no_shrink(self):
        with tempfile.TemporaryDirectory() as d:
            calls,f=mock(); doc=sel.resolve(d,'all','http://127.0.0.1',fetch=f,now=NOW)
            self.assertEqual(calls,['lines','operators']);self.assertEqual(len(doc['entries']),2)
            self.assertEqual(sel.read_catalog(d,'all'),doc)
            self.assertIsNone(sel.read_catalog(d,[A]))
            before=(Path(d)/sel.FILENAME).read_bytes()
            calls,f=mock(rows([A]))
            with self.assertRaisesRegex(ValueError,'shrank'):sel.resolve(d,'all','http://127.0.0.1',fetch=f,now=NOW)
            self.assertEqual((Path(d)/sel.FILENAME).read_bytes(),before)
    def test_no_partial_missing_or_ambiguous_or_stale(self):
        with tempfile.TemporaryDirectory() as d:
            cases=[(rows([A]),'refreshed'),(rows([A,A]),'refreshed'),([dict(rows([A])[0],iIdFlota='unknown')],'refreshed'),(rows([A,B]),'stale')]
            for data,cache in cases:
                _,f=mock(data,cache)
                with self.assertRaises(ValueError):sel.resolve(d,[A,B],'http://127.0.0.1',fetch=f,now=NOW)
                self.assertFalse((Path(d)/sel.FILENAME).exists())
    def test_no_retry_after_transport_failure(self):
        with tempfile.TemporaryDirectory() as d:
            calls=[]
            def fail(base,name):calls.append(name);raise OSError('blocked')
            with self.assertRaises(OSError):sel.resolve(d,'all','http://127.0.0.1',fetch=fail,now=NOW)
            self.assertEqual(calls,['lines'])

    def test_local_resolver_does_not_follow_redirect_or_proxy(self):
        import http.server, threading
        hits=[]
        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def do_GET(self):
                hits.append(self.path); self.send_response(302);self.send_header('Location','/target');self.end_headers()
        server=http.server.HTTPServer(('127.0.0.1',0),Handler)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        try:
            with patch.dict(os.environ,{'http_proxy':'http://127.0.0.1:1','no_proxy':''},clear=False):
                with self.assertRaises(OSError):sel.local_get(f'http://127.0.0.1:{server.server_port}','lines')
            self.assertEqual(hits,['/lines'])
        finally:server.shutdown();server.server_close();thread.join()
