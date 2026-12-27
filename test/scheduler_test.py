import datetime as dt
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'feeds'))
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('scheduler', Path(__file__).resolve().parents[1] / 'feeds/line-scheduler.py')
scheduler = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scheduler)


class SchedulerTest(unittest.TestCase):
    def test_seventeen_lines_and_daily_deduplication(self):
        with tempfile.TemporaryDirectory() as directory:
            lines = [dict(lineId=f'00000000-0000-4000-8000-{n:012d}') for n in range(1, 18)]
            env = dict(LINE_DATA_DIR=directory, LINE_LIST_JSON=json.dumps(lines))
            calls = []
            def generate(cmd, **kwargs):
                calls.append(cmd)
                return type('Result', (), dict(returncode=0))()
            with patch.dict(os.environ, env, clear=True), patch.object(scheduler.subprocess, 'run', side_effect=generate), patch('sys.argv', ['scheduler', '--once']), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(scheduler.main(), 0)
                self.assertEqual(len(calls), 17)
                self.assertEqual(scheduler.main(), 0)
                self.assertEqual(len(calls), 17)
            status = json.loads((Path(directory) / '.scheduler-status.json').read_text())
            self.assertEqual(len(status), 17)

    def test_aggregate_runs_only_after_all_daily_line_jobs(self):
        with tempfile.TemporaryDirectory() as directory:
            lines = [dict(lineId=f'00000000-0000-4000-8000-{n:012d}') for n in (1, 2)]
            env = dict(LINE_DATA_DIR=directory, LINE_LIST_JSON=json.dumps(lines), LINE_AGGREGATE_ENABLED='true')
            calls = []
            def run(cmd, **kwargs):
                calls.append(cmd)
                if 'aggregate-static.py' in cmd[1]:
                    dest=Path(directory)/'aggregate'; dest.mkdir(exist_ok=True)
                    today=cmd[cmd.index('--date')+1]
                    (dest/'status.json').write_text(json.dumps({'dateFrom':today,'status':'published'}))
                return type('Result', (), dict(returncode=0))()
            with patch.dict(os.environ, env, clear=True), patch.object(scheduler.subprocess,'run',side_effect=run), patch('sys.argv',['scheduler','--once']), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(scheduler.main(),0)
                self.assertEqual(len(calls),3)
                self.assertTrue(calls[2][1].endswith('aggregate-static.py'))
                self.assertEqual(scheduler.main(),0)
                self.assertEqual(len(calls),3)

    def test_budget_exhaustion_stops_all_lines_even_with_force(self):
        with tempfile.TemporaryDirectory() as directory:
            lines = [dict(lineId=f'00000000-0000-4000-8000-{n:012d}') for n in (1, 2)]
            env = dict(LINE_DATA_DIR=directory, LINE_LIST_JSON=json.dumps(lines), LINE_AGGREGATE_ENABLED='true')
            def exhausted(cmd, **kwargs):
                reset = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=1)).isoformat()
                (Path(directory) / '.origin-budget-exhausted.json').write_text(json.dumps(dict(resetAt=reset)))
                return type('Result', (), dict(returncode=76))()
            with patch.dict(os.environ, env, clear=True), patch.object(scheduler.subprocess, 'run', side_effect=exhausted) as run, patch('sys.argv', ['scheduler', '--once', '--force']), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(scheduler.main(), 1)
                self.assertEqual(scheduler.main(), 1)
                self.assertEqual(run.call_count, 1)
            status = json.loads((Path(directory) / 'aggregate/status.json').read_text())
            self.assertEqual(status['status'], 'failed')
            self.assertFalse((Path(directory) / 'aggregate/current.json').exists())

    def test_example_catalog_contains_unique_synthetic_lines(self):
        catalog = Path(__file__).resolve().parents[1] / 'examples/catalog.synthetic.json'
        with patch.dict(os.environ, {'LINE_CATALOG_FILE': str(catalog)}, clear=True):
            lines = scheduler.load_lines()
        self.assertEqual(len(lines), 2)
        self.assertEqual(len({line['lineId'] for line in lines}), 2)

    def test_explicit_selection_rotates_after_budget_exhaustion_across_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            ids=[f'00000000-0000-4000-8000-{n:012d}' for n in (1,2,3)]
            lines=[dict(lineId=x,operatorId='TEST',shortName=x) for x in ids]
            stamp=dt.datetime.now(dt.timezone.utc).isoformat()
            today=dt.datetime.now(scheduler.ZONE).date().isoformat()
            root=Path(directory)
            (root/'.resolved-selection.json').write_text(json.dumps(dict(version=1,selection='all',selectionKey=scheduler.line_selection.selection_key('all'),entries=lines,receipts=dict(lines=stamp,operators=stamp))))
            (root/'.selection-status.json').write_text(json.dumps(dict(selection='all',date=today,status='resolved',count=3)))
            env=dict(LINE_DATA_DIR=directory, LINE_SELECTION='all', LINE_MAX_PER_PASS='1')
            calls=[]
            def run(cmd, **kwargs):
                calls.append(cmd[cmd.index('--line')+1])
                return type('Result', (), dict(returncode=76))()
            with patch.dict(os.environ,env,clear=True),patch.object(scheduler.subprocess,'run',side_effect=run),patch('sys.argv',['scheduler','--once']),contextlib.redirect_stderr(io.StringIO()):
                # Simulate the cap resetting at midnight by supplying a persisted
                # reset time in the past, not deleting or resetting origin counters.
                for _ in range(3):
                    self.assertEqual(scheduler.main(),1)
                    (root/'.origin-budget-exhausted.json').write_text(json.dumps(dict(resetAt='2000-01-01T00:00:00Z')))
            self.assertEqual(calls,ids)
            self.assertEqual(json.loads((root/'.selection-cursor.json').read_text())['next'],0)

    def test_failed_selection_is_retried_the_same_day_after_a_pause(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);lid='00000000-0000-4000-8000-000000000001'
            status_file=root/'.selection-status.json'
            def resolved(*args):
                stamp=dt.datetime.now(dt.timezone.utc).isoformat()
                doc=dict(version=1,selection=[lid],selectionKey=scheduler.line_selection.selection_key([lid]),
                         entries=[dict(lineId=lid,operatorId='TEST',shortName='T1')],receipts=dict(lines=stamp,operators=stamp))
                (root/'.resolved-selection.json').write_text(json.dumps(doc))
                return doc
            env=dict(LINE_DATA_DIR=directory,LINE_SELECTION=json.dumps([lid]))
            done=type('Result', (), dict(returncode=0))()
            with patch.dict(os.environ,env,clear=True),patch.object(scheduler.subprocess,'run',return_value=done) as run,patch.object(scheduler.line_selection,'resolve',side_effect=[OSError('offline'),resolved]) as resolve,patch('sys.argv',['scheduler','--once']),contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(scheduler.main(),1)
                self.assertEqual(scheduler.main(),1)
                self.assertEqual(resolve.call_count,1) # still inside the pause
                state=json.loads(status_file.read_text());self.assertEqual(state['status'],'failed')
                state['attemptedAt']=time.time()-1801;status_file.write_text(json.dumps(state))
                resolve.side_effect=resolved
                self.assertEqual(scheduler.main(),0)
                self.assertEqual(scheduler.main(),0)
                self.assertEqual(resolve.call_count,2) # a resolved day is not repeated
                self.assertEqual(run.call_count,1)

    def test_selection_waits_while_the_clock_is_behind_its_last_attempt(self):
        lid='00000000-0000-4000-8000-000000000001';now=time.time()
        today=dt.datetime.now(scheduler.ZONE).date();tomorrow=(today+dt.timedelta(days=1)).isoformat()
        env=dict(LINE_SELECTION=json.dumps([lid]))
        # Also when the clock had already reached another day, and after a success.
        for status in ('failed','attempted','resolved'):
            for date,ahead,expected in ((today.isoformat(),600,0),(tomorrow,86400,0),(tomorrow,-1,1)):
                with self.subTest(status=status,ahead=ahead),tempfile.TemporaryDirectory() as directory:
                    status_file=Path(directory)/'.selection-status.json'
                    before=dict(selection=[lid],date=date,status=status,attemptedAt=now+ahead);status_file.write_text(json.dumps(before))
                    errors=io.StringIO()
                    with patch.dict(os.environ,dict(env,LINE_DATA_DIR=directory),clear=True),patch.object(scheduler.subprocess,'run') as run,patch.object(scheduler.line_selection,'resolve',side_effect=OSError('offline')) as resolve,patch('sys.argv',['scheduler','--once']),contextlib.redirect_stderr(errors):
                        self.assertEqual(scheduler.main(),1)
                    self.assertEqual(resolve.call_count,expected);self.assertEqual(run.call_count,0)
                    if not expected:
                        self.assertEqual(json.loads(status_file.read_text()),before)
                        self.assertIn('clock is behind',errors.getvalue())

    def test_cooldown_stops_the_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            lines = [dict(lineId=f'00000000-0000-4000-8000-{n:012d}') for n in (1, 2)]
            env = dict(LINE_DATA_DIR=directory, LINE_LIST_JSON=json.dumps(lines))
            def limited(cmd, **kwargs):
                (Path(directory) / '.origin-cooldown.json').write_text(json.dumps(dict(until=time.time()+1800)))
                return type('Result', (), dict(returncode=75))()
            with patch.dict(os.environ, env, clear=True), patch.object(scheduler.subprocess, 'run', side_effect=limited) as run, patch('sys.argv', ['scheduler', '--once']), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(scheduler.main(), 1)
                self.assertEqual(scheduler.main(), 1)
                self.assertEqual(run.call_count, 1)


if __name__ == '__main__':
    unittest.main()
