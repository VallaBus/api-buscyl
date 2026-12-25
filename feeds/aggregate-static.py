#!/usr/bin/env python3
"""Build the optional aggregate GTFS from completed current generations only."""
import argparse
import datetime as dt
import fcntl
import importlib.util
import json
import os
import sys
import subprocess
from pathlib import Path
from zoneinfo import ZoneInfo
from gtfs_static import AggregateError, build_generation, _atomic_bytes

ROOT = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('line_scheduler', ROOT/'line-scheduler.py')
scheduler = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scheduler)

def rebuild(directory, lines, start, days):
    root = Path(directory) / 'aggregate'
    root.mkdir(exist_ok=True, parents=True)
    expected = sorted(item['lineId'] for item in lines)
    now = dt.datetime.now(dt.timezone.utc).isoformat()
    status = {'expectedLineIds': expected, 'attemptedAt': now, 'dateFrom': str(start),
              'dateTo': str(start+dt.timedelta(days=days-1)), 'availableLineIds': [], 'errors': []}
    def save(): _atomic_bytes(root/'status.json', (json.dumps(status, indent=2)+'\n').encode())
    with open(root/'.aggregate.lock','w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        archives, input_generations = {}, {}
        for lid in expected:
            try:
                current = (Path(directory)/lid/'current').resolve(strict=True)
                manifest = json.loads((current/'manifest.json').read_text())
                available_dates={c['date'] for c in manifest['counts']}
                requested_dates={(start+dt.timedelta(days=i)).isoformat() for i in range(days)}
                if manifest['lineId']!=lid or manifest['generationId']!=current.name:
                    raise AggregateError('invalid_generation_identity')
                if not requested_dates <= available_dates:
                    raise AggregateError('missing_service_dates')
                if not (current/'gtfs-static.zip').is_file(): raise AggregateError('missing_archive')
                archives[lid]=str(current/'gtfs-static.zip')
                input_generations[lid]=manifest['generationId']
                status['availableLineIds'].append(lid)
            except (OSError,ValueError,TypeError,KeyError) as e:
                status['errors'].append({'lineId':lid,'error':str(e) if isinstance(e,AggregateError) else 'missing_or_invalid_generation'})
        if not expected or status['errors']:
            status.update(status='failed'); save(); return 1
        try:
            existing = json.loads((root/'current.json').read_text())
        except (ValueError,OSError): existing = {}
        fingerprint={'lineGenerations':input_generations,'dateFrom':str(start),'dateTo':status['dateTo']}
        try:
            info=existing.get('generationId','')
            previous=json.loads((root/'generations'/info/'manifest.json').read_text())
            if previous.get('inputs')==fingerprint and previous.get('complete') is True and (root/'generations'/info/'gtfs-static.zip').is_file():
                status.update(status='unchanged',generationId=info); save(); return 0
        except (ValueError,OSError): pass
        try:
            result=build_generation(archives,expected,str(root),inputs=fingerprint)
            status.update(status='published', generationId=result['generationId']);save();return 0
        except (OSError,ValueError,KeyError,TypeError) as e:
            status['errors'].append({'error':str(e) if isinstance(e,AggregateError) else 'aggregate_validation_failed'})
            status.update(status='failed');save();return 1

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--date',default=dt.datetime.now(ZoneInfo('Europe/Madrid')).date().isoformat())
    p.add_argument('--days',type=int,default=int(os.environ.get('LINE_UPDATE_DAYS','31')))
    args=p.parse_args()
    if not 1<=args.days<=31: p.error('days must be 1..31')
    directory=os.environ.get('LINE_DATA_DIR',str(ROOT.parent/'data/lines'))
    result=rebuild(directory,scheduler.load_lines(),dt.date.fromisoformat(args.date),args.days)
    # Optional independent sidecar after publication. A metadata failure is never
    # a failed timetable generation and cannot overwrite the accepted ZIP.
    if result==0 and os.environ.get('LINE_STOP_METADATA_ENABLED')=='true':
        try:
            metadata=subprocess.run([sys.executable,str(ROOT/'stop-metadata.py'),'--directory',directory,'--scheduled'],check=False,timeout=240)
            if metadata.returncode!=0:print('Optional stop metadata unavailable',file=sys.stderr)
        except (OSError,subprocess.TimeoutExpired):print('Optional stop metadata unavailable',file=sys.stderr)
    return result

if __name__=='__main__': sys.exit(main())
