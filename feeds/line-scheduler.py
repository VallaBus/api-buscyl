#!/usr/bin/env python3
"""Refresh approved lines sequentially once per service day in Europe/Madrid."""
import argparse
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent
ZONE = ZoneInfo('Europe/Madrid')
SELECTION_RETRY_SECONDS = 1800
import line_selection


def load_lines():
    selected = line_selection.selection()
    if selected is not None:
        if not selected:return []
        doc=line_selection.read_catalog(os.environ.get('LINE_DATA_DIR',str(ROOT.parent/'data/lines')),selected)
        return [] if doc is None else doc['entries']
    explicit = os.environ.get('LINE_LIST_JSON')
    catalog_file = os.environ.get('LINE_CATALOG_FILE')
    if explicit and explicit.strip():
        value = json.loads(explicit)
    elif catalog_file:
        catalog = json.loads(Path(catalog_file).read_text(encoding='utf8'))
        value = [dict(lineId=e['lineId'], operatorId=e['operatorId'],
                      shortName=e['publicCode']) for e in catalog['entries']]
    else:
        value = []
    if not isinstance(value, list):
        raise ValueError('Line configuration must be an array')
    seen = set()
    for item in value:
        if not isinstance(item, dict):
            raise ValueError('Invalid line configuration')
        lid = item.get('lineId')
        try:
            canonical = str(uuid.UUID(lid))
        except (ValueError, TypeError, AttributeError):
            raise ValueError('Invalid lineId')
        if canonical != lid or lid in seen:
            raise ValueError('Each line must have a unique canonical lineId')
        seen.add(lid)
    return value


def save_state(path, state):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(state), encoding='utf8')
    os.replace(temporary, path)


def save_durable_state(path, state):
    temporary=path.with_suffix('.tmp')
    with temporary.open('w',encoding='utf8') as f:
        json.dump(state,f,separators=(',',':'));f.flush();os.fsync(f.fileno())
    os.replace(temporary,path)
    fd=os.open(str(path.parent),os.O_RDONLY)
    try:os.fsync(fd)
    finally:os.close(fd)


def coverage(directory, lines, today, days):
    report = []
    for item in lines:
        lid = item['lineId']
        try:
            m = json.loads((directory / lid / 'current/manifest.json').read_text(encoding='utf8'))
            start, end = dt.date.fromisoformat(m['dateFrom']), dt.date.fromisoformat(m['dateTo'])
            counts = {c['date']: c['trips'] for c in m['counts']}
            missing = [(today + dt.timedelta(days=i)).isoformat() for i in range(days)
                       if not start <= today + dt.timedelta(days=i) <= end
                       or (today + dt.timedelta(days=i)).isoformat() not in counts]
            empty = [day for day, count in counts.items() if not count]
            report.append(dict(lineId=lid, dateFrom=str(start), dateTo=str(end),
                               missingDates=missing, emptyDates=empty))
        except (OSError, ValueError, KeyError, TypeError):
            report.append(dict(lineId=lid, missingDates=[today.isoformat()], error='no_valid_manifest'))
    outfile=directory/'.coverage.json'
    try: previous=json.loads(outfile.read_text(encoding='utf8'))
    except (OSError,ValueError):previous=None
    if previous != report:
        save_state(outfile,report)
        incomplete=sum(bool(row.get('missingDates')) for row in report)
        empty=sum(bool(row.get('emptyDates')) for row in report)
        if incomplete or empty:
            print(f'Coverage warnings: {incomplete} lines missing dates; {empty} lines have empty dates of {len(report)}',file=sys.stderr,flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--force', action='store_true')
    args = parser.parse_args()
    selected=line_selection.selection()
    lines = load_lines()
    directory = Path(os.environ.get('LINE_DATA_DIR', str(ROOT.parent / 'data/lines')))
    directory.mkdir(parents=True, exist_ok=True)
    hour = int(os.environ.get('LINE_UPDATE_HOUR', '3'))
    days = int(os.environ.get('LINE_UPDATE_DAYS', '31'))
    limit = int(os.environ.get('LINE_MAX_PER_PASS', '32'))
    if not 0 <= hour <= 23 or not 1 <= days <= 31 or limit < 1:
        raise ValueError('Invalid scheduler limits')
    state_file = directory / '.scheduler-state.json'
    retry_file = directory / '.scheduler-retries.json'
    status_file = directory / '.scheduler-status.json'
    selection_status=directory/'.selection-status.json'
    cursor_file=directory/'.selection-cursor.json'
    blocked_file = directory / '.origin-blocked.json'
    def read_state(path):
        return json.loads(path.read_text(encoding='utf8')) if path.exists() else {}
    with open(directory / '.scheduler.lock', 'w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        warned = False
        while True:
            now = dt.datetime.now(ZONE)
            today = now.date().isoformat()
            state, retries = read_state(state_file), read_state(retry_file)
            statuses = read_state(status_file)
            failures = False
            cooldown = read_state(directory / '.origin-cooldown.json').get('until', 0)
            budget_file = directory / '.origin-budget-exhausted.json'
            budget = read_state(budget_file)
            budget_until = 0
            if budget:
                try:
                    budget_until = dt.datetime.fromisoformat(budget['resetAt'].replace('Z', '+00:00')).timestamp()
                except (KeyError, ValueError, TypeError):
                    raise ValueError('Invalid persisted origin budget reset')
            if selected is not None and selected:
                resolution=read_state(selection_status)
                same=resolution.get('selection')==selected and resolution.get('date')==today
                attempted_at=resolution.get('attemptedAt')
                elapsed=time.time()-attempted_at if isinstance(attempted_at,(int,float)) else None
                # The clock went back: admit nothing until it reaches the last attempt again.
                reversed_clock=elapsed is not None and elapsed<0
                if reversed_clock and not warned:
                    print('Line selection waits: the clock is behind its last attempt',file=sys.stderr,flush=True)
                warned=reversed_clock
                # One success per day; a failed or interrupted attempt waits like a failed line.
                settled=reversed_clock or same and (resolution.get('status')=='resolved' or
                    elapsed is not None and elapsed<SELECTION_RETRY_SECONDS)
                if not settled and time.time()>=max(cooldown,budget_until) and not blocked_file.exists():
                    # Persist attempt before network I/O, so a crash also respects the pause.
                    resolution={'selection':selected,'date':today,'status':'attempted','attemptedAt':time.time()}
                    save_durable_state(selection_status,resolution)
                    try:
                        doc=line_selection.resolve(directory,selected,os.environ.get('LINE_SOURCE_URL','http://127.0.0.1:3102'))
                        resolution.update(status='resolved',count=len(doc['entries']),receipts=doc['receipts'])
                    except (OSError,ValueError,KeyError,TypeError,AttributeError) as exc:
                        resolution.update(status='failed')
                        print(f'Line selection failed ({type(exc).__name__}); retry after 30 minutes',file=sys.stderr,flush=True)
                    save_durable_state(selection_status,resolution)
                lines=load_lines()
                if not lines or resolution.get('status')!='resolved' or resolution.get('date')!=today or resolution.get('selection')!=selected:
                    if args.once:return 1
                    time.sleep(60);continue
            if (args.once or now.hour >= hour) and time.time() >= max(cooldown, budget_until) and not blocked_file.exists():
                attempted = 0
                # Rotate explicit selected catalog across capped/restarted days;
                # legacy file/list behavior remains unchanged.
                cursor=read_state(cursor_file) if selected is not None else {}
                identity=[e['lineId'] for e in lines]
                start_index=(cursor.get('next',0)%len(lines)) if lines and cursor.get('ids')==identity and isinstance(cursor.get('next'),int) else 0
                for step in range(len(lines)):
                    pos=(start_index+step)%len(lines)
                    item=lines[pos]
                    lid = item['lineId']
                    if dt.datetime.now(ZONE).date().isoformat() != today and not args.once:
                        break
                    if not args.force and (state.get(lid) == today or time.time() < retries.get(lid, 0)):
                        continue
                    if attempted >= limit:
                        break
                    attempted += 1
                    if selected is not None:save_durable_state(cursor_file,{'ids':identity,'next':(pos+1)%len(lines)})
                    cmd = [sys.executable, str(ROOT / 'generate-line.py'), '--line', lid,
                           '--start-date', today, '--days', str(days), '--output', str(directory),
                           '--workers', os.environ.get('LINE_GENERATION_WORKERS', '1')]
                    if item.get('operatorId'):
                        cmd += ['--operator', str(item['operatorId'])]
                    if item.get('shortName'):
                        cmd += ['--short-name', str(item['shortName'])]
                    try:
                        result = subprocess.run(cmd, check=False)
                        code = result.returncode
                        success = code == 0
                    except OSError as exc:
                        print(f'Cannot start generation: {exc}', file=sys.stderr, flush=True)
                        code = 1
                        success = False
                    statuses[lid] = dict(date=today, updatedAt=dt.datetime.now(dt.timezone.utc).isoformat(), exitCode=code, status='published' if success else 'blocked' if code == 78 else 'budget_exhausted' if code == 76 else 'deferred' if code == 75 else 'failed')
                    save_state(status_file, statuses)
                    if success:
                        state[lid] = today
                        retries.pop(lid, None)
                        save_state(state_file, state)
                    else:
                        failures = True
                        if code == 76:
                            print('Origin budget exhausted; scheduler paused until reset', file=sys.stderr, flush=True)
                            break
                        if code == 78:
                            save_state(blocked_file, dict(date=today, lineId=lid, reason='origin_access_rejected'))
                            print('Origin access rejected; scheduler paused pending operator review', file=sys.stderr, flush=True)
                            break
                        retries[lid] = time.time() + 1800
                        print(f'Generation failed for {lid}; retry after 30 minutes', file=sys.stderr, flush=True)
                    save_state(retry_file, retries)
                    if time.time() < read_state(directory / '.origin-cooldown.json').get('until', 0):
                        break
                coverage(directory, lines, now.date(), days)
                if failures and os.environ.get('LINE_AGGREGATE_ENABLED') == 'true':
                    aggregate = directory / 'aggregate'
                    aggregate.mkdir(parents=True, exist_ok=True)
                    save_state(aggregate / 'status.json', dict(status='failed', dateFrom=today,
                        attemptedAt=dt.datetime.now(dt.timezone.utc).isoformat(),
                        expectedLineIds=[e['lineId'] for e in lines],
                        availableLineIds=[e['lineId'] for e in lines if state.get(e['lineId']) == today],
                        errors=[dict(error='line_update_incomplete')]))
                # Build only after every configured line has succeeded for this day.
                if os.environ.get('LINE_AGGREGATE_ENABLED') == 'true' and lines and not failures and all(state.get(e['lineId']) == today for e in lines):
                    aggregate_status = read_state(directory / 'aggregate/status.json')
                    aggregate_day = aggregate_status.get('dateFrom') == today
                    successful = aggregate_day and aggregate_status.get('status') in ('published', 'unchanged')
                    # Retry local aggregate errors at most every 30 minutes.
                    retry_due = True
                    if aggregate_day and aggregate_status.get('attemptedAt'):
                        try:
                            retry_due = time.time() - dt.datetime.fromisoformat(aggregate_status['attemptedAt']).timestamp() >= 1800
                        except ValueError:
                            pass
                    if attempted or args.force or not successful and (retry_due or args.once):
                        result = subprocess.run([sys.executable, str(ROOT / 'aggregate-static.py'), '--date', today, '--days', str(days)], check=False)
                        failures = result.returncode != 0
                        if failures:
                            print('Aggregate generation failed; previous generation retained', file=sys.stderr, flush=True)
            if args.once:
                if blocked_file.exists() or time.time() < max(cooldown, budget_until):
                    return 1
                return 1 if failures or any(state.get(e['lineId']) != today for e in lines) else 0
            time.sleep(60)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (ValueError, OSError, BlockingIOError) as exc:
        print(f'Line scheduler failed: {exc}', file=sys.stderr)
        sys.exit(1)
