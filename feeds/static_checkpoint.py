"""Experimental, bounded durable cache of independently validated exact source receipts.

This is staging evidence, never a published generation or a transport authority.
Callers must still validate and atomically publish the entire GTFS cohort.
"""
import datetime as dt
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import time
import threading
from zoneinfo import ZoneInfo

ZONE = ZoneInfo('Europe/Madrid')
VERSION = 2
MAX_RECORDS = 50000
MAX_ENTRY = 2 * 1024 * 1024
MAX_TOTAL = 256 * 1024 * 1024
MAX_SPOOL_RECORDS = 100000
MAX_SPOOL_BYTES = 512 * 1024 * 1024
SEMANTIC_ERRORS = (ValueError,TypeError,KeyError,AttributeError,OverflowError,IndexError,RecursionError)


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def digest(value):
    return hashlib.sha256(encoded(value)).hexdigest()


def day_key(at):
    return dt.datetime.fromtimestamp(at, ZONE).date()


def fresh(at, now, max_age, same_day):
    return (type(at) in (float, int) and math.isfinite(at) and 0 <= now-at < max_age
            and (not same_day or day_key(at) == day_key(now)))


def source_namespace(base, explicit=None):
    """Use a nonsecret opaque source namespace, not proxy credentials/origin URL.

    Callers choosing an alternate upstream must provide their own namespace;
    base URL is hashed so no URI data is persisted by this cache.
    """
    return digest([base,explicit or 'default-official-source'])


class StaticCheckpoint:
    def __init__(self, directory, source, fingerprint, first, days, now=time.time):
        directory=Path(directory)
        self.root = directory / '.exact-checkpoints-v1'
        self.context = [source, fingerprint]
        self.now = now
        self.lock = threading.RLock()
        self.metrics = {'hits': 0, 'misses': 0, 'rejected': 0, 'writes': 0,'skipped':0,'pruned':0,'invalidated':0}
        self.sizes = {}; self.global_sizes={}; self.touched=set(); self.lease=None;self.enabled=False
        self.total=0;self.global_total=0
        try:
            # Hold one nonblocking spool lease for the generation lifetime. This
            # avoids O(number of files) per record writes and concurrent line
            # processes racing the aggregate cap. A competing or unwritable
            # spool disables only the optional checkpoint for this generation.
            directory.parent.mkdir(parents=True,exist_ok=True)
            self.lease=open(directory.parent/'.exact-checkpoints-spool.lock','a')
            fcntl.flock(self.lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
            self.root.mkdir(mode=0o700,parents=True,exist_ok=True)
            if self.root.is_symlink():raise ValueError('invalid checkpoint directory')
            self._prune_line(first,days)
            # All records belong only to this experimental spool; no published
            # generations or external datasets considered in global accounting.
            for root in directory.parent.glob('*/.exact-checkpoints-v1'):
                if root.is_symlink() or root.parent.is_symlink():continue
                for day in root.iterdir():
                    if not day.is_dir() or day.is_symlink():continue
                    # Exclusive global lease: any leftover temporary record in
                    # any line is an interrupted write, never valid evidence.
                    for file in day.glob('.checkpoint-*.tmp'):
                        if file.is_file() and not file.is_symlink():file.unlink()
                    for file in day.glob('*.json'):
                        if file.is_file() and not file.is_symlink():self.global_sizes[file]=file.stat().st_size
            self.global_total=sum(self.global_sizes.values())
            self.total=sum(self.sizes.values())
            # An inherited oversize spool is pruned only by eviction ordering
            # (mtime never represents freshness). No publication is touched.
            if self.global_total>MAX_SPOOL_BYTES or len(self.global_sizes)>MAX_SPOOL_RECORDS:
                for file in sorted(self.global_sizes,key=lambda p:(p.stat().st_mtime,str(p))):
                    if self.global_total<=MAX_SPOOL_BYTES and len(self.global_sizes)<=MAX_SPOOL_RECORDS:break
                    self._remove(file)
            self.enabled=True
        except (OSError,*SEMANTIC_ERRORS):
            self.metrics['skipped']+=1;self.close()

    def close(self):
        if self.lease is not None:
            try:self.lease.close()
            finally:self.lease=None
        self.enabled=False

    def _prune_line(self,first,days):
        last=first+dt.timedelta(days=days-1)
        for directory in self.root.iterdir():
            if not directory.is_dir() or directory.is_symlink():continue
            try:date=dt.date.fromisoformat(directory.name)
            except ValueError:continue
            for file in directory.glob('*.json'):
                if not file.is_file() or file.is_symlink():continue
                size=file.stat().st_size
                # Prune superseded source/fingerprint records even within the
                # requested date window; never let churn block valid GTFS.
                try:
                    if date<first-dt.timedelta(days=1) or date>last or size>MAX_ENTRY:raise ValueError('outside spool bounds')
                    record=json.loads(file.read_bytes())
                    if (record['identity'][:3]!=[VERSION,*self.context] or record['identity'][3]!=date.isoformat()
                            or record['sha256']!=digest(record['payload'])
                            or not fresh(record['payload']['receivedAt'],self.now(),31*86400,False)):
                        raise ValueError('superseded or corrupt checkpoint')
                except SEMANTIC_ERRORS:
                    file.unlink();self.metrics['pruned']+=1;continue
                self.sizes[file]=size
            for file in directory.glob('.checkpoint-*.tmp'):
                if file.is_file() and not file.is_symlink():file.unlink()
            if not any(directory.iterdir()):directory.rmdir()

    def _identity(self, date, kind, key):
        date=dt.date.fromisoformat(date).isoformat();identity=[VERSION,*self.context,date,kind,key]
        return self.root/date/(digest(identity)+'.json'),identity

    def _remove(self,file):
        try:file.unlink(missing_ok=True)
        except OSError:return
        self.total-=self.sizes.pop(file,0);self.global_total-=self.global_sizes.pop(file,0)
        self.metrics['pruned']+=1

    def invalidate_touched(self):
        # A combined-date/GTFS semantic failure can reveal a contradiction not
        # visible in an individual receipt; do not make that evidence sticky.
        with self.lock:
            for file in self.touched:
                if file in self.sizes:
                    self._remove(file);self.metrics['invalidated']+=1
            self.touched.clear()

    def load(self,date,kind,key,validator,max_age,same_day=False):
        with self.lock:
            if not self.enabled:return None
            try:
                file,identity=self._identity(date,kind,key)
                if file.is_symlink() or file.parent.is_symlink() or file.stat().st_size>MAX_ENTRY:raise ValueError('checkpoint size/path')
                record=json.loads(file.read_bytes())
                if (record['identity']!=identity or record['sha256']!=digest(record['payload'])
                        or not fresh(record['payload']['receivedAt'],self.now(),max_age,same_day)
                        or validator(record['payload']['data'])!=record['payload']['validation']):raise ValueError('checkpoint stale or invalid')
            except FileNotFoundError:
                self.metrics['misses']+=1;return None
            except (OSError,*SEMANTIC_ERRORS):
                self.metrics['rejected']+=1;return None
            self.touched.add(file);self.metrics['hits']+=1
            return record['payload']['data'],record['payload']['receivedAt'],'checkpoint'

    def save(self,date,kind,key,data,at,status,validator):
        with self.lock:
            if not self.enabled:return
            try:self._save(date,kind,key,data,at,status,validator)
            except (OSError,*SEMANTIC_ERRORS):self.metrics['skipped']+=1

    def _save(self,date,kind,key,data,at,status,validator):
        validation=validator(data)
        if status not in ('fresh','refreshed') or not fresh(at,self.now(),31*86400,False):self.metrics['skipped']+=1;return
        file,identity=self._identity(date,kind,key)
        payload={'data':data,'receivedAt':at,'validation':validation}
        body=encoded({'identity':identity,'payload':payload,'sha256':digest(payload)})
        old=self.sizes.get(file,0);gold=self.global_sizes.get(file,0)
        if (len(body)>MAX_ENTRY or len(self.sizes)+(file not in self.sizes)>MAX_RECORDS
                or self.total-old+len(body)>MAX_TOTAL or len(self.global_sizes)+(file not in self.global_sizes)>MAX_SPOOL_RECORDS
                or self.global_total-gold+len(body)>MAX_SPOOL_BYTES):
            # A full cache is a performance miss, not a static publication failure.
            self.metrics['skipped']+=1;return
        file.parent.mkdir(mode=0o700,exist_ok=True)
        if file.parent.is_symlink() or file.is_symlink():raise ValueError('invalid static checkpoint path')
        tmp=file.parent/('.checkpoint-'+file.stem+'.tmp')
        fd=os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
        try:
            with os.fdopen(fd,'wb') as f:f.write(body);f.flush();os.fsync(f.fileno())
            os.replace(tmp,file)
            self.sizes[file]=len(body);self.total+=len(body)-old
            self.global_sizes[file]=len(body);self.global_total+=len(body)-gold
            for directory in (file.parent,self.root):
                fd2=os.open(directory,os.O_RDONLY)
                try:os.fsync(fd2)
                finally:os.close(fd2)
        except OSError:
            if file in self.sizes: self._remove(file)
            raise
        finally:
            if tmp.exists():tmp.unlink()
        self.touched.add(file);self.metrics['writes']+=1


def trip_times(trip,date,route,instant):
    if not isinstance(trip,dict) or trip.get('iIdLineaTrayecto')!=route:
        raise ValueError('checkpoint wrong trip route')
    tid=trip['iIdExpedicion']
    if not isinstance(tid,str) or not tid:raise ValueError('checkpoint missing trip identity')
    service=dt.date.fromisoformat(date);start=instant(trip['dtHora']);end=instant(trip['dtHoraLlegada'])
    # Service date midnight continuation is legitimate; do not use cross-date
    # safe_times(), which rejects overnight/DST. More exotic bounds merely
    # disable the optional cache, never reject otherwise valid source GTFS.
    if end<start or any((t.astimezone(ZONE).date()-service).days not in (0,1) for t in (start,end)):
        raise ValueError('checkpoint invalid trip service day')
    return start,end


def validate_list(date,route,items,instant):
    if not isinstance(items,list):raise ValueError('checkpoint invalid list')
    ids=set()
    for trip in items:
        trip_times(trip,date,route,instant);tid=trip['iIdExpedicion']
        if tid in ids:raise ValueError('checkpoint duplicate trip')
        ids.add(tid)
    return 'exact-list-v2'


class ArrivalTimingMismatch(ValueError):
    """Semantic mismatch only; no source payload or credential in diagnostic."""
    def __init__(self,date,route,tid,first_delta,last_delta,decreasing):
        self.mask=int(first_delta!=0)|2*int(last_delta!=0)|4*int(decreasing>0)
        self.category=[name for bit,name in ((1,'first'),(2,'last'),(4,'nonmonotonic')) if self.mask&bit]
        self.date=date
        self.template=digest([route,tid])[:16]
        super().__init__('checkpoint inconsistent trip/arrival times '+json.dumps({'date':date,'template':self.template,'categories':self.category,'firstDeltaSeconds':first_delta,'lastDeltaSeconds':last_delta,'decreasingPairs':decreasing},sort_keys=True,separators=(',',':')))
    @property
    def exit_code(self):return 80+self.mask

def validate_arrivals(date,trip,items,stops,instant,official_route_stops=None):
    route=trip['iIdLineaTrayecto'];start,end=trip_times(trip,date,route,instant)
    if not isinstance(items,list) or not items:raise ValueError('checkpoint missing arrivals')
    service=dt.date.fromisoformat(date);ordered=sorted(items,key=lambda a:a['iOrden']);orders=set();used=set();times=[];membership={}
    for arrival in ordered:
        sid,order=arrival['iIdParada'],arrival['iOrden']
        if sid not in stops or type(order) is not int or order<0 or order in orders:raise ValueError('checkpoint invalid stop sequence')
        orders.add(order);used.add(sid);membership[order]=sid;at=instant(arrival['dtHora']);times.append(at)
        if (at.astimezone(ZONE).date()-service).days not in (0,1):raise ValueError('checkpoint invalid arrival service day')
    first_delta=(times[0]-start).total_seconds();last_delta=(times[-1]-end).total_seconds();decreasing=sum(a>b for a,b in zip(times,times[1:]))
    if first_delta or last_delta or decreasing:
        raise ArrivalTimingMismatch(date,route,trip['iIdExpedicion'],first_delta,last_delta,decreasing)
    # Independently verified routeStops may already exist in a caller's context.
    # Do not perform an extra source request solely for this optimization. Exact
    # identity+date+trip timing+known stops still required without that metadata.
    official=None
    if official_route_stops is not None:
        official={row['iOrdenEnTrayecto']:row['iIdParada'] for row in official_route_stops}
        if len(official)!=len(official_route_stops) or membership!=official:raise ValueError('checkpoint official route sequence mismatch')
    return digest([official,[stops[sid] for sid in sorted(used)]])
