#!/usr/bin/env python3
"""Optional municipality sidecar for one verified aggregate static generation.

Offline seed mode reads two explicit retained source files. Scheduled mode uses
only the existing bulk topology cache/local source service. No per-stop queries.
"""
import argparse
import csv
import fcntl
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import sys
import unicodedata
import zipfile
from collections import defaultdict
from gtfs_static import _atomic_bytes

ROOT=Path(__file__).resolve().parent
MAX_SOURCE_BYTES=32*1024*1024
MAX_METADATA_BYTES=4*1024*1024
MAX_RECORDS=100000
MAX_ZIP_BYTES=256*1024*1024
SHA=re.compile(r'^[a-f0-9]{64}$')
GEN=re.compile(r'^[a-f0-9]{20}$')

def json_file(file,limit=MAX_SOURCE_BYTES):
    p=Path(file)
    if p.stat().st_size>limit:raise ValueError('JSON input too large')
    return json.loads(p.read_bytes())

def canonical(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode('utf-8')

def sha(value):return hashlib.sha256(value).hexdigest()

def clean_text(value,max_len):
    if not isinstance(value,str):return None
    value=unicodedata.normalize('NFC',value.strip())
    if not value or len(value)>max_len or any(unicodedata.category(x).startswith('C') for x in value):return None
    return value

def valid_source_id(value):
    # Source IDs are opaque and canonical, not integers or inferred from labels.
    return isinstance(value,str) and bool(value) and len(value)<=128 and not any(unicodedata.category(x).startswith('C') for x in value)

def mapping(stop_ids,stops,municipalities):
    if any(not isinstance(x,list) or len(x)>MAX_RECORDS for x in (stops,municipalities)):raise ValueError('Invalid source catalogue')
    if len(stop_ids)>MAX_RECORDS or len(stop_ids)!=len(set(stop_ids)):raise ValueError('Invalid GTFS stop IDs')
    by_stop=defaultdict(set);by_town=defaultdict(set)
    for row in stops:
        if not isinstance(row,dict):raise ValueError('Malformed stop source')
        sid,p,m=(row.get(k) for k in ('iIdParada','iIdProvince','iIdMunicipality'))
        if valid_source_id(sid):
            by_stop[sid].add((p,m) if valid_source_id(p) and valid_source_id(m) else None)
    for row in municipalities:
        if not isinstance(row,dict):raise ValueError('Malformed municipality source')
        p,m=(row.get(k) for k in ('iIdProvince','iIdMunicipality'))
        if valid_source_id(p) and valid_source_id(m):by_town[(p,m)].add(clean_text(row.get('sName'),128))
    out=[];missing=0
    for sid in sorted(stop_ids):
        if not valid_source_id(sid):raise ValueError('Invalid GTFS stop ID')
        keys=by_stop[sid]
        if len(keys)!=1 or None in keys:missing+=1;continue
        names=by_town[next(iter(keys))]
        if len(names)!=1 or None in names:missing+=1;continue
        out.append({'stopId':sid,'municipality':next(iter(names))})
    return out,missing

def current(directory,generation_id=None):
    root=Path(directory)/'aggregate'
    generation=generation_id if generation_id is not None else json_file(root/'current.json',4096).get('generationId')
    if not isinstance(generation,str) or not GEN.fullmatch(generation):raise ValueError('Invalid aggregate generation')
    folder=root/'generations'/generation;manifest=json_file(folder/'manifest.json',MAX_METADATA_BYTES)
    digest=manifest.get('sha256'); file=folder/'gtfs-static.zip'
    if manifest.get('complete') is not True or manifest.get('generationId')!=generation or not isinstance(digest,str) or not SHA.fullmatch(digest):raise ValueError('Invalid aggregate manifest')
    size=file.stat().st_size
    if not 0<size<=MAX_ZIP_BYTES or size!=manifest.get('bytes'):raise ValueError('Invalid aggregate size')
    payload=file.read_bytes()
    if sha(payload)!=digest:raise ValueError('Aggregate digest mismatch')
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        if archive.namelist().count('stops.txt')!=1 or archive.getinfo('stops.txt').file_size>MAX_SOURCE_BYTES:raise ValueError('Invalid stops table')
        with io.TextIOWrapper(archive.open('stops.txt'),encoding='utf-8-sig',newline='') as stream:
            reader=csv.DictReader(stream)
            if 'stop_id' not in (reader.fieldnames or ()):raise ValueError('Missing stop_id')
            stops=[r['stop_id'] for r in reader]
    if not stops or len(stops)>MAX_RECORDS or manifest.get('tables',{}).get('stops.txt')!=len(stops):raise ValueError('Invalid aggregate stop count')
    return root,generation,digest,stops

def build(directory,stops,municipalities,generation_id=None,source_receipts=None):
    root,generation,digest,stop_ids=current(directory,generation_id)
    metadata=root/'metadata';metadata.mkdir(parents=True,exist_ok=True)
    # Only one writer; never edit immutable aggregate ZIP or manifest files.
    with (metadata/'.metadata.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        records,missing=mapping(stop_ids,stops,municipalities)
        target=metadata/(digest+'.json')
        # Fail closed for missing/conflicting records rather than silently dropping
        # accepted municipalities. Prior accepted metadata for same digest survives.
        try: prior=json_file(target,MAX_METADATA_BYTES)
        except (OSError,ValueError):prior=None
        if missing:
            raise ValueError(f'Incomplete stop metadata: {missing} unresolved')
        if generation_id is None:
            if json_file(root/'current.json',4096).get('generationId')!=generation:raise ValueError('Aggregate changed during metadata build')
        elif current(directory,generation_id)[2:]!=(digest,stop_ids):raise ValueError('Prepared aggregate changed during metadata build')
        document={'schemaVersion':1,'feedSha256':digest,'stops':records}
        payload=canonical(document)
        if len(payload)>MAX_METADATA_BYTES:raise ValueError('Stop metadata exceeds size limit')
        # Private provenance only, no raw source datasets or official IDs in response.
        receipt={'generationId':generation,'feedSha256':digest,'stopCount':len(records),
                 'topologySha256':sha(canonical(stops)),'municipalitiesSha256':sha(canonical(municipalities)),
                 'metadataSha256':sha(payload)}
        if source_receipts is not None:receipt['sourceReceipts']=source_receipts
        # Keep document and proof together; one atomic write preserves the last
        # valid pair even if storage fails. Never expose the envelope at HTTP.
        envelope={'document':document,'provenance':receipt}
        encoded=canonical(envelope)
        if len(encoded)>MAX_METADATA_BYTES:raise ValueError('Stop metadata exceeds size limit')
        if prior!=envelope:_atomic_bytes(target,encoded)
        return receipt

def scheduled(directory):
    spec=importlib.util.spec_from_file_location('line_generator',ROOT/'generate-line.py')
    generator=importlib.util.module_from_spec(spec);spec.loader.exec_module(generator)
    base=os.environ.get('LINE_SOURCE_URL','http://127.0.0.1:3102')
    cache=os.environ.get('LINE_SOURCE_CACHE_DIR',str(Path(directory)/'.source-cache'))
    # Both bulk endpoints use the existing shared topology cache and origin budget.
    return build(directory,generator.topology(base,'stops',cache),generator.topology(base,'municipalities',cache))

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--directory',default=os.environ.get('LINE_DATA_DIR',str(ROOT.parent/'data/lines')))
    p.add_argument('--stops');p.add_argument('--municipalities');p.add_argument('--scheduled',action='store_true')
    args=p.parse_args()
    if args.scheduled:
        if args.stops or args.municipalities:p.error('Do not mix offline and scheduled modes')
        result=scheduled(args.directory)
    else:
        if not args.stops or not args.municipalities:p.error('Offline mode requires both source files; no origin calls')
        result=build(args.directory,json_file(args.stops),json_file(args.municipalities))
    print(json.dumps({'feedSha256':result['feedSha256'],'stopCount':result['stopCount']}))
    return 0

if __name__=='__main__':
    try:sys.exit(main())
    except Exception:
        print('Stop metadata build failed; existing metadata unchanged',file=sys.stderr)
        sys.exit(1)
