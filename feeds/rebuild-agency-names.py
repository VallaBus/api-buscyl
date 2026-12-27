#!/usr/bin/env python3
"""Offline presentation-only re-export of an existing complete GTFS seed.

Reads retained official operator catalogue, copies unchanged raw snapshots, and
rebuilds the normal aggregate. Never downloads data or writes the input seed.
"""
import argparse,csv,datetime as dt,hashlib,io,json,os,re,shutil,subprocess,sys,tempfile,uuid,zipfile
from pathlib import Path
from exportar import agency_name
from gtfs_static import FEED_INFO,build_generation

ROOT=Path(__file__).resolve().parent
GEN=re.compile(r'^[a-f0-9]{20}$')
LINEGEN=re.compile(r'^(?:\d{8}T\d{6}Z-[a-f0-9]{8}|colors-\d{8})$')
SHA=re.compile(r'^[a-f0-9]{64}$')

def sha(file):return hashlib.sha256(Path(file).read_bytes()).hexdigest()
def read_json(file):return json.loads(Path(file).read_text(encoding='utf-8'))

def operator_names(records):
    if not isinstance(records,list):raise ValueError('Invalid operator catalogue')
    names={}
    for r in records:
        oid=r.get('iIdOperator')
        if not isinstance(oid,str) or not oid:continue
        name=agency_name(r)
        if oid in names and names[oid]!=name:raise ValueError('Conflicting official operator name')
        names[oid]=name
    return names

def converted_agency(payload,names,expected=None):
    reader=csv.DictReader(io.StringIO(payload.decode('utf-8-sig'),newline=''))
    fields=reader.fieldnames
    if not fields or len(fields)!=len(set(fields)) or not {'agency_id','agency_name'}<=set(fields):raise ValueError('Invalid agency table')
    rows=list(reader)
    if not rows or any(None in x or any(v is None for v in x.values()) for x in rows):raise ValueError('Invalid agency rows')
    if expected is not None and {r['agency_id'] for r in rows}!={expected}:raise ValueError('Unexpected agency ID')
    if len({r['agency_id'] for r in rows})!=len(rows):raise ValueError('Duplicate agency ID')
    for r in rows:
        # Absent retained catalogue entry is not authority: keep original nonblank name.
        r['agency_name']=names.get(r['agency_id'],r['agency_name'])
        if not r['agency_name'].strip():raise ValueError('Absent agency name')
    out=io.StringIO(newline='');w=csv.DictWriter(out,fieldnames=fields,lineterminator='\n');w.writeheader();w.writerows(rows)
    return out.getvalue().encode('utf-8')

def rewrite_zip(source,target,names,expected=None):
    with zipfile.ZipFile(source) as old,zipfile.ZipFile(target,'w') as new:
        entries=old.infolist()
        if len({i.filename for i in entries})!=len(entries) or sum(i.filename=='agency.txt' for i in entries)!=1:raise ValueError('Invalid GTFS archive')
        for entry in entries:
            data=old.read(entry)
            if entry.filename=='agency.txt':data=converted_agency(data,names,expected)
            new.writestr(entry,data)

def prove(source,target,names):
    """All non-agency table bytes identical; agency table only name values differ."""
    with zipfile.ZipFile(source) as a,zipfile.ZipFile(target) as b:
        if set(a.namelist())!=set(b.namelist()):raise ValueError('GTFS table set changed')
        for name in a.namelist():
            if name=='agency.txt':
                # Normal aggregate CSV writer may reorder rows; compare exact ID rows.
                old={r['agency_id']:r for r in csv.DictReader(io.StringIO(converted_agency(a.read(name),names).decode('utf-8')))}
                new={r['agency_id']:r for r in csv.DictReader(io.StringIO(b.read(name).decode('utf-8-sig')))}
                if old!=new:raise ValueError('Agency values beyond intended names changed')
            elif name==FEED_INFO:
                # The version follows the content, so new names change it.
                old,new=[[{**r,'feed_version':None} for r in csv.DictReader(io.StringIO(z.read(name).decode('utf-8-sig')))] for z in (a,b)]
                if old!=new:raise ValueError('Unexpected GTFS table change: '+name)
            elif a.read(name)!=b.read(name):raise ValueError('Unexpected GTFS table change: '+name)

def build(source,output,operators,validate=True):
    source=Path(source).resolve(strict=True);output=Path(output).resolve()
    if source==output or source in output.parents or output in source.parents or output.exists():raise ValueError('Output must be a separate new seed directory')
    names=operator_names(operators)
    oldagg=source/'aggregate';oldgid=read_json(oldagg/'current.json')['generationId']
    if not GEN.fullmatch(oldgid):raise ValueError('Invalid aggregate generation')
    oldmanifest=read_json(oldagg/'generations'/oldgid/'manifest.json');oldzip=oldagg/'generations'/oldgid/'gtfs-static.zip'
    if oldmanifest.get('complete') is not True or oldmanifest['generationId']!=oldgid or sha(oldzip)!=oldmanifest['sha256']:raise ValueError('Invalid original aggregate')
    ids=oldmanifest['lineIds'];oldlines=oldmanifest['inputs']['lineGenerations'];newlines={};archives={};line_reports={}
    if not ids or len(ids)!=len(set(ids)) or set(ids)!=set(oldlines):raise ValueError('Invalid aggregate coverage')
    output.mkdir(mode=0o700)
    try:
        for lid in sorted(ids):
            if str(uuid.UUID(lid))!=lid or not LINEGEN.fullmatch(oldlines[lid]):raise ValueError('Invalid line identity')
            prior=(source/lid/'current').resolve(strict=True)
            if prior!=(source/lid/'generations'/oldlines[lid]).resolve(strict=True):raise ValueError('Line generation mismatch')
            m=read_json(prior/'manifest.json');operator_ids={read_json(prior/(day['date']+'.json'))['operator']['iIdOperator'] for day in m['counts']}
            if len(operator_ids)!=1:raise ValueError('Inconsistent snapshot operator')
            oid=next(iter(operator_ids))
            if m.get('operatorId',oid)!=oid:raise ValueError('Operator manifest mismatch')
            if m['lineId']!=lid or m['generationId']!=oldlines[lid]:raise ValueError('Invalid line manifest')
            if any(not x.is_file() or x.is_symlink() for x in prior.iterdir()):raise ValueError('Unexpected generation entry')
            # Preserve every snapshot byte and receipt. New ID identifies presentation-only revision.
            gid=dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ-')+uuid.uuid4().hex[:8]
            parent=output/lid/'generations';parent.mkdir(parents=True,mode=0o700);target=parent/gid;target.mkdir(mode=0o700)
            for f in prior.iterdir():
                if f.name not in ('gtfs-static.zip','manifest.json'):shutil.copy2(f,target/f.name)
            old_line_zip=prior/'gtfs-static.zip';new_line_zip=target/'gtfs-static.zip'
            rewrite_zip(old_line_zip,new_line_zip,names,oid);prove(old_line_zip,new_line_zip,names)
            m['generationId']=gid;m['zipSha256']=sha(new_line_zip);(target/'manifest.json').write_text(json.dumps(m,ensure_ascii=False,indent=2),encoding='utf-8')
            if validate:subprocess.run(['node',str(ROOT/'validate-line.mjs'),str(target)],check=True)
            (output/lid/'current').symlink_to(Path('generations')/gid)
            newlines[lid]=gid;archives[lid]=str(new_line_zip)
            line_reports[lid]={'oldGeneration':oldlines[lid],'generationId':gid,'oldSha256':sha(old_line_zip),'sha256':sha(new_line_zip)}
        inputs={**oldmanifest['inputs'],'lineGenerations':newlines}
        with zipfile.ZipFile(oldzip) as z:has_info=FEED_INFO in z.namelist()
        aggregate=build_generation(archives,sorted(ids),str(output/'aggregate'),inputs=inputs,feed_info=has_info)
        newzip=Path(aggregate['path']);prove(oldzip,newzip,names)
        if aggregate['tables']!=oldmanifest['tables']:raise ValueError('Aggregate row counts changed')
        report={'oldGeneration':oldgid,'oldSha256':oldmanifest['sha256'],'generationId':aggregate['generationId'],'sha256':sha(newzip),'tables':aggregate['tables'],'lines':line_reports}
        (output/'migration-report.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
        return report
    except BaseException:
        shutil.rmtree(output);raise

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--source-directory',required=True);p.add_argument('--output-directory',required=True);p.add_argument('--operators',required=True)
    a=p.parse_args();report=build(a.source_directory,a.output_directory,read_json(a.operators));print(json.dumps({k:v for k,v in report.items() if k!='lines'}));return 0
if __name__=='__main__':sys.exit(main())
