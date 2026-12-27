"""Resolve a deliberately selected set of public line identities via the local API."""
import datetime as dt
import json
import hashlib
import os
import uuid
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlparse
from urllib.request import build_opener, ProxyHandler, HTTPRedirectHandler
from local_source import identified

MAX_LINES = 5000
MAX_BYTES = 4 * 1024 * 1024
FILENAME = '.resolved-selection.json'


def canonical_id(value):
    if not isinstance(value, str) or str(uuid.UUID(value)) != value:
        raise ValueError('invalid_line_id')
    return value


def selection(env=os.environ):
    raw = env.get('LINE_SELECTION', '').strip()
    if not raw:
        return None
    if env.get('LINE_LIST_JSON', '').strip() or env.get('LINE_CATALOG_FILE', '').strip():
        raise ValueError('selection_conflicts_with_legacy_catalog')
    if raw == 'all':
        return 'all'
    value = json.loads(raw)
    if not isinstance(value, list) or len(value) > MAX_LINES:
        raise ValueError('invalid_line_selection')
    ids = sorted(canonical_id(x) for x in value)
    if len(set(ids)) != len(ids):
        raise ValueError('duplicate_line_selection')
    return ids


def selection_key(selected):
    return hashlib.sha256(json.dumps(selected,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()


def read_catalog(directory, selected):
    try:
        p = Path(directory) / FILENAME
        if p.stat().st_size > MAX_BYTES:
            return None
        doc = json.loads(p.read_text(encoding='utf8'))
        rows = doc['entries']
        if doc.get('version') != 1 or doc.get('selection') != selected or doc.get('selectionKey')!=selection_key(selected) or not isinstance(rows, list) or not 0 < len(rows) <= MAX_LINES:
            return None
        ids = sorted(canonical_id(e['lineId']) for e in rows)
        if len(set(ids)) != len(ids) or (selected != 'all' and ids != selected):
            return None
        if any(not isinstance(e.get('operatorId'),str) or not e['operatorId'].strip() or
               not isinstance(e.get('shortName'),str) or not e['shortName'].strip() for e in rows):
            return None
        if set(doc.get('receipts', {})) != {'lines','operators'}:
            return None
        for stamp in doc['receipts'].values():
            if dt.datetime.fromisoformat(stamp.replace('Z','+00:00')).tzinfo is None:
                return None
        return doc
    except (OSError,ValueError,TypeError,KeyError,AttributeError):
        return None


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def local_get(base, name):
    """No direct origin connection; all attempts pass through the service ledger."""
    u=urlparse(base)
    if u.scheme!='http' or u.hostname not in ('127.0.0.1','localhost','::1') or u.username or u.password:
        raise ValueError('selection_requires_local_cache')
    try:
        with build_opener(ProxyHandler({}),NoRedirect()).open(identified(base.rstrip('/')+'/'+name), timeout=30) as r:
            raw = r.read(MAX_BYTES+1)
            if len(raw)>MAX_BYTES:
                raise ValueError('selection_response_too_large')
            result=json.loads(raw)
    except HTTPError as error:
        error.close()
        raise
    if not isinstance(result,dict):
        raise ValueError('invalid_source_envelope')
    return result


def checked_response(result, now):
    if not isinstance(result,dict) or not isinstance(result.get('data'),list):
        raise ValueError('invalid_source_response')
    meta=result.get('meta',{})
    stamp=meta.get('receivedAt')
    if meta.get('cache') not in ('fresh','refreshed') or not isinstance(stamp,str):
        raise ValueError('missing_source_receipt')
    at=dt.datetime.fromisoformat(stamp.replace('Z','+00:00'))
    if at.tzinfo is None or not 0 <= (now-at).total_seconds() <= 3600:
        raise ValueError('invalid_source_receipt')
    return result['data'], stamp


def resolve(directory, selected, base, *, fetch=local_get, now=None):
    """At most one local lines read and one operator read; propagate failures."""
    if selected == [] or selected is None:
        raise ValueError('no_line_selection')
    clock = (lambda:now) if now is not None else (lambda:dt.datetime.now(dt.timezone.utc))
    result=fetch(base,'lines');lines,line_at=checked_response(result,clock())
    result=fetch(base,'operators');operators,operator_at=checked_response(result,clock())
    now=clock()
    if not 0<len(lines)<=MAX_LINES or not 0<len(operators)<=MAX_LINES:
        raise ValueError('catalogue_size_invalid')
    opids=set()
    for op in operators:
        oid=op.get('iIdOperator')
        if not isinstance(oid,str) or not oid.strip() or oid in opids:
            raise ValueError('invalid_operator_catalogue')
        opids.add(oid)
    byid={}
    for line in lines:
        lid=canonical_id(line['iIdLinea'])
        oid, code=line.get('iIdFlota'), line.get('sCodigoPublico')
        if lid in byid or oid not in opids or not isinstance(code,str) or not code.strip():
            raise ValueError('invalid_line_catalogue')
        # Multiple competing operator identifiers are not silently reduced.
        if line.get('ltIdOperador') not in (None,[],[oid]):
            raise ValueError('ambiguous_line_operator')
        byid[lid]={'lineId':lid,'operatorId':oid,'shortName':code}
    ids=sorted(byid) if selected=='all' else selected
    if not all(lid in byid for lid in ids):
        raise ValueError('selected_line_missing')
    old=read_catalog(directory,selected)
    if selected=='all' and old and not {x['lineId'] for x in old['entries']} <= set(ids):
        raise ValueError('catalogue_shrank_unverified')
    doc={'version':1,'selection':selected,'selectionKey':selection_key(selected),'entries':[byid[lid] for lid in ids],
         'receipts':{'lines':line_at,'operators':operator_at},'resolvedAt':now.isoformat()}
    data=json.dumps(doc,separators=(',',':'),ensure_ascii=False)
    if len(data.encode())>MAX_BYTES:
        raise ValueError('resolved_catalogue_too_large')
    p=Path(directory)/FILENAME
    temp=p.with_suffix('.tmp')
    with temp.open('w',encoding='utf8') as f:
        f.write(data);f.flush();os.fsync(f.fileno())
    os.replace(temp,p)
    fd=os.open(str(p.parent),os.O_RDONLY)
    try:os.fsync(fd)
    finally:os.close(fd)
    return doc
