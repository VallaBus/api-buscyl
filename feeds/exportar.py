#!/usr/bin/env python3
"""Export a single-day snapshot to a GTFS ZIP."""
import argparse,csv,io,json,zipfile,datetime,unicodedata
from zoneinfo import ZoneInfo

def route_colors(value):
 """Convert the source's 24-bit RGB integer to GTFS colors."""
 if isinstance(value, bool) or not isinstance(value, int) or not -(2**31) <= value <= 0xFFFFFFFF:
  return '', ''
 rgb = value & 0xFFFFFF
 channels = [(rgb >> shift) & 255 for shift in (16, 8, 0)]
 def linear(channel):
  v = channel / 255
  return v / 12.92 if v <= 0.04045 else ((v + 0.055) / 1.055) ** 2.4
 luminance = sum(weight * linear(channel) for weight, channel in zip((0.2126, 0.7152, 0.0722), channels))
 text_color = '000000' if (luminance + 0.05) / 0.05 >= 1.05 / (luminance + 0.05) else 'FFFFFF'
 return f'{rgb:06X}', text_color

def agency_name(operator):
 # The official operator record may also carry a concession label in sName.
 # Prefer the actual operator's legal name; keep agency_id unchanged.
 for key in ('sOperator','sName','iIdOperator'):
  value=operator.get(key)
  if isinstance(value,str):
   value=' '.join(value.split())
   if value and not any(unicodedata.category(c).startswith('C') for c in value):return value
 raise ValueError('Missing agency name')

def service_seconds(instants, date, zone):
 """GTFS seconds of each instant on its service day.

 GTFS counts from noon minus 12 h. Trips crossing a clock change therefore use
 the offset at noon, which keeps their real duration; others keep local time.
 Keep in step with validateStatic in line-feed.mjs.
 """
 offsets=[t.astimezone(zone).utcoffset() for t in instants]
 if len(set(offsets))>1:
  offsets=[datetime.datetime.combine(date,datetime.time(12),zone).utcoffset()]*len(instants)
 midnight=datetime.datetime.combine(date,datetime.time(),datetime.timezone.utc)
 return [(t+offset-midnight)//datetime.timedelta(seconds=1) for t,offset in zip(instants,offsets)]

def tables(data):
 date=datetime.date.fromisoformat(data['date']); service=date.strftime('%Y%m%d'); files={}
 def table(name,cols,rows):
  b=io.StringIO(newline='');w=csv.writer(b,lineterminator='\n');w.writerow(cols);w.writerows(rows);files[name]=b.getvalue()
 zone=ZoneInfo('Europe/Madrid');line=data['line']; agency=data['operator']; stops=data['stops']; trips=data['trips'];
 if not trips:raise ValueError('No trips')
 stop_ids={s['iIdParada'] for s in stops}; trip_ids=set(); shape_ids=set(); shapes=[]; times=[]; rows=[]
 for x in trips:
  t=x['trip']; tid=t['iIdExpedicion']; rid=t['iIdLineaTrayecto']; shape=x['shape']; arrivals=x['arrivals']
  if tid in trip_ids or not shape or not arrivals:raise ValueError('duplicate or empty trip data')
  trip_ids.add(tid); last=-1
  ordered=sorted(arrivals,key=lambda a:a['iOrden'])
  instants=[datetime.datetime.fromisoformat(a['dtHora'].replace('Z','+00:00')).astimezone(datetime.timezone.utc) for a in ordered]
  for a,seconds in zip(ordered,service_seconds(instants,date,zone)):
   if a['iIdParada'] not in stop_ids:raise ValueError('unknown stop')
   if seconds<0 or seconds<last:raise ValueError('nonmonotonic or previous-day time')
   last=seconds;h,rem=divmod(seconds,3600);m,s=divmod(rem,60); clock=f'{h:02}:{m:02}:{s:02}';times.append([tid,clock,clock,a['iIdParada'],a['iOrden']+1])
  rows.append([line['iIdLinea'],service,tid,rid])
  if rid not in shape_ids:
   shapes.extend([[rid,p['dLat'],p['dLong'],n] for n,p in enumerate(shape,1)]);shape_ids.add(rid)
 table('agency.txt',['agency_id','agency_name','agency_url','agency_timezone'],[[agency['iIdOperator'],agency_name(agency),agency.get('sUrl') or 'https://www.jcyl.es','Europe/Madrid']])
 color, text_color = route_colors(line.get('iColor'))
 table('routes.txt',['route_id','agency_id','route_short_name','route_long_name','route_type','route_color','route_text_color'],[[line['iIdLinea'],agency['iIdOperator'],line['sCodigoPublico'],line['sDenominacion'],3,color,text_color]])
 table('stops.txt',['stop_id','stop_name','stop_lat','stop_lon'],[[s['iIdParada'],s['sDenominacion'],s['dLat'],s['dLong']] for s in stops])
 table('trips.txt',['route_id','service_id','trip_id','shape_id'],rows)
 table('stop_times.txt',['trip_id','arrival_time','departure_time','stop_id','stop_sequence'],times)
 table('shapes.txt',['shape_id','shape_pt_lat','shape_pt_lon','shape_pt_sequence'],shapes)
 table('calendar_dates.txt',['service_id','date','exception_type'],[[service,service,1]])
 return files, (len(trips),len(times),len(shapes))

def export(data,output):
 files, counts = tables(data)
 with zipfile.ZipFile(output,'w',zipfile.ZIP_DEFLATED) as z:
  for n,s in files.items():z.writestr(n,s)
 return counts
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('snapshot');p.add_argument('output');a=p.parse_args();print(export(json.load(open(a.snapshot)),a.output))
