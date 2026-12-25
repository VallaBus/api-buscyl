import importlib.util
import json
from pathlib import Path
import tempfile
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'feeds'))
spec = importlib.util.spec_from_file_location('audit', Path(__file__).resolve().parents[1] / 'feeds/audit-templates.py')
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


class TemplateAuditTest(unittest.TestCase):
    def test_discordance_quarantines_group(self):
        with tempfile.TemporaryDirectory() as directory:
            files = []
            for n, minute in enumerate(('10', '11')):
                date = f'2030-01-0{n+1}'
                data = dict(date=date, line=dict(iIdLinea='line'), stops=[
                    dict(iIdParada='a'), dict(iIdParada='b'), dict(iIdParada='c')],
                    trips=[dict(trip=dict(iIdLineaTrayecto='route', iIdPlantilla='template',
                        dtHora=date+'T10:00:00Z', dtHoraLlegada=date+'T10:20:00Z'),
                        shape=[dict(dLat=1,dLong=2)], arrivals=[
                            dict(iOrden=0,iIdParada='a',dtHora=date+'T10:00:00Z'),
                            dict(iOrden=1,iIdParada='b',dtHora=date+'T10:'+minute+':00Z'),
                            dict(iOrden=2,iIdParada='c',dtHora=date+'T10:20:00Z')])])
                file = Path(directory) / (date+'.json')
                file.write_text(json.dumps(data))
                files.append(file)
            result = audit.audit(files)
            self.assertEqual(result['disabledGroups'], 1)
            self.assertEqual(result['observations']['discordantTrips'], 1)
            self.assertEqual(result['hypotheticalArrivalQueries']['conservativeGroupPerDateWithExactFallback'], 2)
            self.assertFalse(result['productionReuseEnabled'])

    def test_naive_timestamp_is_rejected(self):
        with self.assertRaises(ValueError):
            audit.instant('2030-01-01T10:00:00')
        self.assertEqual(audit.micros(audit.instant('2030-01-01T11:00:00+01:00') -
                                      audit.instant('2030-01-01T10:00:00Z')), 0)
