import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from dashboard import analyze, cents, load_data, pipeline_status


class AnalyticsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.events, cls.restaurants = load_data()
        cls.result = analyze(cls.events, cls.restaurants)

    def test_reference_totals(self):
        reference = json.loads(Path('livraison/controle_reference.json').read_text(encoding='utf-8'))
        result = self.result
        self.assertEqual(result['events'], reference['evenements'])
        self.assertEqual(result['unique_events'], reference['evenements_uniques'])
        self.assertEqual(result['delivered'], reference['livraisons_uniques'])
        for city in result['cities']:
            self.assertEqual(city['revenue'], reference['villes'][city['city']]['ca_centimes'])
            self.assertEqual(city['orders'], reference['villes'][city['city']]['livrees'])

    def test_reconciliation(self):
        result = self.result
        for totals in (result['cities'], result['daily'], result['restaurants']):
            self.assertEqual(sum(r['revenue'] for r in totals), result['revenue'])
        self.assertEqual(sum(result['categories'].values()), result['revenue'])
        self.assertEqual(sum(result['statuses'].values()), result['unique_events'])

    def test_duplicates_and_orphans(self):
        event = dict(self.events[0], status='DELIVERED', restaurant_id='MISSING', amount_mad=1.005)
        result = analyze([event, event, dict(event, status='CREATED')], [])
        self.assertEqual((result['revenue'], result['delivered'], result['duplicates'], result['orphans']), (101, 1, 1, 1))
        self.assertEqual(result['restaurants'][0]['category'], 'Non référencé')

    def test_city_filter(self):
        result = analyze(self.events, self.restaurants, city='Rabat')
        self.assertEqual(len(result['cities']), 1)
        self.assertEqual(result['revenue'], 54262400)

    def test_dates_and_empty(self):
        date = self.events[0]['event_time'][:10]
        result = analyze(self.events, self.restaurants, start=date, end=date)
        self.assertTrue(all(r['date'] == date for r in result['daily']))
        for kwargs in ({'city': 'Unknown'}, {'start': '2099-01-01'}, {'start': '2099-01-01', 'end': '2000-01-01'}):
            result = analyze(self.events, self.restaurants, **kwargs)
            self.assertEqual((result['delivered'], result['revenue'], result['average']), (0, 0, 0))

    def test_rounding(self):
        self.assertEqual(cents('1.005'), 101)
        self.assertEqual(cents('0.29'), 29)

    def test_pipeline_empty_and_partial_progress(self):
        with TemporaryDirectory() as folder, patch('dashboard.ARTIFACTS', Path(folder)):
            self.assertEqual(pipeline_status()['queries'], [])
            progress = {'query': 'p6_silver', 'batchId': 3, 'numInputRows': 20,
                        'eventTime': {'watermark': '2026-11-09T12:00:00Z'},
                        'stateOperators': [{'numRowsDroppedByWatermark': 2}]}
            Path(folder, 'partie_6_progress.jsonl').write_text(json.dumps(progress)+'\n{"partial":', encoding='utf-8')
            result = pipeline_status()
            self.assertEqual(result['queries'][0]['rows'], 20)
            self.assertEqual(result['queries'][0]['dropped_late'], 2)


if __name__ == '__main__':
    unittest.main()
