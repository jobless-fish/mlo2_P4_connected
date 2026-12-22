import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from dashboard.storage import Registry, parse_table


class RegistryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.registry = Registry(self.temp.name)
        self.raw = b'id,score,prediction,version\nb1,0.9,ALERT,v3\nb2,0.1,NORMAL,v3\n'
        self.arguments = dict(
            part='api', kind='predictions', name='배치 5 판정', filename='../../test.csv', raw=self.raw,
            mapping={'block_id': 'id', 'anomaly_prob': 'score', 'is_anomaly': 'prediction', 'model_version': 'version'},
            bool_values={'is_anomaly': {'true': 'ALERT', 'false': 'NORMAL'}},
        )

    def tearDown(self):
        self.temp.cleanup()

    def test_persistent_original_mapping_and_normalized_records(self):
        identifier = self.registry.save(**self.arguments)
        registry = Registry(self.temp.name)
        metadata, records = registry.load(identifier)
        self.assertEqual(registry.list('model'), [])
        self.assertEqual(len(registry.list('api')), 1)
        self.assertEqual(metadata['row_count'], 2)
        self.assertEqual(metadata['original_name'], 'test.csv')
        self.assertEqual(json.loads(metadata['mapping']), self.arguments['mapping'])
        self.assertEqual(records[0]['anomaly_prob'], 0.9)
        self.assertIs(records[0]['is_anomaly'], True)
        self.assertIs(records[1]['is_anomaly'], False)
        path = Path(self.temp.name) / 'uploads' / metadata['file_key']
        self.assertTrue(path.resolve().is_relative_to(Path(self.temp.name).resolve()))
        self.assertEqual(path.read_bytes(), self.raw)

    def test_reject_wrong_kind_and_missing_or_duplicate_mapping(self):
        for changes in [
            {'part': 'model'},
            {'mapping': {'block_id': 'id'}},
            {'mapping': {'block_id': 'id', 'anomaly_prob': 'score', 'is_anomaly': 'score'}},
        ]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.registry.save(**(self.arguments | changes))
        self.assertEqual(self.registry.list('api'), [])
        self.assertEqual(list(self.registry.uploads.iterdir()), [])

    def test_reject_invalid_probability_boolean_and_empty_required_value(self):
        for raw in [
            self.raw.replace(b'0.9', b'1.2'),
            self.raw.replace(b'0.9', b'nan'),
            self.raw.replace(b'ALERT', b'UNKNOWN'),
            self.raw.replace(b'b1,', b','),
        ]:
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                self.registry.save(**(self.arguments | {'raw': raw}))

    def test_concurrent_registration_preserves_both_files(self):
        with ThreadPoolExecutor(max_workers=2) as executor:
            ids = list(executor.map(lambda _: self.registry.save(**self.arguments), range(2)))
        self.assertEqual(len(set(ids)), 2)
        self.assertEqual(len(self.registry.list('api')), 2)

    def test_csv_and_json_formats(self):
        columns, rows = parse_table('이름,메모\n모델,"줄1\n줄2"\n'.encode('utf-8-sig'), '.csv')
        self.assertEqual(columns, ['이름', '메모'])
        self.assertEqual(rows[0]['메모'], '줄1\n줄2')
        self.assertEqual(parse_table(b'[{"id":"b1","score":0.9}]', '.json')[1][0]['score'], 0.9)
        for raw, suffix in [(b'a,a\n1,2', '.csv'), (b'a,b\n1', '.csv'), (b'{"id":1}', '.json'), (b'[{"x":{}}]', '.json')]:
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                parse_table(raw, suffix)


if __name__ == '__main__':
    unittest.main()
