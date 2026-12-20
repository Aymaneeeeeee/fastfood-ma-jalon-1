import json
from pathlib import Path

root = Path('artifacts')
before, after, replay = [json.loads((root/f'recovery_{name}.json').read_text()) for name in ('before', 'after', 'replay')]
assert after['rows'] > before['rows'], 'Backlog was not consumed'
assert after['rows'] == after['unique'], 'Duplicate business keys in Silver'
assert after == replay, 'Restart without new input changed durable results'
gold = json.loads((root/'partie_6.json').read_text(encoding='utf-8'))
assert gold['gold'] and gold['history'], 'Gold data or Delta history is missing'
keys = [(row['city'], row['window_start']) for row in gold['gold']]
assert len(keys) == len(set(keys)), 'Duplicate Gold window keys'
assert sum(row['ca_centimes'] for row in gold['gold']) > 0, 'Gold contains no revenue'
result = {'passed': True, 'before': before, 'after': after, 'replay': replay,
          'gold_windows': len(keys), 'gold_unique_keys': True, 'delta_versions': len(gold['history']),
          'scope': 'Durable Silver counts/fingerprint after Kafka backlog and checkpoint restarts. Late events may be excluded by watermark policy.'}
(root/'recovery_validation.json').write_text(json.dumps(result, indent=2))
print('PASS: backlog consumed; no duplicates; unchanged fingerprint on replay')
