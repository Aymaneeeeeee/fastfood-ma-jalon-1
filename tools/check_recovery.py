import json
from pathlib import Path

root = Path('artifacts')
before, after, replay = [json.loads((root/f'recovery_{name}.json').read_text()) for name in ('before', 'after', 'replay')]
assert after['rows'] > before['rows'], 'Backlog was not consumed'
assert after['rows'] == after['unique'], 'Duplicate business keys in Silver'
assert after == replay, 'Restart without new input changed durable results'
result = {'passed': True, 'before': before, 'after': after, 'replay': replay,
          'scope': 'Durable Silver counts/fingerprint after Kafka backlog and checkpoint restarts. Late events may be excluded by watermark policy.'}
(root/'recovery_validation.json').write_text(json.dumps(result, indent=2))
print('PASS: backlog consumed; no duplicates; unchanged fingerprint on replay')
