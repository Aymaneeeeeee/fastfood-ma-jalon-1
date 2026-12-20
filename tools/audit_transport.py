"""Reconcile a continuous producer's sent count with committed Bronze batches."""
import argparse
import json
import re
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument('--artifacts', default='artifacts')
args = parser.parse_args()
root = Path(args.artifacts)
log = (root/'producer.log').read_text(encoding='utf-8')
sent = re.findall(r'Terminé : (\d+) événements', log)
assert sent, 'Producer did not finish cleanly'
expected = int(sent[-1])
seen = set()
received = 0
last = None
for line in (root/'partie_5_progress.jsonl').read_text(encoding='utf-8').splitlines():
    row = json.loads(line)
    if row.get('query') != 'p5_bronze':
        continue
    key = (row.get('runId'), row['batchId'])
    if key not in seen:
        received += row['numInputRows']
        seen.add(key)
    last = row
assert expected > 0 and expected == received, (expected, received)
result = {'passed': True, 'produced_events': expected, 'bronze_input_events': received,
          'committed_batches': len(seen), 'last_sources': last['sources'],
          'scope': 'Kafka producer sent count equals inputs of successfully committed native Bronze file-sink batches. Business duplicates remain in Bronze.'}
(root/'transport_validation.json').write_text(json.dumps(result, indent=2), encoding='utf-8')
print(f'PASS: {expected} produced events reconciled with committed Bronze batches')
