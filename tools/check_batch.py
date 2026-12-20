"""Cross-check actual Spark outputs against the independent local oracle."""
import argparse
import json
from decimal import Decimal
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument('--artifacts', default='artifacts')
args = parser.parse_args()
root = Path(args.artifacts)
p1, p2, p3, p4 = [json.loads((root/f'partie_{n}.json').read_text(encoding='utf-8')) for n in range(1,5)]
reference = json.loads(Path('livraison/controle_reference.json').read_text(encoding='utf-8'))
assert p1['test_somme_1_a_100'] == 5050
rdd = {row['ville']: row['ca_centimes'] for row in p2['villes']}
assert rdd == p3['ca_villes'] == {city: row['ca_centimes'] for city,row in reference['villes'].items()}
assert sum(p3['silver_statuts'].values()) == reference['evenements_uniques']
assert p4['aggregateMessages_egal_groupBy']
assert p4['composantes']['sommets'] == p4['sommets']
restaurants = {json.loads(line)['restaurant_id'] for line in Path('restaurants.json').read_text(encoding='utf-8').splitlines()}
delivered = {}
for line in Path('livraison/orders_history.jsonl').read_text(encoding='utf-8').splitlines():
    event = json.loads(line)
    if event['status'] == 'DELIVERED': delivered[event['order_id']] = event
expected = sum(int(Decimal(str(e['amount_mad']))*100) for e in delivered.values() if e['restaurant_id'] in restaurants)
assert sum(r['ca_centimes'] for r in p4['ca_restaurants']) == expected
assert p4['commandes_orphelines'] == sum(e['restaurant_id'] not in restaurants for e in delivered.values())
(root/'batch_validation.json').write_text(json.dumps({'passed':True,'rdd_equals_dataframe_equals_reference':True,
    'silver_count_equals_reference':True,'graph_revenue_equals_known_deliveries':True},indent=2))
print('PASS: all four Spark parts match independent business totals')
