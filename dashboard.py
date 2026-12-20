"""Local, read-only analytics application. Run: python dashboard.py."""
import argparse
import csv
import io
import json
import os
from collections import Counter, defaultdict
from decimal import Decimal, ROUND_HALF_UP
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parent
HISTORY = Path(os.environ.get('FASTFOOD_DASHBOARD_HISTORY', ROOT / 'livraison/orders_history.jsonl'))
ARTIFACTS = Path(os.environ.get('FASTFOOD_ARTIFACTS', ROOT / 'artifacts'))


def pipeline_status():
    result = {'queries': [], 'gold': [], 'history': [], 'graph': None,
              'source': 'Métriques réelles enregistrées par les scripts Spark'}
    def evidence_path(name):
        current = ARTIFACTS / name
        if not current.exists() and ARTIFACTS == ROOT / 'artifacts':
            for folder in ('cluster', 'batch'):
                snapshot = ROOT / 'docs' / 'evidence' / folder / name
                if snapshot.exists():
                    return snapshot
        return current
    for name in ('partie_5_progress.jsonl', 'partie_6_progress.jsonl'):
        path = evidence_path(name)
        if path.exists():
            latest = {}
            for line in path.read_text(encoding='utf-8').splitlines():
                try:
                    row = json.loads(line)
                    latest[row['query']] = row
                except (ValueError, KeyError):
                    continue  # A concurrently written last line can be incomplete.
            for query, row in latest.items():
                result['queries'].append({'name': query, 'batch': row.get('batchId'),
                    'timestamp': row.get('timestamp'), 'rows': row.get('numInputRows', 0),
                    'rate': row.get('inputRowsPerSecond', 0), 'watermark': row.get('eventTime', {}).get('watermark'),
                    'dropped_late': sum(x.get('numRowsDroppedByWatermark', 0) for x in row.get('stateOperators', [])),
                    'sources': [{k: s.get(k) for k in ('description', 'startOffset', 'endOffset')} for s in row.get('sources', [])]})
    for filename, fields in [('partie_6.json', ('gold', 'history')), ('partie_4.json', ())]:
        path = evidence_path(filename)
        if path.exists():
            try:
                value = json.loads(path.read_text(encoding='utf-8'))
                if fields:
                    for key in fields:
                        result[key] = value.get(key, [])
                else:
                    result['graph'] = value
            except ValueError:
                pass
    return result


def cents(value):
    return int((Decimal(str(value)) * 100).quantize(Decimal('1'), rounding=ROUND_HALF_UP))


@lru_cache(maxsize=1)
def load_data():
    with HISTORY.open(encoding='utf-8') as source:
        events = [json.loads(line) for line in source if line.strip()]
    restaurants = [json.loads(line) for line in (ROOT / 'restaurants.json').read_text(encoding='utf-8').splitlines() if line.strip()]
    return events, restaurants


def analyze(events, restaurants, city='', start='', end=''):
    selected = [e for e in events if (not city or e['city'] == city)
                and (not start or e['event_time'][:10] >= start)
                and (not end or e['event_time'][:10] <= end)]
    unique = {(e['order_id'], e['status']): e for e in selected}
    delivered = {e['order_id']: e for e in unique.values() if e['status'] == 'DELIVERED'}
    reference = {r['restaurant_id']: r for r in restaurants}
    cities, daily, categories, ranking = {}, defaultdict(int), defaultdict(int), {}
    for e in delivered.values():
        amount = cents(e['amount_mad'])
        c = cities.setdefault(e['city'], {'city': e['city'], 'revenue': 0, 'orders': 0})
        c['revenue'] += amount
        c['orders'] += 1
        daily[e['event_time'][:10]] += amount
        r = reference.get(e['restaurant_id'], {})
        categories[r.get('category', 'Non référencé')] += amount
        row = ranking.setdefault(e['restaurant_id'], {'id': e['restaurant_id'], 'name': r.get('name', 'Restaurant non référencé'), 'city': e['city'], 'category': r.get('category', 'Non référencé'), 'revenue': 0, 'orders': 0, 'customers': set()})
        row['revenue'] += amount
        row['orders'] += 1
        row['customers'].add(e['customer_id'])
    for row in ranking.values():
        row['customers'] = len(row['customers'])
    revenue = sum(cents(e['amount_mad']) for e in delivered.values())
    return {'source': 'Historique simulé · calcul Python local', 'events': len(selected), 'unique_events': len(unique),
            'duplicates': len(selected) - len(unique), 'delivered': len(delivered), 'revenue': revenue,
            'average': revenue / len(delivered) if delivered else 0,
            'orphans': sum(e['restaurant_id'] not in reference for e in delivered.values()),
            'statuses': dict(Counter(e['status'] for e in unique.values())),
            'cities': sorted(cities.values(), key=lambda r: -r['revenue']),
            'daily': [{'date': d, 'revenue': v} for d, v in sorted(daily.items())],
            'categories': dict(sorted(categories.items(), key=lambda x: -x[1])),
            'restaurants': sorted(ranking.values(), key=lambda r: (-r['revenue'], r['id'])),
            'available_cities': sorted({r['city'] for r in restaurants}),
            'dates': sorted({e['event_time'][:10] for e in events})}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlparse(self.path)
        if url.path == '/api/pipeline':
            self.respond(200, json.dumps(pipeline_status(), default=str).encode(), 'application/json; charset=utf-8')
        elif url.path in ('/api/analytics', '/api/export'):
            query = parse_qs(url.query)
            try:
                result = analyze(*load_data(), **{k: query.get(k, [''])[0] for k in ('city', 'start', 'end')})
            except (OSError, ValueError, KeyError):
                self.respond(503, b'{"error":"Historique indisponible ou invalide"}', 'application/json')
                return
            if url.path.endswith('export'):
                output = io.StringIO(newline='')
                writer = csv.DictWriter(output, fieldnames=['id', 'name', 'city', 'category', 'revenue', 'orders', 'customers'])
                writer.writeheader()
                writer.writerows(result['restaurants'])
                self.respond(200, ('\ufeff' + output.getvalue()).encode('utf-8'), 'text/csv; charset=utf-8', True)
            else:
                self.respond(200, json.dumps(result, ensure_ascii=False).encode(), 'application/json; charset=utf-8')
        elif url.path in ('/', '/app.js', '/pipeline.js', '/style.css'):
            name = 'index.html' if url.path == '/' else url.path[1:]
            content_type = {'index.html': 'text/html', 'app.js': 'text/javascript', 'pipeline.js': 'text/javascript', 'style.css': 'text/css'}[name]
            self.respond(200, (ROOT / 'web' / name).read_bytes(), content_type + '; charset=utf-8')
        elif url.path == '/health':
            self.respond(200, b'{"status":"ok"}', 'application/json')
        else:
            self.respond(404, b'Not found', 'text/plain')

    def respond(self, status, body, content_type, attachment=False):
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('X-Content-Type-Options', 'nosniff')
        if attachment:
            self.send_header('Content-Disposition', 'attachment; filename="restaurants_centimes_MAD.csv"')
        self.end_headers()
        self.wfile.write(body)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, default=8000)
    args = parser.parse_args()
    print(f'FastFood.ma : http://127.0.0.1:{args.port}', flush=True)
    ThreadingHTTPServer(('127.0.0.1', args.port), Handler).serve_forever()
