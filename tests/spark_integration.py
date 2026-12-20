"""Real Spark file-stream integration: run on Linux/Java17/Python3.11.

Uses the production transformations, actual Parquet/checkpoints and Delta.
No Kafka/MinIO claims are inferred from this test.
"""
import json
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F
from partie_3_dataframes import ORDER_SCHEMA, RESTAURANT_SCHEMA
from streaming_common import clean_orders, enrich_orders, tumbling, sliding, sessions, silver_stream


def event(order, status, minute, amount=100, courier='L-CAS-01'):
    return {'order_id': order, 'restaurant_id': 'R-001', 'customer_id': 'C-001',
            'city': 'Casablanca', 'status': status, 'amount_mad': float(amount), 'items_count': 1,
            'distance_km': 2.0, 'courier_id': courier, 'event_time': f'2026-11-09T12:{minute}:00Z'}


def main():
    builder = (SparkSession.builder.master('local[2]').appName('FastFood integration')
               .config('spark.sql.shuffle.partitions', '2').config('spark.ui.enabled', 'false')
               .config('spark.sql.session.timeZone', 'UTC')
               .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
               .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog'))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    results = {}
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        incoming = root/'incoming'
        incoming.mkdir()
        silver_path, checkpoint = str(root/'silver'), str(root/'checkpoint')
        refs = spark.createDataFrame([('R-001', 'Test restaurant', 'Casablanca', 'pizza', 33.5, -7.5)], RESTAURANT_SCHEMA)

        def start():
            orders = spark.readStream.schema(ORDER_SCHEMA).json(str(incoming))
            return (enrich_orders(clean_orders(orders), refs).writeStream.format('parquet')
                    .option('path', silver_path).option('checkpointLocation', checkpoint)
                    .partitionBy('city', 'date').start())

        def batch(number, rows):
            (incoming/f'{number:03}.json').write_text('\n'.join(json.dumps(r) for r in rows), encoding='utf-8')

        delivered = event('A', 'DELIVERED', '01')
        batch(1, [event('A', 'CREATED', '00'), delivered, delivered,
                  event('B', 'CANCELLED', '02'), event('INVALID', 'WRONG', '02')])
        query = start()
        try:
            query.processAllAvailable()
            assert spark.read.parquet(silver_path).count() == 3
            query.stop()
            # Simulate a crash/restart with duplicate re-delivery and one new event.
            batch(2, [delivered, event('C', 'DELIVERED', '03', 50)])
            query = start()
            query.processAllAvailable()
            silver = spark.read.parquet(silver_path)
            assert silver.count() == 4
            assert silver.filter("status = 'DELIVERED'").agg(F.sum('amount_cents')).first()[0] == 15000
            results['checkpoint_restart_no_duplicates'] = True
            # Advance event time and let the watermark propagate before injecting late data.
            batch(3, [event('ADVANCE', 'CREATED', '35')])
            query.processAllAvailable()
            batch(4, [event('LATE', 'DELIVERED', '20')])
            query.processAllAvailable()
            assert spark.read.parquet(silver_path).filter("order_id = 'LATE'").count() == 0
            results['late_event_dropped_after_watermark'] = True
            late_progress = next(p for p in query.recentProgress
                                 if any(s.get('numRowsDroppedByWatermark', 0) > 0 for s in p.get('stateOperators', [])))
            results['late_event_example'] = {
                'event_time': '2026-11-09T12:20:00Z',
                'max_event_time': '2026-11-09T12:35:00Z',
                'lateness_minutes': 15,
                'observed_watermark': late_progress['eventTime']['watermark'],
                'dropped_rows': sum(s.get('numRowsDroppedByWatermark', 0) for s in late_progress['stateOperators'])}
            results['progress'] = query.recentProgress
        finally:
            query.stop()

        # Reuse a real committed Silver schema; separate source/query per aggregate.
        logical_schema = enrich_orders(clean_orders(spark.readStream.schema(ORDER_SCHEMA).json(str(incoming))), refs).schema
        silver = silver_stream(spark, silver_path, logical_schema)
        outputs = [('tumbling', tumbling(silver)), ('sliding', sliding(silver)), ('sessions', sessions(silver))]
        for name, frame in outputs:
            dest = str(root/name)
            query = (frame.writeStream.format('delta').outputMode('append')
                     .option('path', dest).option('checkpointLocation', str(root/(name+'-cp'))).start())
            try:
                query.processAllAvailable()
                actual = spark.read.format('delta').load(dest)
                assert actual.count() > 0, name
                if name == 'tumbling':
                    row = actual.filter("city = 'Casablanca' AND window_start = TIMESTAMP '2026-11-09 12:00:00'").first()
                    assert row['ca_centimes'] == 15000 and row['livrees'] == 2 and row['commandes'] == 1
                    from delta.tables import DeltaTable
                    assert DeltaTable.forPath(spark, dest).history().count() > 0
                elif name == 'sliding':
                    row = actual.filter("window.start = TIMESTAMP '2026-11-09 12:00:00'").first()
                    assert row['annulees'] == 1 and row['terminees'] == 3
                    assert abs(row['taux_annulation'] - 1/3) < 1e-9
                else:
                    assert actual.first()['duree_secondes'] == 480
                results[name] = True
            finally:
                query.stop()
        results['silver_enrichment'] = True
    spark.stop()
    Path('docs/spark-integration-results.json').write_text(json.dumps(results, default=str, indent=2), encoding='utf-8')
    print('PASS: Spark dedup, enrichment, late data, restart, three windows, Delta history')


if __name__ == '__main__':
    main()
