"""Bounded dedup -> Silver -> independent windows -> transactional Delta Gold."""
import argparse
from common import session, save_metrics
from streaming_common import (LAKE, kafka_source, parse_orders, clean_orders, enrich_orders,
                              restaurants, writer, tumbling, sliding, sessions, monitor)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--seconds', type=int, default=0)
    ap.add_argument('--inspect', action='store_true', help='Batch-read Gold and DESCRIBE HISTORY only')
    args = ap.parse_args()
    spark = session('FastFood - Partie 6 - Production', delta=True)
    queries = []
    silver_path = f'{LAKE}/silver/orders_clean'
    gold_path = f'{LAKE}/gold/kpi_city_10min'
    try:
        if not args.inspect:
            fs_path = spark._jvm.org.apache.hadoop.fs.Path(silver_path)
            fs_path.getFileSystem(spark._jsc.hadoopConfiguration()).mkdirs(fs_path)
            clean = enrich_orders(clean_orders(parse_orders(kafka_source(spark))), restaurants(spark))
            queries.append(writer(clean, 'p6_silver', 'parquet', silver_path).partitionBy('city', 'date').start())
            # Separate query boundary: do not chain dedup and windowed stateful
            # operators in one query, which can silently discard valid outputs.
            silver = spark.readStream.schema(clean.schema).option('basePath', silver_path).parquet(silver_path)
            queries.append(writer(tumbling(silver), 'p6_gold', 'delta', gold_path).start())
            queries.append(writer(sliding(silver), 'p6_sliding', 'parquet', f'{LAKE}/gold/cancellation_sliding').start())
            queries.append(writer(sessions(silver), 'p6_sessions', 'parquet', f'{LAKE}/gold/courier_sessions').start())
            monitor(spark, queries, args.seconds, 'partie_6_progress.jsonl')
        from delta.tables import DeltaTable
        if DeltaTable.isDeltaTable(spark, gold_path):
            gold = spark.read.format('delta').load(gold_path)
            gold.orderBy('window_start', 'city').show(40, truncate=False)
            history = spark.sql(f'DESCRIBE HISTORY delta.`{gold_path}`')
            history.show(truncate=False)
            save_metrics('partie_6.json', {'gold': [r.asDict() for r in gold.orderBy('window_start', 'city').collect()],
                                         'history': [r.asDict() for r in history.collect()]})
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == '__main__':
    main()
