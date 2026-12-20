"""Kafka -> console + lossless Bronze; city/status counts and late-data evidence."""
import argparse
from pyspark.sql import functions as F
from common import session
from streaming_common import LAKE, kafka_source, parse_orders, valid_orders, writer, monitor


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--seconds', type=int, default=0, help='0: run until interrupted')
    args = ap.parse_args()
    spark = session('FastFood - Partie 5 - Kafka streaming', cores=2)
    queries = []
    try:
        raw = kafka_source(spark)
        orders = valid_orders(parse_orders(raw))
        queries.append(writer(raw.selectExpr('CAST(value AS STRING) AS value', 'topic', 'partition', 'offset', 'timestamp'),
                              'p5_raw_console', 'console').start())
        # Text sink writes the exact Kafka value, one JSON value per line.
        queries.append(writer(raw.selectExpr('CAST(value AS STRING) AS value'),
                              'p5_bronze', 'text', f'{LAKE}/bronze/orders_raw').start())
        queries.append(writer(orders.groupBy('city', 'status').count(), 'p5_city_status', 'console', mode='complete').start())
        late = (orders.withWatermark('event_time', '10 minutes')
                .groupBy(F.window('event_time', '10 minutes'), 'city').count())
        queries.append(writer(late, 'p5_watermark', 'console').start())
        monitor(spark, queries, args.seconds, 'partie_5_progress.jsonl')
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == '__main__':
    main()
