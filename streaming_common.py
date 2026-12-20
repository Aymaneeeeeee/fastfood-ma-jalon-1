"""Shared streaming transformations, also exercised by integration tests."""
import json
import os
import time
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StructType
from partie_3_dataframes import ORDER_SCHEMA, RESTAURANT_SCHEMA
from common import ARTIFACTS, RESTAURANTS

LAKE = os.environ.get('FASTFOOD_LAKE', 's3a://lake').rstrip('/')
BOOTSTRAP = os.environ.get('FASTFOOD_KAFKA', 'kafka:9092')


def kafka_source(spark):
    # Each query gets its own automatically generated consumer group. Offsets are
    # committed in Spark checkpoints, not Kafka consumer group commits.
    return (spark.readStream.format('kafka')
            .option('kafka.bootstrap.servers', BOOTSTRAP)
            .option('subscribe', os.environ.get('FASTFOOD_TOPIC', 'orders'))
            .option('startingOffsets', 'earliest')
            .option('failOnDataLoss', 'true')
            .option('maxOffsetsPerTrigger', '5000').load())


def parse_orders(raw):
    return raw.select(F.from_json(F.col('value').cast('string'), ORDER_SCHEMA).alias('order')).select('order.*')


def valid_orders(orders):
    return orders.filter(
        F.col('order_id').isNotNull() & F.col('restaurant_id').isNotNull()
        & F.col('city').isin('Casablanca', 'Rabat', 'Marrakech', 'Tanger')
        & F.col('status').isin('CREATED', 'PICKED_UP', 'DELIVERED', 'CANCELLED')
        & F.col('event_time').isNotNull() & F.col('amount_mad').isNotNull()
        & ~F.isnan('amount_mad') & (F.col('amount_mad') >= 0)
        & (F.col('amount_mad') < 1000000))


def clean_orders(orders):
    # Spark 3.5 API bounds the dedup state even though event_time is not part
    # of the business key. Plain dropDuplicates(order_id,status) cannot do that.
    return (valid_orders(orders).withWatermark('event_time', '10 minutes')
            .dropDuplicatesWithinWatermark(['order_id', 'status'])
            .withColumn('amount_cents', F.round(F.col('amount_mad') * 100).cast('long')))


def enrich_orders(orders, restaurants):
    reference = restaurants.select('restaurant_id', 'name', F.col('city').alias('restaurant_city'),
                                   'category', 'latitude', 'longitude')
    distance = F.col('distance_km')
    return (orders.join(F.broadcast(reference), 'restaurant_id', 'left')
            .withColumn('distance_band', F.when(distance.isNull(), F.lit(None).cast('string'))
                        .when(distance < 2, 'court').when(distance <= 5, 'moyen').otherwise('long'))
            .withColumn('date', F.to_date('event_time')))


def tumbling(orders):
    return (orders.withWatermark('event_time', '10 minutes')
            .groupBy(F.window('event_time', '10 minutes'), 'city').agg(
                F.sum(F.when(F.col('status') == 'CREATED', 1).otherwise(0)).alias('commandes'),
                F.sum(F.when(F.col('status') == 'DELIVERED', 1).otherwise(0)).alias('livrees'),
                F.sum(F.when(F.col('status') == 'DELIVERED', F.col('amount_cents')).otherwise(0)).alias('ca_centimes'))
            .select('city', F.col('window.start').alias('window_start'),
                    F.col('window.end').alias('window_end'), 'commandes', 'livrees', 'ca_centimes'))


def sliding(orders):
    # Denominator: terminal events only, so each completed order contributes once.
    return (orders.withWatermark('event_time', '10 minutes')
            .groupBy(F.window('event_time', '10 minutes', '5 minutes'), 'city')
            .agg(F.sum(F.when(F.col('status').isin('DELIVERED', 'CANCELLED'), 1).otherwise(0)).alias('terminees'),
                 F.sum(F.when(F.col('status') == 'CANCELLED', 1).otherwise(0)).alias('annulees'))
            .filter(F.col('terminees') > 0)
            .withColumn('taux_annulation', F.col('annulees') / F.col('terminees')))


def sessions(orders):
    return (orders.withWatermark('event_time', '10 minutes').filter(F.col('courier_id').isNotNull())
            .groupBy(F.session_window('event_time', '5 minutes').alias('session'), 'courier_id')
            .agg(F.count('*').alias('evenements'))
            .withColumn('duree_secondes', F.col('session.end').cast('long') - F.col('session.start').cast('long')))


def writer(frame, name, fmt, path=None, mode='append', trigger='5 seconds'):
    output = (frame.writeStream.queryName(name).format(fmt).outputMode(mode)
              .option('checkpointLocation', f'{LAKE}/checkpoints/{name}')
              .trigger(processingTime=trigger))
    if path:
        output = output.option('path', path)
    if fmt == 'console':
        output = output.option('truncate', 'false').option('numRows', 30)
    return output


def monitor(spark, queries, seconds, filename):
    """Persist actual per-batch offsets, watermarks and dropped-late counters."""
    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    path = ARTIFACTS / filename
    seen = set()
    deadline = time.monotonic() + seconds if seconds else float('inf')
    try:
        with path.open('a', encoding='utf-8') as out:
            while time.monotonic() < deadline:
                for query in queries:
                    if query.exception():
                        raise query.exception()
                    for progress in query.recentProgress:
                        key = (str(query.runId), progress['batchId'])
                        if key not in seen:
                            out.write(json.dumps({'query': query.name, **progress}, default=str) + '\n')
                            out.flush()
                            seen.add(key)
                time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        for query in queries:
            query.stop()


def restaurants(spark):
    return spark.read.schema(RESTAURANT_SCHEMA).json(RESTAURANTS)


def silver_stream(spark, path, enriched_schema):
    # FileStreamSource must use the physical relation's column order: partition
    # columns are appended after data columns by the Parquet writer/reader.
    # Reusing a logical joined schema with city in the middle can misalign
    # UnsafeRows in Spark 3.5 and corrupt downstream generated projections.
    partition_columns = ('city', 'date')
    schema = StructType([field for field in enriched_schema if field.name not in partition_columns]
                        + [enriched_schema[name] for name in partition_columns])
    return spark.readStream.schema(schema).option('basePath', path).parquet(path)
