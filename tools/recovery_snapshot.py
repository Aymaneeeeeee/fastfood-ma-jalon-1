"""Record actual durable counts and deterministic fingerprints, not console counts."""
import argparse
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F
from common import session, save_metrics
from streaming_common import LAKE

ap = argparse.ArgumentParser()
ap.add_argument('--name', required=True)
args = ap.parse_args()
spark = session('FastFood - Recovery snapshot', delta=True, cores=2)
try:
    silver = spark.read.parquet(f'{LAKE}/silver/orders_clean')
    # Identity-based fingerprint independent of file ordering and partitioning.
    keys = silver.select('order_id', 'status', 'amount_cents').orderBy('order_id', 'status').collect()
    import hashlib
    fingerprint = hashlib.sha256('\n'.join(f'{r.order_id}|{r.status}|{r.amount_cents}' for r in keys).encode()).hexdigest()
    save_metrics(f'recovery_{args.name}.json', {'rows': len(keys),
        'unique': silver.select('order_id', 'status').distinct().count(),
        'fingerprint': fingerprint,
        'delivered_cents': silver.filter("status = 'DELIVERED'").agg(F.sum('amount_cents')).first()[0]})
    offsets = spark.read.text(f'{LAKE}/checkpoints/p6_silver/offsets/*').withColumn('file', F.input_file_name())
    save_metrics(f'checkpoint_offsets_{args.name}.json', [r.asDict() for r in offsets.collect()])
finally:
    spark.stop()
