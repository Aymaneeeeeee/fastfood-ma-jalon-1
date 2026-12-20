import json
import os
from pathlib import Path
from statistics import median
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark import SparkConf, SparkContext

HISTORY = os.environ.get("FASTFOOD_HISTORY", "s3a://lake/bronze/history/orders_history.jsonl")
SILVER = os.environ.get("FASTFOOD_SILVER", "s3a://lake/silver/orders_history/")
RESTAURANTS = str(Path(__file__).resolve().with_name("restaurants.json"))
ARTIFACTS = Path(os.environ.get("FASTFOOD_ARTIFACTS", "artifacts"))
NEEDED_JARS = ("/opt/deps/hadoop-aws.jar", "/opt/deps/aws-java-sdk-bundle.jar")


def session(name, graph=False, delta=False, cores=4):
    jars = (*NEEDED_JARS, "/opt/deps/graphframes.jar") if graph else NEEDED_JARS
    builder = (
        SparkSession.builder.appName(name)
        .master(os.environ.get("FASTFOOD_MASTER", "spark://spark-master:7077"))
        .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "jupyter"))
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.executor.memory", "1g")
        .config("spark.executor.cores", "2")
        .config("spark.cores.max", str(cores))
        .config("spark.scheduler.minRegisteredResourcesRatio", "1.0")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", os.environ.get("FASTFOOD_EVENT_LOG", "file:///spark-events"))
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "fastfood"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "fastfood-local-2026"))
    )
    if all(Path(jar).is_file() for jar in jars):
        # Retain --packages JARs (Kafka/Delta) as well as our S3/graph JARs.
        # Replacing spark.jars would leave Executors without connector classes.
        SparkContext._ensure_initialized()
        submitted = SparkConf().get('spark.jars', '')
        bundled = sorted(str(path) for path in Path('/opt/deps').glob('*.jar'))
        builder = builder.config("spark.jars", ",".join(filter(None, (submitted, *bundled))))
    if delta:
        builder = (builder.config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
                   .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
                   .config('spark.delta.logStore.s3a.impl', 'io.delta.storage.S3SingleDriverLogStore'))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def measure(sc, name, action, repeats=3):
    times = []
    for run in range(1, repeats + 1):
        sc.setJobGroup(f"{name}-{run}", f"{name} | passage {run}")
        start = perf_counter()
        try:
            result = action()
        finally:
            sc.setLocalProperty("spark.jobGroup.id", None)
            sc.setLocalProperty("spark.job.description", None)
        times.append(perf_counter() - start)
    timing = {"secondes": times, "mediane_s": median(times)}
    print(f"{name}: {[round(t, 3) for t in times]} s ; médiane = {median(times):.3f} s")
    return result, timing


def save_metrics(filename, results):
    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    (ARTIFACTS / filename).write_text(
        json.dumps(results, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
    )
