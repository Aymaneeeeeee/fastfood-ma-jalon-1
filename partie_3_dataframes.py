from contextlib import redirect_stdout

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)

from common import ARTIFACTS, HISTORY, RESTAURANTS, SILVER, measure, save_metrics, session

ORDER_SCHEMA = StructType([
    StructField("order_id", StringType()), StructField("restaurant_id", StringType()),
    StructField("customer_id", StringType()), StructField("city", StringType()),
    StructField("status", StringType()), StructField("amount_mad", DoubleType()),
    StructField("items_count", IntegerType()), StructField("distance_km", DoubleType()),
    StructField("courier_id", StringType()), StructField("event_time", TimestampType()),
])
RESTAURANT_SCHEMA = StructType([
    StructField("restaurant_id", StringType()), StructField("name", StringType()),
    StructField("city", StringType()), StructField("category", StringType()),
    StructField("latitude", DoubleType()), StructField("longitude", DoubleType()),
])


def distance_band(distance_km):
    if distance_km is None:
        return None
    if distance_km < 2:
        return "court"
    return "moyen" if distance_km <= 5 else "long"


def main():
    spark = session("FastFood J1 - Partie 3 - DataFrames")
    sc = spark.sparkContext
    try:
        orders = spark.read.schema(ORDER_SCHEMA).json(HISTORY)
        restaurants = spark.read.schema(RESTAURANT_SCHEMA).json(RESTAURANTS)
        clean = orders.dropDuplicates(["order_id", "status"]).withColumn(
            "amount_cents", F.round(F.col("amount_mad") * 100).cast("long")
        )
        delivered = orders.filter(F.col("status") == "DELIVERED").dropDuplicates(["order_id", "status"])
        delivered = delivered.withColumn("amount_cents", F.round(F.col("amount_mad") * 100).cast("long"))
        delivered.createOrReplaceTempView("livrees")
        rows_df, timing_df = measure(sc, "P3 CA DataFrame", lambda: delivered.groupBy("city").agg(
            F.sum("amount_cents").alias("ca_centimes")
        ).collect())
        rows_sql, timing_sql = measure(sc, "P3 CA SQL", lambda: spark.sql(
            "SELECT city, SUM(amount_cents) AS ca_centimes FROM livrees GROUP BY city"
        ).collect())
        assert sorted(rows_df) == sorted(rows_sql)
        print("\nCA par ville (MAD), DataFrame = SQL")
        for city, cents in sorted(rows_df):
            print(f"{city} | {cents / 100:.2f}")

        reference = restaurants.select(
            "restaurant_id", "name", F.col("city").alias("restaurant_city"),
            "category", "latitude", "longitude",
        )
        joined = clean.join(F.broadcast(reference), "restaurant_id", "left")
        ARTIFACTS.mkdir(parents=True, exist_ok=True)
        print("\nEXPLAIN(TRUE) : jointure commandes / restaurants")
        joined.explain(True)
        with (ARTIFACTS / "partie_3_explain.txt").open("w", encoding="utf-8") as output:
            with redirect_stdout(output):
                joined.explain(True)
        sc.setJobGroup("P3-categorie", "P3 CA par ville et catégorie")
        category_rows = (
            joined.filter(F.col("status") == "DELIVERED")
            .withColumn("category", F.coalesce("category", F.lit("Non référencé")))
            .groupBy("city", "category").agg(F.sum("amount_cents").alias("ca_centimes"))
            .orderBy("city", "category").collect()
        )
        print("\nVille | Catégorie | CA (MAD)")
        for city, category, cents in category_rows:
            print(f"{city} | {category} | {cents / 100:.2f}")

        distance = F.col("distance_km")
        native_band = (
            F.when(distance.isNull(), F.lit(None).cast("string"))
            .when(distance < 2, "court")
            .when(distance <= 5, "moyen")
            .otherwise("long")
        )
        python_band = F.udf(distance_band, StringType())
        distances = clean.select("distance_km").cache()
        distances.count()
        def band_counts(expression):
            return distances.groupBy(expression.alias("band")).count().collect()

        band_counts(python_band("distance_km"))
        band_counts(native_band)
        udf_rows, timing_udf = measure(sc, "P3 distance UDF", lambda: band_counts(python_band("distance_km")))
        native_rows, timing_native = measure(sc, "P3 distance when", lambda: band_counts(native_band))
        udf_counts = {row.band: row["count"] for row in udf_rows}
        native_counts = {row.band: row["count"] for row in native_rows}
        assert udf_counts == native_counts
        assert distances.select(python_band("distance_km").eqNullSafe(native_band).alias("same")).filter(
            ~F.col("same")
        ).count() == 0
        distances.unpersist()

        sc.setJobGroup("P3-silver", "P3 écriture Parquet Silver par ville")
        joined.withColumn("distance_band", native_band).write.mode("overwrite").partitionBy("city").parquet(SILVER)
        silver = spark.read.parquet(SILVER)
        statuses = {row.status: row["count"] for row in silver.groupBy("status").count().collect()}
        assert sum(statuses.values()) == sum(native_counts.values())
        print(f"Silver relu : {statuses}")
        save_metrics("partie_3.json", {
            "applicationId": sc.applicationId,
            "ca_villes": {city: cents for city, cents in rows_df},
            "ca_categories": [row.asDict() for row in category_rows],
            "timing_df": timing_df, "timing_sql": timing_sql,
            "timing_udf": timing_udf, "timing_when": timing_native,
            "distances": native_counts, "silver_statuts": statuses,
        })
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
