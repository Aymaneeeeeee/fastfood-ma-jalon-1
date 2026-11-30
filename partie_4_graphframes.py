from pathlib import Path
from uuid import uuid4

from graphframes import GraphFrame
from graphframes.lib import AggregateMessages as AM
from pyspark.sql import functions as F

from common import RESTAURANTS, SILVER, save_metrics, session
from partie_3_dataframes import RESTAURANT_SCHEMA


def display(title, frame):
    print(f"\n{title}")
    frame.show(truncate=False)
    return [row.asDict(recursive=True) for row in frame.collect()]


def main():
    spark = session("FastFood J1 - Partie 4 - GraphFrames", graph=True)
    sc = spark.sparkContext
    try:
        checkpoint = Path("/spark-checkpoints") / f"partie-4-{uuid4().hex}"
        checkpoint.mkdir(parents=True, exist_ok=True)
        sc.setCheckpointDir(checkpoint.as_uri())
        delivered = spark.read.parquet(SILVER).filter(F.col("status") == "DELIVERED")
        restaurants = spark.read.schema(RESTAURANT_SCHEMA).json(RESTAURANTS)
        restaurant_vertices = restaurants.select(
            F.col("restaurant_id").alias("id"), F.lit("restaurant").alias("type"),
            "name", "city", "category",
        )
        client_vertices = delivered.select(
            F.col("customer_id").alias("id")
        ).distinct().withColumn("type", F.lit("client"))
        vertices = client_vertices.unionByName(restaurant_vertices, allowMissingColumns=True).cache()
        matched = delivered.filter(F.col("category").isNotNull())
        orphan_count = delivered.filter(F.col("category").isNull()).count()
        edges = matched.groupBy(
            F.col("customer_id").alias("src"), F.col("restaurant_id").alias("dst")
        ).agg(
            F.count("*").alias("commandes"), F.sum("amount_cents").alias("montant_centimes"),
        ).cache()
        graph = GraphFrame(vertices, edges)
        n_vertices, n_edges = vertices.count(), edges.count()
        print(f"Sommets : {n_vertices} | Arêtes : {n_edges} | Commandes orphelines écartées : {orphan_count}")
        rest_labels = restaurant_vertices.select("id", "name", "city")
        in_degrees = graph.inDegrees.join(rest_labels, "id").select("id", "inDegree", "name", "city")
        top_in = display("Top 10 des restaurants par nombre de clients distincts", in_degrees.orderBy(
            F.desc("inDegree"), "id"
        ).limit(10))
        top_out = display("Top 10 des clients par nombre de restaurants distincts", graph.outDegrees.orderBy(
            F.desc("outDegree"), "id"
        ).limit(10))

        ranks = graph.pageRank(resetProbability=0.15, maxIter=10).vertices
        top_rank = display("Top 10 PageRank des restaurants (resetProbability=0.15, maxIter=10)", ranks.filter(
            F.col("type") == "restaurant"
        ).select("id", F.round("pagerank", 8).alias("pagerank"), "name", "city").orderBy(
            F.desc("pagerank"), "id"
        ).limit(10))
        # Le moteur GraphX évite la croissance du plan SQL de la variante itérative.
        components = graph.connectedComponents(algorithm="graphx").groupBy("component").count().agg(
            F.count("*").alias("composantes"), F.max("count").alias("plus_grande"),
            F.sum("count").alias("sommets"),
        ).first().asDict()
        assert components["sommets"] == n_vertices
        print(f"Composantes connexes : {components['composantes']} | Plus grande : {components['plus_grande']} sommets")

        motifs = graph.find("(c)-[e1]->(r1); (c)-[e2]->(r2)").filter(
            (F.col("r1.id") < F.col("r2.id")) & (F.col("r1.category") == F.col("r2.category"))
        ).select(
            F.col("c.id").alias("client"), F.col("r1.id").alias("restaurant_1"),
            F.col("r2.id").alias("restaurant_2"), F.col("r1.category").alias("category"),
            F.col("r1.city").alias("city"),
        ).cache()
        examples = display("Exemples de motifs de même catégorie", motifs.orderBy(
            "client", "restaurant_1", "restaurant_2"
        ).limit(5))
        recommendation = []
        if examples:
            client = examples[0]["client"]
            visited = edges.filter(F.col("src") == client).select(F.col("dst").alias("id"))
            eligible = motifs.filter(F.col("client") == client).select("category", "city").distinct()
            recommendation = display(
                f"Recommandation pour {client} : même ville et catégorie, restaurant non visité",
                restaurant_vertices.join(eligible, ["category", "city"])
                .join(visited, "id", "left_anti")
                .join(graph.inDegrees, "id").select("id", "category", "city", "inDegree", "name")
                .orderBy(F.desc("inDegree"), "id").limit(1),
            )

        messages = graph.aggregateMessages(
            F.sum(AM.msg).alias("ca_centimes"), sendToDst=AM.edge["montant_centimes"]
        ).select("id", "ca_centimes")
        grouped = edges.groupBy(F.col("dst").alias("id")).agg(
            F.sum("montant_centimes").alias("ca_centimes")
        )
        assert not messages.exceptAll(grouped).take(1) and not grouped.exceptAll(messages).take(1)
        revenue = restaurant_vertices.select("id").join(messages, "id", "left").fillna(
            0, subset=["ca_centimes"]
        )
        print("\nCA par restaurant : aggregateMessages = groupBy, égalité vérifiée sur tous les résultats.")
        revenue_top = display("Extrait des CA calculés (MAD)", revenue.withColumn(
            "ca_mad", F.col("ca_centimes") / 100
        ).orderBy(F.desc("ca_centimes"), "id").limit(10))
        revenue_all = [row.asDict() for row in revenue.orderBy("id").collect()]
        save_metrics("partie_4.json", {
            "applicationId": sc.applicationId, "sommets": n_vertices, "aretes": n_edges,
            "commandes_orphelines": orphan_count, "top_degres_entrants": top_in,
            "top_degres_sortants": top_out, "top_pagerank": top_rank, "composantes": components,
            "exemples_motifs": examples, "recommandation": recommendation,
            "ca_restaurants_extrait": revenue_top, "ca_restaurants": revenue_all,
            "aggregateMessages_egal_groupBy": True,
        })
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
