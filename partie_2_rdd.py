import json

from common import HISTORY, measure, save_metrics, session


def sum_and_count(left, right):
    return left[0] + right[0], left[1] + right[1]


def unique_delivered(events):
    # Les doublons du générateur sont des copies du même événement.
    return events.filter(lambda event: event["status"] == "DELIVERED").map(
        lambda event: (event["order_id"], event)
    ).reduceByKey(lambda first, second: first, numPartitions=4).values()


def main():
    spark = session("FastFood J1 - Partie 2 - RDD")
    try:
        sc = spark.sparkContext
        events = sc.textFile(HISTORY, minPartitions=4).map(json.loads)
        def city_amounts():
            return unique_delivered(events).map(
                lambda event: (event["city"], round(event["amount_mad"] * 100))
            )

        amounts = city_amounts()

        def revenue():
            return city_amounts().reduceByKey(lambda left, right: left + right, numPartitions=4)

        lineage = revenue().toDebugString().decode("utf-8")
        print("Lineage du CA par ville :\n" + lineage)
        totals, timing = measure(sc, "P2 CA par ville", lambda: revenue().collect())
        counts = dict(
            amounts.mapValues(lambda cents: (cents, 1))
            .reduceByKey(sum_and_count, numPartitions=4).collect()
        )
        cities = []
        print("\nVille | Livrées | CA (MAD) | Panier moyen (MAD)")
        for city, cents in sorted(totals):
            sum_cents, count = counts[city]
            assert sum_cents == cents
            average = cents / count / 100
            cities.append({"ville": city, "livrees": count, "ca_centimes": cents, "panier_mad": average})
            print(f"{city} | {count} | {cents / 100:.2f} | {average:.2f}")
        print("\nTop 5 des restaurants par commandes livrées")
        top = (
            unique_delivered(events).map(lambda event: (event["restaurant_id"], 1))
            .reduceByKey(lambda left, right: left + right, numPartitions=4)
            .takeOrdered(5, key=lambda pair: (-pair[1], pair[0]))
        )
        for restaurant, count in top:
            print(f"{restaurant} | {count}")
        print("\nTransformations : textFile (source), map, filter, mapValues, values, reduceByKey.")
        print("Actions : collect, takeOrdered. toDebugString inspecte le lineage.")
        save_metrics("partie_2.json", {
            "applicationId": sc.applicationId,
            "villes": cities,
            "top_5": top,
            "timing_ca": timing,
            "lineage": lineage,
        })
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
